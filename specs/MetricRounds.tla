---------------------------- MODULE MetricRounds ----------------------------
(***************************************************************************)
(* E18's counts (.ael/telemetry.k, flow.publish) use insert-only           *)
(* deltas, one per transition, folded by tick's                            *)
(* metrics job in rounds, and the repair. Round 3 added the folder as a    *)
(* writer, per-key pending rows applied in bounded batches, a savepoint    *)
(* rolled back inside a writer that commits, and the repair at READ        *)
(* COMMITTED (GPT-6 Astra's round-2 review, R2-B1 to R2-B3). Round 4       *)
(* (R3-B1) makes every run of the job a transaction, at most one run per   *)
(* transaction, and models the index entries an open run leaves that a    *)
(* READ COMMITTED reader can't see and must pass.                          *)
(*                                                                         *)
(* A writer is one transaction: it begins (its xid assigned), inserts one  *)
(* delta (its id allocated from a sequence, after the xid) for routing key *)
(* 1, or 2 (the hot key) for HotWriters, and commits or aborts. A writer   *)
(* may begin and never insert (a long transaction that writes elsewhere).  *)
(* One of SubWriters may roll its insert back in a savepoint and go on to  *)
(* commit: the row is dead though its top-level xid commits.               *)
(*                                                                         *)
(* A run of the job is a transaction's: a tick's, which commits when the   *)
(* run ends, or FolderWriter's, a writer that calls tick (R2-B1) before or *)
(* after its own insert, never during it. FolderWriter's transaction runs *)
(* the job once (R3-B1: the mark; "ManyRuns" drops it) and holds the fold *)
(* until it ends, as long as it likes while others commit. A run seals at  *)
(* most once and publishes at most once, then ends. Its fold batches       *)
(* delete deltas and keep their sums in the run's memory; the run writes   *)
(* each key's pending row once, its flush, when the round's fold ends or   *)
(* when it stops early (budget, key bound). Readers see committed state:   *)
(* the readers' logical invariants are checked where no run's transaction *)
(* is open. The entries an open run's transaction made (generations,       *)
(* pending, cut and directory rows) are counted per probe a reader makes,  *)
(* and their bound is checked in every state. With Retry, a run is rolled  *)
(* back (FolderWriter's in a savepoint, the mark with it, and retried; a   *)
(* tick's or FolderWriter's whole transaction aborted): the fold's state   *)
(* at the run's start comes back.                                          *)
(*                                                                         *)
(* A round: Seal1 reads the last id allocated and whether every            *)
(* transaction recorded at the last recorded seal has ended, its own       *)
(* counted as running; Seal2, a later statement, takes the snapshot (the  *)
(* committed writers: never its own transaction), the greatest id visible *)
(* in it and the running transactions, its own included; FoldStep folds,   *)
(* in id order from low, one delta the seal sees per batch into the run's *)
(* memory; Flush writes one key a batch (its new cumulative pending row,   *)
(* the old one deleted); Apply takes one key per batch into a new cut row, *)
(* written once, deleting its pending row and the cut row its published    *)
(* one superseded; Publish publishes the generation with the new low once *)
(* no key is pending. Every batch's rows are checked against Budget. An    *)
(* exact-now read sums, per key, the newest cut row of any generation and *)
(* its live pending row, plus the visible deltas with low <= id < low + K, *)
(* and answers only when the last id allocated is below low + K.           *)
(*                                                                         *)
(* The repair (R2-B2): a committed writer's delta lost (deleted as the     *)
(* owner); repairers at READ COMMITTED lock the queue's witness row        *)
(* (waiting for its holder), then compute the correction in a later        *)
(* statement from the committed state (each key's newest cut row and live *)
(* pending row, the visible deltas from low, the committed corrections)   *)
(* and commit it.                                                          *)
(*                                                                         *)
(* Variants: "correct"; "PartialPublish" (round 1's fold publishing its    *)
(* totals after a budget-limited batch: review B3); "LowFromFolded" (low   *)
(* past the last id folded, ignoring transactions in flight); "NoWitness"  *)
(* (two repairs without the witness row: review B2); "SealOwnOut" (the     *)
(* seal leaves its own xid out of what it records and of what it checks,   *)
(* as E11's reads leave out the caller's backend: R2-B1); "OwnVisible"     *)
(* (the round folds its own transaction's deltas, which                    *)
(* pg_visible_in_snapshot calls visible once a later xid has ended);       *)
(* "PendingPerBatch" (round 2's pending row per key and batch, applied     *)
(* whole into the key's insert-once cut row: R2-B3); "SameStatement" (the *)
(* repair computes in its lock's statement, whose snapshot predates the   *)
(* wait); "ManyRuns" (no mark: FolderWriter's transaction runs the job     *)
(* again, as round 3 allowed: R3-B1); "FlushPerBatch" (round 3's pending  *)
(* row written by every fold batch of a run: R3-B1).                       *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS Writers, Repairers, K, Fold, Variant, FolderWriter, HotWriters, SubWriters, Budget, Retry

Keys == {1, 2}
KeyOf(w) == IF w \in HotWriters THEN 2 ELSE 1
N == Cardinality(Writers)
Ids == 1..N
HasFolder == FolderWriter \in Writers
Open == {"running", "inserted", "rolledback"}

VARIABLES
  wst,        \* each writer: "idle", "running", "inserted", "rolledback", "committed", "aborted"
  wid,        \* each writer's delta id, 0 before it inserts
  nextId,     \* the sequence's next value
  corder,     \* ghost: writers in commit order
  lost,       \* ids deleted by hand (drift)
  subAborted, \* ids whose insert a savepoint rolled back
  folded,     \* ids folded (deleted from the deltas)
  phase,      \* the fold: "seal1", "seal2", "fold", "flush", "apply"
  sealSet,    \* the round's snapshot: committed writers
  sealMax,    \* the greatest id the seal's statement saw
  cursor,     \* the last id the round passed
  lastRead,   \* the last id allocated, read by Seal1
  clear,      \* Seal1: every transaction recorded at the last recorded seal has ended
  hMax,       \* the recorded seal's last id (0: none recorded)
  hRun,       \* the transactions running at the recorded seal
  nextLow,    \* the low this round publishes (0: unchanged)
  prow,       \* each key's live pending rows of the round
  psum,       \* their sum
  applied,    \* keys applied this round
  newCut,     \* the cut row each applied key got this round
  pubCut,     \* each key's newest published cut row
  hasCut,     \* keys with a published cut row (whose next apply deletes the one it supersedes)
  rows,       \* the rows the last batch wrote
  pubFolded,  \* ghost: the writers whose deltas the published cut holds
  low,        \* every delta with id < low is folded, dead or its writer's transaction aborted
  run,        \* the transaction holding the fold: "none", "tick" (committed when its run ends), "folder"
  fran,       \* FolderWriter's transaction and the job: "no" run yet, "running", "done" (holding the fold)
  rpub,       \* the open run has published, so it ends
  stopping,   \* the open run stopped folding (budget, key bound): it flushes, then ends
  macc,       \* the open run's sums per key, in its memory, not written yet
  dir,        \* keys with a directory row (written by the flush that gives a key its first pending row)
  ugen,       \* physical, per probe: generations the open run's transaction published (uncommitted)
  upend,      \* each key's pending rows it wrote in the round a reader probes (committed generation + 1)
  ucut,       \* each key's cut rows it wrote
  udir,       \* each key's directory row it wrote
  saved,      \* Retry: the fold's state when the open run began, which a rollback restores
  fpubs,      \* ghost: rounds FolderWriter published while its own delta was pending (to 2)
  heldCommit, \* ghost: a writer committed while FolderWriter held an unpublished generation after its run
  retried,    \* ghost: a run of FolderWriter's was rolled back in a savepoint
  abortedPub, \* ghost: a run that had published was rolled back
  rst,        \* each repairer: "idle", "locked", "waiting", "computed", "committed"
  rcorr,      \* each repairer's correction
  wOwner,     \* who holds the witness row lock: a repairer or "none"
  corr        \* committed corrections, summed

wVars == <<wst, wid, nextId, corder, lost, subAborted>>
roundVars == <<sealSet, sealMax, cursor, lastRead, clear, hMax, hRun, nextLow>>
cutVars == <<prow, psum, applied, newCut, pubCut, hasCut>>
runVars == <<run, fran, rpub, stopping, macc>>
physVars == <<dir, ugen, upend, ucut, udir>>
ghostVars == <<fpubs, heldCommit, retried, abortedPub>>
rVars == <<rst, rcorr, wOwner, corr>>
vars == <<wVars, folded, phase, roundVars, cutVars, rows, pubFolded, low, runVars, physVars, saved,
          ghostVars, rVars>>

Allocated == 1..(nextId - 1)
WriterOf(d) == CHOOSE w \in Writers : wid[w] = d
Committed == {w \in Writers : wst[w] = "committed"}
Running == {w \in Writers : wst[w] \in Open}
Live(d) == d \notin lost /\ d \notin subAborted
\* A delta a statement of another transaction sees: its writer committed and its row alive.
Visible(d) == WriterOf(d) \in Committed /\ Live(d)
CommittedDeltas == {d \in Allocated : Visible(d)}
Tasks == Cardinality({w \in Committed : wid[w] # 0 /\ wid[w] \notin subAborted})
Max(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Pending == {k \in Keys : prow[k] > 0}
CutAny(k) == IF k \in applied THEN newCut[k] ELSE pubCut[k]
FoldTotal == CutAny(1) + CutAny(2) + psum[1] + psum[2]
Unfolded(lo, hi) == Cardinality({d \in Allocated : d >= lo /\ d < hi /\ Visible(d) /\ d \notin folded})
Zero == [k \in Keys |-> 0]
Inc(f, k) == [f EXCEPT ![k] = IF @ < 2 THEN @ + 1 ELSE 2]

TypeOK ==
  /\ wst \in [Writers -> {"idle", "running", "inserted", "rolledback", "committed", "aborted"}]
  /\ wid \in [Writers -> 0..N]
  /\ nextId \in 1..(N + 1)
  /\ folded \subseteq Ids /\ lost \subseteq Ids /\ subAborted \subseteq Ids
  /\ phase \in {"seal1", "seal2", "fold", "flush", "apply"}
  /\ sealSet \subseteq Writers /\ pubFolded \subseteq Writers
  /\ prow \in [Keys -> 0..N] /\ psum \in [Keys -> 0..N] /\ applied \subseteq Keys
  /\ low \in 1..(N + 1)
  /\ run \in {"none", "tick", "folder"} /\ fran \in {"no", "running", "done"}
  /\ rpub \in BOOLEAN /\ stopping \in BOOLEAN /\ macc \in [Keys -> 0..N] /\ dir \subseteq Keys
  /\ ugen \in 0..2 /\ upend \in [Keys -> 0..2] /\ ucut \in [Keys -> 0..2] /\ udir \in [Keys -> 0..1]
  /\ rst \in [Repairers -> {"idle", "locked", "waiting", "computed", "committed"}]

Init ==
  /\ wst = [w \in Writers |-> "idle"] /\ wid = [w \in Writers |-> 0] /\ nextId = 1
  /\ corder = <<>> /\ lost = {} /\ subAborted = {} /\ folded = {}
  /\ phase = "seal1" /\ sealSet = {} /\ sealMax = 0 /\ cursor = 0 /\ lastRead = 0
  /\ clear = FALSE /\ hMax = 0 /\ hRun = {} /\ nextLow = 0
  /\ prow = Zero /\ psum = Zero /\ applied = {}
  /\ newCut = Zero /\ pubCut = Zero /\ hasCut = {} /\ rows = 0
  /\ pubFolded = {} /\ low = 1
  /\ run = "none" /\ fran = "no" /\ rpub = FALSE /\ stopping = FALSE /\ macc = Zero
  /\ dir = {} /\ ugen = 0 /\ upend = Zero /\ ucut = Zero /\ udir = Zero /\ saved = <<>>
  /\ fpubs = 0 /\ heldCommit = FALSE /\ retried = FALSE /\ abortedPub = FALSE
  /\ rst = [r \in Repairers |-> "idle"] /\ rcorr = [r \in Repairers |-> 0]
  /\ wOwner = "none" /\ corr = 0

\* The fold's state a rollback of the open run restores.
FoldState == <<folded, phase, sealSet, sealMax, cursor, lastRead, clear, hMax, hRun, nextLow,
               prow, psum, applied, newCut, pubCut, hasCut, pubFolded, low, dir, fpubs>>
Restore(s) ==
  /\ folded' = s[1] /\ phase' = s[2] /\ sealSet' = s[3] /\ sealMax' = s[4] /\ cursor' = s[5]
  /\ lastRead' = s[6] /\ clear' = s[7] /\ hMax' = s[8] /\ hRun' = s[9] /\ nextLow' = s[10]
  /\ prow' = s[11] /\ psum' = s[12] /\ applied' = s[13] /\ newCut' = s[14] /\ pubCut' = s[15]
  /\ hasCut' = s[16] /\ pubFolded' = s[17] /\ low' = s[18] /\ dir' = s[19] /\ fpubs' = s[20]
\* The open run's transaction ended: its entries are committed, or dead.
EndTxn == /\ run' = "none" /\ rpub' = FALSE /\ stopping' = FALSE /\ macc' = Zero
          /\ ugen' = 0 /\ upend' = Zero /\ ucut' = Zero /\ udir' = Zero

---------------------------------------------------------------------------
\* Writers. FolderWriter writes before or after the job's run, never during it.
NotInJob(w) == w = FolderWriter => fran # "running"
WBegin(w) == /\ wst[w] = "idle" /\ wst' = [wst EXCEPT ![w] = "running"]
             /\ UNCHANGED <<wid, nextId, corder, lost, subAborted, folded, phase, rows, pubFolded, low>>
             /\ UNCHANGED roundVars /\ UNCHANGED cutVars /\ UNCHANGED runVars /\ UNCHANGED physVars
             /\ UNCHANGED saved /\ UNCHANGED ghostVars /\ UNCHANGED rVars
WInsert(w) == /\ wst[w] = "running" /\ wid[w] = 0 /\ NotInJob(w) /\ wst' = [wst EXCEPT ![w] = "inserted"]
              /\ wid' = [wid EXCEPT ![w] = nextId] /\ nextId' = nextId + 1
              /\ UNCHANGED <<corder, lost, subAborted, folded, phase, rows, pubFolded, low>>
              /\ UNCHANGED roundVars /\ UNCHANGED cutVars /\ UNCHANGED runVars /\ UNCHANGED physVars
              /\ UNCHANGED saved /\ UNCHANGED ghostVars /\ UNCHANGED rVars
\* A savepoint around the insert rolled back: the row is dead, the transaction goes on.
WSubAbort(w) == /\ w \in SubWriters /\ wst[w] = "inserted" /\ NotInJob(w)
                /\ wst' = [wst EXCEPT ![w] = "rolledback"] /\ subAborted' = subAborted \cup {wid[w]}
                /\ UNCHANGED <<wid, nextId, corder, lost, folded, phase, rows, pubFolded, low>>
                /\ UNCHANGED roundVars /\ UNCHANGED cutVars /\ UNCHANGED runVars /\ UNCHANGED physVars
                /\ UNCHANGED saved /\ UNCHANGED ghostVars /\ UNCHANGED rVars
\* FolderWriter's commit ends its hold on the fold: its run's entries are committed.
WCommit(w) == /\ wst[w] \in Open /\ NotInJob(w)
              /\ wst' = [wst EXCEPT ![w] = "committed"] /\ corder' = Append(corder, w)
              /\ heldCommit' = (heldCommit \/ (w # FolderWriter /\ run = "folder" /\ fran = "done" /\ ugen = 1))
              /\ IF w = FolderWriter /\ run = "folder"
                 THEN /\ EndTxn /\ fran' = "no"
                 ELSE /\ UNCHANGED runVars /\ UNCHANGED <<ugen, upend, ucut, udir>>
              /\ UNCHANGED <<wid, nextId, lost, subAborted, folded, phase, rows, pubFolded, low, dir>>
              /\ UNCHANGED roundVars /\ UNCHANGED cutVars /\ UNCHANGED saved
              /\ UNCHANGED <<fpubs, retried, abortedPub>> /\ UNCHANGED rVars
\* An abort; FolderWriter's while it holds the fold only with Retry, which restores the fold's state.
WAbort(w) == /\ wst[w] \in Open /\ wst' = [wst EXCEPT ![w] = "aborted"]
             /\ UNCHANGED <<wid, nextId, corder, lost, subAborted>>
             /\ IF w = FolderWriter /\ run = "folder"
                THEN /\ Retry /\ Restore(saved) /\ EndTxn /\ fran' = "no" /\ rows' = 0
                     /\ abortedPub' = (abortedPub \/ ugen > 0)
                     /\ UNCHANGED <<saved, heldCommit, retried>>
                ELSE /\ UNCHANGED <<folded, phase, rows, pubFolded, low>> /\ UNCHANGED roundVars
                     /\ UNCHANGED cutVars /\ UNCHANGED runVars /\ UNCHANGED physVars /\ UNCHANGED saved
                     /\ UNCHANGED ghostVars
             /\ UNCHANGED rVars
\* Drift: an unfolded committed delta deleted by hand, once.
Lose(w) == /\ Repairers # {} /\ lost = {}
           /\ wst[w] = "committed" /\ wid[w] # 0 /\ wid[w] \notin folded /\ wid[w] \notin subAborted
           /\ lost' = {wid[w]}
           /\ UNCHANGED <<wst, wid, nextId, corder, subAborted, folded, phase, rows, pubFolded, low>>
           /\ UNCHANGED roundVars /\ UNCHANGED cutVars /\ UNCHANGED runVars /\ UNCHANGED physVars
           /\ UNCHANGED saved /\ UNCHANGED ghostVars /\ UNCHANGED rVars

---------------------------------------------------------------------------
\* The fold, in runs. inF: the step is FolderWriter's (its transaction), else a tick's.
\* A run begins with its first step; FolderWriter's transaction runs once, unless ManyRuns.
NewRun(inF) == run = "none" \/ (inF /\ fran = "done")
CanStep(inF) ==
  \/ run = "none" /\ ~inF
  \/ run = "none" /\ inF /\ HasFolder /\ wst[FolderWriter] \in Open /\ fran = "no"
  \/ run = "tick" /\ ~inF
  \/ run = "folder" /\ inF /\ (fran = "running" \/ (Variant = "ManyRuns" /\ fran = "done"))
Step(inF) == /\ run' = IF inF THEN "folder" ELSE "tick"
             /\ fran' = IF inF THEN "running" ELSE fran
             /\ saved' = IF Retry /\ NewRun(inF) THEN FoldState ELSE saved
GoOn(inF) == rpub' = IF NewRun(inF) THEN FALSE ELSE rpub
Self(inF) == IF inF THEN {FolderWriter} ELSE {}
\* The running transactions a seal records and checks: its own counted, unless SealOwnOut.
Seen(inF) == IF Variant = "SealOwnOut" THEN Running \ Self(inF) ELSE Running
\* The seal's own statement sees its own transaction's live, unfolded deltas.
OwnRows(inF) == {d \in Allocated : inF /\ WriterOf(d) = FolderWriter /\ Live(d) /\ d \notin folded}

\* One seal a run: a run that published ends.
Seal1(inF) == /\ Fold /\ phase = "seal1" /\ Variant # "PartialPublish" /\ CanStep(inF)
              /\ (NewRun(inF) \/ ~rpub)
              /\ lastRead' = nextId - 1
              /\ clear' = (hRun \cap Seen(inF) = {})
              /\ phase' = "seal2" /\ rows' = 0 /\ Step(inF) /\ rpub' = FALSE
              /\ UNCHANGED wVars /\ UNCHANGED <<folded, sealSet, sealMax, cursor, hMax, hRun, nextLow,
                             pubFolded, low, stopping, macc>> /\ UNCHANGED cutVars /\ UNCHANGED physVars
              /\ UNCHANGED ghostVars /\ UNCHANGED rVars
Seal2(inF) == /\ phase = "seal2" /\ CanStep(inF) /\ ~NewRun(inF)
              /\ sealSet' = IF Variant = "OwnVisible" THEN Committed \cup Self(inF) ELSE Committed
              /\ sealMax' = Max({d \in Allocated : Visible(d) /\ d \notin folded} \cup OwnRows(inF))
              /\ cursor' = low - 1
              /\ nextLow' = IF clear /\ hMax # 0 THEN hMax + 1 ELSE 0
              /\ hMax' = IF clear THEN lastRead ELSE hMax
              /\ hRun' = IF clear THEN Seen(inF) ELSE hRun
              /\ phase' = "fold" /\ Step(inF)
              /\ UNCHANGED wVars /\ UNCHANGED <<folded, lastRead, clear, rows, pubFolded, low, rpub,
                             stopping, macc>> /\ UNCHANGED cutVars /\ UNCHANGED physVars
              /\ UNCHANGED ghostVars /\ UNCHANGED rVars
SealEligible == {d \in Allocated : d > cursor /\ d <= sealMax /\ d \notin folded /\ Live(d)
                                   /\ WriterOf(d) \in sealSet}
\* One delta a batch: it deletes itself and its sum goes to the run's memory (R3-B1). PendingPerBatch:
\* a pending row of its own (round 2); FlushPerBatch: its key's pending row replaced at once (round 3).
FoldStep(inF) ==
  /\ phase = "fold" /\ CanStep(inF) /\ ~stopping
  /\ IF SealEligible = {}
     THEN /\ phase' = IF \E k \in Keys : macc[k] > 0 THEN "flush" ELSE "apply"
          /\ rows' = 0 /\ UNCHANGED <<folded, cursor, prow, psum, macc, dir, upend, udir>>
     ELSE LET d == Min(SealEligible)
              k == KeyOf(WriterOf(d)) IN
          /\ folded' = folded \cup {d} /\ cursor' = d
          /\ IF Variant \in {"PendingPerBatch", "FlushPerBatch"}
             THEN /\ prow' = [prow EXCEPT ![k] = IF Variant = "PendingPerBatch" THEN @ + 1 ELSE 1]
                  /\ psum' = [psum EXCEPT ![k] = @ + 1]
                  /\ rows' = 2 + (IF Variant = "FlushPerBatch" /\ prow[k] > 0 THEN 1 ELSE 0)
                  /\ dir' = dir \cup {k} /\ udir' = IF k \notin dir THEN [udir EXCEPT ![k] = 1] ELSE udir
                  /\ upend' = IF ugen = 0 THEN Inc(upend, k) ELSE upend
                  /\ UNCHANGED macc
             ELSE /\ macc' = [macc EXCEPT ![k] = @ + 1] /\ rows' = 1
                  /\ UNCHANGED <<prow, psum, dir, upend, udir>>
          /\ UNCHANGED phase
  /\ Step(inF) /\ GoOn(inF)
  /\ UNCHANGED wVars /\ UNCHANGED <<sealSet, sealMax, lastRead, clear, hMax, hRun, nextLow, applied,
                 newCut, pubCut, hasCut, pubFolded, low, stopping, ugen, ucut>>
  /\ UNCHANGED ghostVars /\ UNCHANGED rVars
\* The run stops folding before the round's fold is done (its budget, or its key bound).
StopRun(inF) == /\ phase = "fold" /\ CanStep(inF) /\ ~NewRun(inF) /\ ~stopping
                /\ stopping' = TRUE /\ rows' = 0
                /\ UNCHANGED wVars /\ UNCHANGED <<folded, phase, pubFolded, low>> /\ UNCHANGED roundVars
                /\ UNCHANGED cutVars /\ UNCHANGED <<run, fran, rpub, macc>> /\ UNCHANGED physVars
                /\ UNCHANGED saved /\ UNCHANGED ghostVars /\ UNCHANGED rVars
\* The run's flush, one key a batch: its new cumulative pending row, the old one deleted, or, on the
\* key's first appearance, its directory row (which the budget doesn't count).
Flush(inF) ==
  /\ CanStep(inF) /\ ~NewRun(inF)
  /\ phase = "flush" \/ (phase = "fold" /\ stopping)
  /\ \E k \in Keys : macc[k] > 0
  /\ LET k == Min({j \in Keys : macc[j] > 0}) IN
     /\ prow' = [prow EXCEPT ![k] = 1] /\ psum' = [psum EXCEPT ![k] = @ + macc[k]]
     /\ macc' = [macc EXCEPT ![k] = 0]
     /\ rows' = 1 + (IF prow[k] > 0 THEN 1 ELSE 0)
     /\ dir' = dir \cup {k} /\ udir' = IF k \notin dir THEN [udir EXCEPT ![k] = 1] ELSE udir
     /\ upend' = IF ugen = 0 THEN Inc(upend, k) ELSE upend
     /\ phase' = IF phase = "flush" /\ \A j \in Keys \ {k} : macc[j] = 0 THEN "apply" ELSE phase
  /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED <<folded, applied, newCut, pubCut, hasCut,
                 pubFolded, low, run, fran, rpub, stopping, ugen, ucut>>
  /\ UNCHANGED saved /\ UNCHANGED ghostVars /\ UNCHANGED rVars
\* One key a batch, in key order: its new cut row (its published one plus its pending rows), its
\* pending rows deleted and, once it has a published cut row, the one that row superseded.
Apply(inF) ==
  /\ phase = "apply" /\ CanStep(inF) /\ Pending # {}
  /\ LET k == Min(Pending) IN
     /\ newCut' = [newCut EXCEPT ![k] = pubCut[k] + psum[k]]
     /\ applied' = applied \cup {k}
     /\ rows' = 1 + prow[k] + (IF k \in hasCut THEN 1 ELSE 0)
     /\ prow' = [prow EXCEPT ![k] = 0] /\ psum' = [psum EXCEPT ![k] = 0]
     /\ ucut' = Inc(ucut, k)
  /\ Step(inF) /\ GoOn(inF)
  /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED <<folded, phase, pubCut, hasCut, pubFolded,
                 low, stopping, macc, dir, ugen, upend, udir>>
  /\ UNCHANGED ghostVars /\ UNCHANGED rVars
Publish(inF) ==
  /\ phase = "apply" /\ CanStep(inF) /\ Pending = {}
  /\ pubCut' = [k \in Keys |-> CutAny(k)] /\ hasCut' = hasCut \cup applied
  /\ applied' = {} /\ newCut' = Zero
  /\ pubFolded' = {WriterOf(d) : d \in folded}
  /\ low' = IF Variant = "LowFromFolded"
            THEN IF folded = {} THEN low ELSE Max({low, Max(folded) + 1})
            ELSE Max({low, nextLow})
  /\ fpubs' = IF inF /\ wid[FolderWriter] # 0 /\ wid[FolderWriter] \notin folded
              THEN Min({fpubs + 1, 2}) ELSE fpubs
  /\ ugen' = IF ugen < 2 THEN ugen + 1 ELSE 2
  /\ phase' = "seal1" /\ rows' = 0 /\ rpub' = TRUE /\ Step(inF)
  /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED <<folded, prow, psum, stopping, macc, dir,
                 upend, ucut, udir>>
  /\ UNCHANGED <<heldCommit, retried, abortedPub>> /\ UNCHANGED rVars
\* The job returns: after its publication, its stop's flush, or in the apply. A tick's run commits;
\* FolderWriter's transaction goes on, holding the fold and its run's entries until it ends.
EndRun(inF) ==
  /\ CanStep(inF) /\ ~NewRun(inF)
  /\ \A k \in Keys : macc[k] = 0
  /\ \/ phase = "seal1" /\ rpub
     \/ phase = "fold" /\ stopping
     \/ phase = "apply"
  /\ rows' = 0
  /\ IF inF
     THEN /\ fran' = "done" /\ rpub' = FALSE /\ stopping' = FALSE
          /\ UNCHANGED <<run, macc, ugen, upend, ucut, udir>>
     ELSE /\ EndTxn /\ UNCHANGED fran
  /\ UNCHANGED wVars /\ UNCHANGED <<folded, phase, pubFolded, low>> /\ UNCHANGED roundVars
  /\ UNCHANGED cutVars /\ UNCHANGED dir /\ UNCHANGED saved /\ UNCHANGED ghostVars /\ UNCHANGED rVars
\* Retry: FolderWriter's run rolled back in a savepoint, the mark with it, so it may run again; or a
\* tick's run whose transaction aborts. The fold's state at the run's start comes back.
RRollback == /\ Retry /\ run = "folder" /\ fran \in {"running", "done"}
             /\ Restore(saved) /\ EndTxn /\ fran' = "no" /\ rows' = 0
             /\ retried' = TRUE /\ abortedPub' = (abortedPub \/ ugen > 0)
             /\ UNCHANGED wVars /\ UNCHANGED <<saved, heldCommit>> /\ UNCHANGED rVars
TAbort == /\ Retry /\ run = "tick"
          /\ Restore(saved) /\ EndTxn /\ rows' = 0 /\ abortedPub' = (abortedPub \/ ugen > 0)
          /\ UNCHANGED wVars /\ UNCHANGED <<fran, saved, heldCommit, retried>> /\ UNCHANGED rVars
\* Round 1's fold: one batch of the oldest visible deltas by id, totals published whatever was left.
OldFold == /\ Fold /\ Variant = "PartialPublish"
           /\ LET el == {d \in Allocated : Visible(d) /\ d \notin folded} IN
              /\ el # {}
              /\ LET d == Min(el)
                     k == KeyOf(WriterOf(d)) IN
                 /\ folded' = folded \cup {d}
                 /\ pubCut' = [pubCut EXCEPT ![k] = @ + 1]
                 /\ pubFolded' = {WriterOf(x) : x \in folded \cup {d}}
           /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED <<phase, prow, psum, applied,
                          newCut, hasCut, rows, low>> /\ UNCHANGED runVars /\ UNCHANGED physVars
           /\ UNCHANGED saved /\ UNCHANGED ghostVars /\ UNCHANGED rVars

---------------------------------------------------------------------------
\* Repairs, at READ COMMITTED: a statement reads the committed state, so it computes where no run's
\* transaction is open (an open run's steps are invisible to it, and commute with it).
Kept == FoldTotal + Unfolded(low, nextId) + corr
others == <<folded, phase, rows, pubFolded, low>>
RLock(r) == /\ rst[r] = "idle" /\ Variant # "SameStatement"
            /\ IF Variant = "NoWitness" THEN UNCHANGED wOwner ELSE /\ wOwner = "none" /\ wOwner' = r
            /\ rst' = [rst EXCEPT ![r] = "locked"]
            /\ UNCHANGED <<rcorr, corr>> /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED cutVars
            /\ UNCHANGED others /\ UNCHANGED runVars /\ UNCHANGED physVars /\ UNCHANGED saved
            /\ UNCHANGED ghostVars
\* Its second statement, after the lock: a snapshot taken now.
RCompute(r) == /\ rst[r] = "locked" /\ run = "none"
               /\ rcorr' = [rcorr EXCEPT ![r] = Tasks - Kept] /\ rst' = [rst EXCEPT ![r] = "computed"]
               /\ UNCHANGED <<wOwner, corr>> /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED cutVars
               /\ UNCHANGED others /\ UNCHANGED runVars /\ UNCHANGED physVars /\ UNCHANGED saved
               /\ UNCHANGED ghostVars
\* SameStatement: the statement that waits for the lock computes from its snapshot, taken first.
RSnap(r) == /\ rst[r] = "idle" /\ Variant = "SameStatement" /\ run = "none"
            /\ rcorr' = [rcorr EXCEPT ![r] = Tasks - Kept] /\ rst' = [rst EXCEPT ![r] = "waiting"]
            /\ UNCHANGED <<wOwner, corr>> /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED cutVars
            /\ UNCHANGED others /\ UNCHANGED runVars /\ UNCHANGED physVars /\ UNCHANGED saved
            /\ UNCHANGED ghostVars
RGranted(r) == /\ rst[r] = "waiting" /\ wOwner = "none"
               /\ wOwner' = r /\ rst' = [rst EXCEPT ![r] = "computed"]
               /\ UNCHANGED <<rcorr, corr>> /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED cutVars
               /\ UNCHANGED others /\ UNCHANGED runVars /\ UNCHANGED physVars /\ UNCHANGED saved
               /\ UNCHANGED ghostVars
RCommit(r) == /\ rst[r] = "computed" /\ rst' = [rst EXCEPT ![r] = "committed"]
              /\ corr' = corr + rcorr[r]
              /\ wOwner' = IF wOwner = r THEN "none" ELSE wOwner
              /\ UNCHANGED rcorr /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED cutVars
              /\ UNCHANGED others /\ UNCHANGED runVars /\ UNCHANGED physVars /\ UNCHANGED saved
              /\ UNCHANGED ghostVars

---------------------------------------------------------------------------
Next ==
  \/ \E w \in Writers : WBegin(w) \/ WInsert(w) \/ WSubAbort(w) \/ WCommit(w) \/ WAbort(w) \/ Lose(w)
  \/ \E inF \in BOOLEAN : Seal1(inF) \/ Seal2(inF) \/ FoldStep(inF) \/ StopRun(inF) \/ Flush(inF)
                          \/ Apply(inF) \/ Publish(inF) \/ EndRun(inF)
  \/ RRollback \/ TAbort
  \/ OldFold
  \/ \E r \in Repairers : RLock(r) \/ RCompute(r) \/ RSnap(r) \/ RGranted(r) \/ RCommit(r)
  \/ (/\ \A w \in Writers : wst[w] \in {"committed", "aborted"}
      /\ \A r \in Repairers : rst[r] = "committed"
      /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
\* Readers see committed state: their logical invariants hold whenever no run's transaction is open.
Readers == run = "none"
\* B3: the published cut is the counts of a snapshot: the writers it holds are a prefix of the
\* commit order (those whose delta is alive).
CutIsSnapshot == Readers => \E k \in 0..Len(corder) :
                   pubFolded = {corder[i] : i \in {j \in 1..k : wid[corder[j]] # 0
                                                     /\ wid[corder[j]] \notin subAborted}}

\* B3: an exact-now read that answers is exact: per key the newest cut row of any generation and
\* its live pending row, and the visible deltas in its id range.
ExactAnswer == FoldTotal + Unfolded(low, low + K)
ExactNowCorrect == Readers => ((nextId - 1 < low + K) => ExactAnswer = Cardinality(CommittedDeltas))

\* Every delta below low is folded, dead (lost, rolled back in a savepoint) or aborted.
LowSound == Readers => \A d \in Allocated : d < low => d \in folded \/ ~Live(d)
                                                    \/ wst[WriterOf(d)] = "aborted"

\* Each key's published cut row holds exactly its published writers' deltas.
CutMatchesPublished == \A k \in Keys : pubCut[k] = Cardinality({w \in pubFolded : KeyOf(w) = k})

\* R2-B3: every batch within the budget.
BatchBudget == rows <= Budget

\* R3-B1, in every state: what a READ COMMITTED reader passes before the entry it finds, per probe,
\* while a run's transaction is open: the newest generation's lookup, and per key its newest cut row
\* of any generation, its live pending row of the round after the committed generation and its
\* directory entry. An exact-now read of every key passes ReaderSkips entries in all.
ReaderSkips == ugen + upend[1] + upend[2] + ucut[1] + ucut[2] + udir[1] + udir[2]
ReaderSkipsBounded == /\ ugen <= 1
                      /\ \A k \in Keys : upend[k] <= 1 /\ ucut[k] <= 1 /\ udir[k] <= 1
                      /\ ReaderSkips <= 1 + 3 * Cardinality(Keys)

\* B2: corrections never exceed the drift: the counts never exceed the committed tasks.
NoOvercount == Cardinality(CommittedDeltas) + corr <= Tasks

\* Witnesses: the correct configurations must reach each of these.
NeverAllPublished == ~(\A w \in Writers : wst[w] = "committed" /\ wid[w] # 0)
                     \/ pubFolded # Writers
NeverDeclined == nextId - 1 < low + K
NeverLateFold == ~(\E w \in Writers : wid[w] # 0 /\ wid[w] < sealMax /\ w \notin sealSet
                                      /\ wst[w] = "committed")
\* The folder published with its own delta pending (passed over), committed, and a later round
\* folded the delta and moved low past it.
NeverFolderPassedOver == ~(HasFolder /\ fpubs >= 1 /\ wst[FolderWriter] = "committed"
                           /\ wid[FolderWriter] \in folded /\ low > wid[FolderWriter])
\* The hot key's live pending row holds two deltas.
NeverHotSpans == psum[2] < 2
\* One key applied and another still pending: an apply over more than one batch.
NeverPartialApply == ~(applied # {} /\ Pending # {})
\* A delta rolled back in a savepoint of a writer that committed, below low.
NeverSubAborted == ~(\E w \in Writers : wst[w] = "committed" /\ wid[w] \in subAborted
                                        /\ low > wid[w])
NeverRepaired == corr = 0
NeverBothRepaired == ~(\A r \in Repairers : rst[r] = "committed")
\* R3-B1's bound reached: an open run's generation, and a key's pending row and cut row, unseen.
NeverBoundReached == ~(ugen = 1 /\ \E k \in Keys : upend[k] = 1 /\ ucut[k] = 1)
\* A writer committed while FolderWriter, its run over, held its generation uncommitted.
NeverHeldAfterRun == ~heldCommit
\* A committed state mid-fold with a pending row: a run stopped early, the round goes on in another.
NeverStoppedMidFold == ~(run = "none" /\ phase = "fold" /\ \E k \in Keys : prow[k] > 0)
\* Retry: a run rolled back in a savepoint, and the retried run published in the same transaction.
NeverRetried == ~(retried /\ run = "folder" /\ ugen = 1)
\* Retry: a run that had published rolled back.
NeverAbortedPublish == ~abortedPub
=============================================================================
