---------------------------- MODULE MetricRounds ----------------------------
(***************************************************************************)
(* E18's counts (docs/design/observability.md, 2.1 and 2.2, a design not  *)
(* built yet): insert-only deltas, one per transition, folded by tick's    *)
(* metrics job in rounds, and the repair. Round 3 adds the folder as a     *)
(* writer, per-key pending rows applied in bounded batches, a savepoint    *)
(* rolled back inside a writer that commits, and the repair at READ        *)
(* COMMITTED (GPT-6 Astra's round-2 review, R2-B1 to R2-B3).               *)
(*                                                                         *)
(* A writer is one transaction: it begins (its xid assigned), inserts one  *)
(* delta (its id allocated from a sequence, after the xid) for routing key *)
(* 1, or 2 (the hot key) for HotWriters, and commits or aborts. A writer   *)
(* may begin and never insert (a long transaction that writes elsewhere).  *)
(* One of SubWriters may roll its insert back in a savepoint and go on to  *)
(* commit: the row is dead though its top-level xid commits.               *)
(*                                                                         *)
(* The folder is a writer too (R2-B1): FolderWriter may run the fold's     *)
(* steps inside its own transaction, before or after its own insert, for   *)
(* as many rounds as it likes (tick twice in one transaction). Once it     *)
(* runs one it holds the fold until it commits (another transaction's      *)
(* steps skip), and its steps commit with it; it doesn't abort after a     *)
(* step (an abort restores the state it began with, atomically: Astra's    *)
(* terminated-fold probe). Readers see only committed state, so the        *)
(* readers' invariants are checked while no folder transaction holds the  *)
(* fold; every state a reader sees then is such a state.                   *)
(*                                                                         *)
(* A round: Seal1 reads the last id allocated and whether every            *)
(* transaction recorded at the last recorded seal has ended, its own       *)
(* counted as running; Seal2, a later statement, takes the snapshot (the  *)
(* committed writers: never its own transaction), the greatest id visible *)
(* in it and the running transactions, its own included; FoldStep folds,   *)
(* in id order from low, one delta the seal sees per batch into its key's *)
(* one live pending row (the new cumulative row inserted, the old one      *)
(* deleted); Apply takes one key per batch into a new cut row, written     *)
(* once, deleting its pending row and the cut row its published one        *)
(* superseded; Publish publishes the generation with the new low once no  *)
(* key is pending. Every batch's rows are checked against Budget. An       *)
(* exact-now read sums, per key, the newest cut row of any generation and *)
(* its live pending row, plus the visible deltas with low <= id < low + K, *)
(* and answers only when the last id allocated is below low + K.           *)
(*                                                                         *)
(* The repair (R2-B2): a committed writer's delta lost (deleted as the     *)
(* owner); repairers at READ COMMITTED lock the queue's witness row        *)
(* (waiting for its holder), then compute the correction in a later        *)
(* statement from the state it sees (each key's newest cut row and live   *)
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
(* wait).                                                                  *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS Writers, Repairers, K, Fold, Variant, FolderWriter, HotWriters, SubWriters, Budget

Keys == {1, 2}
KeyOf(w) == IF w \in HotWriters THEN 2 ELSE 1
N == Cardinality(Writers)
Ids == 1..N
HasFolder == FolderWriter \in Writers

VARIABLES
  wst,        \* each writer: "idle", "running", "inserted", "rolledback", "committed", "aborted"
  wid,        \* each writer's delta id, 0 before it inserts
  nextId,     \* the sequence's next value
  corder,     \* ghost: writers in commit order
  lost,       \* ids deleted by hand (drift)
  subAborted, \* ids whose insert a savepoint rolled back
  folded,     \* ids folded (deleted from the deltas)
  phase,      \* the fold: "seal1", "seal2", "fold", "apply"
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
  ftx,        \* the fold's steps run inside FolderWriter's transaction, which holds the fold
  fpubs,      \* ghost: rounds FolderWriter published while its own delta was pending (to 2)
  rst,        \* each repairer: "idle", "locked", "waiting", "computed", "committed"
  rcorr,      \* each repairer's correction
  wOwner,     \* who holds the witness row lock: a repairer or "none"
  corr        \* committed corrections, summed

vars == <<wst, wid, nextId, corder, lost, subAborted, folded, phase, sealSet, sealMax, cursor,
          lastRead, clear, hMax, hRun, nextLow, prow, psum, applied, newCut, pubCut, hasCut, rows,
          pubFolded, low, ftx, fpubs, rst, rcorr, wOwner, corr>>
wVars == <<wst, wid, nextId, corder, lost, subAborted>>
roundVars == <<sealSet, sealMax, cursor, lastRead, clear, hMax, hRun, nextLow>>
cutVars == <<prow, psum, applied, newCut, pubCut, hasCut>>
rVars == <<rst, rcorr, wOwner, corr>>

Allocated == 1..(nextId - 1)
WriterOf(d) == CHOOSE w \in Writers : wid[w] = d
Committed == {w \in Writers : wst[w] = "committed"}
Running == {w \in Writers : wst[w] \in {"running", "inserted", "rolledback"}}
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

TypeOK ==
  /\ wst \in [Writers -> {"idle", "running", "inserted", "rolledback", "committed", "aborted"}]
  /\ wid \in [Writers -> 0..N]
  /\ nextId \in 1..(N + 1)
  /\ folded \subseteq Ids /\ lost \subseteq Ids /\ subAborted \subseteq Ids
  /\ phase \in {"seal1", "seal2", "fold", "apply"}
  /\ sealSet \subseteq Writers /\ pubFolded \subseteq Writers
  /\ prow \in [Keys -> 0..N] /\ psum \in [Keys -> 0..N] /\ applied \subseteq Keys
  /\ low \in 1..(N + 1) /\ ftx \in BOOLEAN
  /\ rst \in [Repairers -> {"idle", "locked", "waiting", "computed", "committed"}]

Init ==
  /\ wst = [w \in Writers |-> "idle"] /\ wid = [w \in Writers |-> 0] /\ nextId = 1
  /\ corder = <<>> /\ lost = {} /\ subAborted = {} /\ folded = {}
  /\ phase = "seal1" /\ sealSet = {} /\ sealMax = 0 /\ cursor = 0 /\ lastRead = 0
  /\ clear = FALSE /\ hMax = 0 /\ hRun = {} /\ nextLow = 0
  /\ prow = [k \in Keys |-> 0] /\ psum = [k \in Keys |-> 0] /\ applied = {}
  /\ newCut = [k \in Keys |-> 0] /\ pubCut = [k \in Keys |-> 0] /\ hasCut = {} /\ rows = 0
  /\ pubFolded = {} /\ low = 1 /\ ftx = FALSE /\ fpubs = 0
  /\ rst = [r \in Repairers |-> "idle"] /\ rcorr = [r \in Repairers |-> 0]
  /\ wOwner = "none" /\ corr = 0

---------------------------------------------------------------------------
\* Writers.
WBegin(w) == /\ wst[w] = "idle" /\ wst' = [wst EXCEPT ![w] = "running"]
             /\ UNCHANGED <<wid, nextId, corder, lost, subAborted, folded, phase, rows, pubFolded,
                            low, ftx, fpubs>> /\ UNCHANGED roundVars /\ UNCHANGED cutVars
             /\ UNCHANGED rVars
WInsert(w) == /\ wst[w] = "running" /\ wid[w] = 0 /\ wst' = [wst EXCEPT ![w] = "inserted"]
              /\ wid' = [wid EXCEPT ![w] = nextId] /\ nextId' = nextId + 1
              /\ UNCHANGED <<corder, lost, subAborted, folded, phase, rows, pubFolded, low, ftx,
                             fpubs>> /\ UNCHANGED roundVars /\ UNCHANGED cutVars /\ UNCHANGED rVars
\* A savepoint around the insert rolled back: the row is dead, the transaction goes on.
WSubAbort(w) == /\ w \in SubWriters /\ wst[w] = "inserted"
                /\ wst' = [wst EXCEPT ![w] = "rolledback"] /\ subAborted' = subAborted \cup {wid[w]}
                /\ UNCHANGED <<wid, nextId, corder, lost, folded, phase, rows, pubFolded, low, ftx,
                               fpubs>> /\ UNCHANGED roundVars /\ UNCHANGED cutVars
                /\ UNCHANGED rVars
WCommit(w) == /\ wst[w] \in {"running", "inserted", "rolledback"}
              /\ wst' = [wst EXCEPT ![w] = "committed"] /\ corder' = Append(corder, w)
              /\ ftx' = (ftx /\ w # FolderWriter)
              /\ UNCHANGED <<wid, nextId, lost, subAborted, folded, phase, rows, pubFolded, low,
                             fpubs>> /\ UNCHANGED roundVars /\ UNCHANGED cutVars /\ UNCHANGED rVars
WAbort(w) == /\ wst[w] \in {"running", "inserted", "rolledback"} /\ ~(ftx /\ w = FolderWriter)
             /\ wst' = [wst EXCEPT ![w] = "aborted"]
             /\ UNCHANGED <<wid, nextId, corder, lost, subAborted, folded, phase, rows, pubFolded,
                            low, ftx, fpubs>> /\ UNCHANGED roundVars /\ UNCHANGED cutVars
             /\ UNCHANGED rVars
\* Drift: an unfolded committed delta deleted by hand, once.
Lose(w) == /\ Repairers # {} /\ lost = {}
           /\ wst[w] = "committed" /\ wid[w] # 0 /\ wid[w] \notin folded /\ wid[w] \notin subAborted
           /\ lost' = {wid[w]}
           /\ UNCHANGED <<wst, wid, nextId, corder, subAborted, folded, phase, rows, pubFolded, low,
                          ftx, fpubs>> /\ UNCHANGED roundVars /\ UNCHANGED cutVars
           /\ UNCHANGED rVars

---------------------------------------------------------------------------
\* The fold, in rounds. inF: the step runs inside FolderWriter's transaction.
CanStep(inF) == IF ftx THEN inF
                ELSE ~inF \/ (HasFolder /\ wst[FolderWriter] \in {"running", "inserted", "rolledback"})
Self(inF) == IF inF THEN {FolderWriter} ELSE {}
\* The running transactions a seal records and checks: its own counted, unless SealOwnOut.
Seen(inF) == IF Variant = "SealOwnOut" THEN Running \ Self(inF) ELSE Running
\* The seal's own statement sees its own transaction's live, unfolded deltas.
OwnRows(inF) == {d \in Allocated : inF /\ WriterOf(d) = FolderWriter /\ Live(d) /\ d \notin folded}

Seal1(inF) == /\ Fold /\ phase = "seal1" /\ Variant # "PartialPublish" /\ CanStep(inF)
              /\ lastRead' = nextId - 1
              /\ clear' = (hRun \cap Seen(inF) = {})
              /\ phase' = "seal2" /\ ftx' = (ftx \/ inF) /\ rows' = 0
              /\ UNCHANGED wVars /\ UNCHANGED <<folded, sealSet, sealMax, cursor, hMax, hRun,
                             nextLow, pubFolded, low, fpubs>> /\ UNCHANGED cutVars
              /\ UNCHANGED rVars
Seal2(inF) == /\ phase = "seal2" /\ CanStep(inF)
              /\ sealSet' = IF Variant = "OwnVisible" THEN Committed \cup Self(inF) ELSE Committed
              /\ sealMax' = Max({d \in Allocated : Visible(d) /\ d \notin folded} \cup OwnRows(inF))
              /\ cursor' = low - 1
              /\ nextLow' = IF clear /\ hMax # 0 THEN hMax + 1 ELSE 0
              /\ hMax' = IF clear THEN lastRead ELSE hMax
              /\ hRun' = IF clear THEN Seen(inF) ELSE hRun
              /\ phase' = "fold" /\ ftx' = (ftx \/ inF)
              /\ UNCHANGED wVars /\ UNCHANGED <<folded, lastRead, clear, rows, pubFolded, low,
                             fpubs>> /\ UNCHANGED cutVars /\ UNCHANGED rVars
SealEligible == {d \in Allocated : d > cursor /\ d <= sealMax /\ d \notin folded /\ Live(d)
                                   /\ WriterOf(d) \in sealSet}
\* One delta a batch: it deletes itself and replaces its key's live pending row (R2-B3), or, in
\* PendingPerBatch, adds a pending row of its own.
FoldStep(inF) ==
  /\ phase = "fold" /\ CanStep(inF)
  /\ IF SealEligible = {}
     THEN /\ phase' = "apply" /\ rows' = 0 /\ UNCHANGED <<folded, cursor, prow, psum>>
     ELSE LET d == Min(SealEligible)
              k == KeyOf(WriterOf(d)) IN
          /\ folded' = folded \cup {d} /\ cursor' = d
          /\ psum' = [psum EXCEPT ![k] = @ + 1]
          /\ IF Variant = "PendingPerBatch"
             THEN /\ prow' = [prow EXCEPT ![k] = @ + 1] /\ rows' = 2
             ELSE /\ prow' = [prow EXCEPT ![k] = 1] /\ rows' = 2 + (IF prow[k] > 0 THEN 1 ELSE 0)
          /\ UNCHANGED phase
  /\ ftx' = (ftx \/ inF)
  /\ UNCHANGED wVars /\ UNCHANGED <<sealSet, sealMax, lastRead, clear, hMax, hRun, nextLow,
                 applied, newCut, pubCut, hasCut, pubFolded, low, fpubs>> /\ UNCHANGED rVars
\* One key a batch, in key order: its new cut row (its published one plus its pending rows), its
\* pending rows deleted and, once it has a published cut row, the one that row superseded.
Apply(inF) ==
  /\ phase = "apply" /\ CanStep(inF) /\ Pending # {}
  /\ LET k == Min(Pending) IN
     /\ newCut' = [newCut EXCEPT ![k] = pubCut[k] + psum[k]]
     /\ applied' = applied \cup {k}
     /\ rows' = 1 + prow[k] + (IF k \in hasCut THEN 1 ELSE 0)
     /\ prow' = [prow EXCEPT ![k] = 0] /\ psum' = [psum EXCEPT ![k] = 0]
  /\ ftx' = (ftx \/ inF)
  /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED <<folded, phase, pubCut, hasCut,
                 pubFolded, low, fpubs>> /\ UNCHANGED rVars
Publish(inF) ==
  /\ phase = "apply" /\ CanStep(inF) /\ Pending = {}
  /\ pubCut' = [k \in Keys |-> CutAny(k)] /\ hasCut' = hasCut \cup applied
  /\ applied' = {} /\ newCut' = [k \in Keys |-> 0]
  /\ pubFolded' = {WriterOf(d) : d \in folded}
  /\ low' = IF Variant = "LowFromFolded"
            THEN IF folded = {} THEN low ELSE Max({low, Max(folded) + 1})
            ELSE Max({low, nextLow})
  /\ fpubs' = IF inF /\ wid[FolderWriter] # 0 /\ wid[FolderWriter] \notin folded
              THEN Min({fpubs + 1, 2}) ELSE fpubs
  /\ phase' = "seal1" /\ rows' = 0 /\ ftx' = (ftx \/ inF)
  /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED <<folded, prow, psum>>
  /\ UNCHANGED rVars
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
                          newCut, hasCut, rows, low, ftx, fpubs>> /\ UNCHANGED rVars

---------------------------------------------------------------------------
\* Repairs, at READ COMMITTED: what a statement computes is what the state holds when it runs.
Kept == FoldTotal + Unfolded(low, nextId) + corr
RLock(r) == /\ rst[r] = "idle" /\ Variant # "SameStatement"
            /\ IF Variant = "NoWitness" THEN UNCHANGED wOwner ELSE /\ wOwner = "none" /\ wOwner' = r
            /\ rst' = [rst EXCEPT ![r] = "locked"]
            /\ UNCHANGED <<rcorr, corr>> /\ UNCHANGED wVars /\ UNCHANGED roundVars
            /\ UNCHANGED cutVars /\ UNCHANGED <<folded, phase, rows, pubFolded, low, ftx, fpubs>>
\* Its second statement, after the lock: a snapshot taken now.
RCompute(r) == /\ rst[r] = "locked"
               /\ rcorr' = [rcorr EXCEPT ![r] = Tasks - Kept] /\ rst' = [rst EXCEPT ![r] = "computed"]
               /\ UNCHANGED <<wOwner, corr>> /\ UNCHANGED wVars /\ UNCHANGED roundVars
               /\ UNCHANGED cutVars /\ UNCHANGED <<folded, phase, rows, pubFolded, low, ftx, fpubs>>
\* SameStatement: the statement that waits for the lock computes from its snapshot, taken first.
RSnap(r) == /\ rst[r] = "idle" /\ Variant = "SameStatement"
            /\ rcorr' = [rcorr EXCEPT ![r] = Tasks - Kept] /\ rst' = [rst EXCEPT ![r] = "waiting"]
            /\ UNCHANGED <<wOwner, corr>> /\ UNCHANGED wVars /\ UNCHANGED roundVars
            /\ UNCHANGED cutVars /\ UNCHANGED <<folded, phase, rows, pubFolded, low, ftx, fpubs>>
RGranted(r) == /\ rst[r] = "waiting" /\ wOwner = "none"
               /\ wOwner' = r /\ rst' = [rst EXCEPT ![r] = "computed"]
               /\ UNCHANGED <<rcorr, corr>> /\ UNCHANGED wVars /\ UNCHANGED roundVars
               /\ UNCHANGED cutVars /\ UNCHANGED <<folded, phase, rows, pubFolded, low, ftx, fpubs>>
RCommit(r) == /\ rst[r] = "computed" /\ rst' = [rst EXCEPT ![r] = "committed"]
              /\ corr' = corr + rcorr[r]
              /\ wOwner' = IF wOwner = r THEN "none" ELSE wOwner
              /\ UNCHANGED rcorr /\ UNCHANGED wVars /\ UNCHANGED roundVars /\ UNCHANGED cutVars
              /\ UNCHANGED <<folded, phase, rows, pubFolded, low, ftx, fpubs>>

---------------------------------------------------------------------------
Next ==
  \/ \E w \in Writers : WBegin(w) \/ WInsert(w) \/ WSubAbort(w) \/ WCommit(w) \/ WAbort(w) \/ Lose(w)
  \/ \E inF \in BOOLEAN : Seal1(inF) \/ Seal2(inF) \/ FoldStep(inF) \/ Apply(inF) \/ Publish(inF)
  \/ OldFold
  \/ \E r \in Repairers : RLock(r) \/ RCompute(r) \/ RSnap(r) \/ RGranted(r) \/ RCommit(r)
  \/ (/\ \A w \in Writers : wst[w] \in {"committed", "aborted"}
      /\ \A r \in Repairers : rst[r] = "committed"
      /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
\* Readers see committed state: their invariants hold whenever no folder transaction holds the fold.
\* B3: the published cut is the counts of a snapshot: the writers it holds are a prefix of the
\* commit order (those whose delta is alive).
CutIsSnapshot == ~ftx => \E k \in 0..Len(corder) :
                   pubFolded = {corder[i] : i \in {j \in 1..k : wid[corder[j]] # 0
                                                     /\ wid[corder[j]] \notin subAborted}}

\* B3: an exact-now read that answers is exact: per key the newest cut row of any generation and
\* its live pending row, and the visible deltas in its id range.
ExactAnswer == FoldTotal + Unfolded(low, low + K)
ExactNowCorrect == ~ftx => ((nextId - 1 < low + K) => ExactAnswer = Cardinality(CommittedDeltas))

\* Every delta below low is folded, dead (lost, rolled back in a savepoint) or aborted.
LowSound == ~ftx => \A d \in Allocated : d < low => d \in folded \/ ~Live(d)
                                                    \/ wst[WriterOf(d)] = "aborted"

\* Each key's published cut row holds exactly its published writers' deltas.
CutMatchesPublished == \A k \in Keys : pubCut[k] = Cardinality({w \in pubFolded : KeyOf(w) = k})

\* R2-B3: every batch within the budget.
BatchBudget == rows <= Budget

\* B2: corrections never exceed the drift: the counts never exceed the committed tasks.
NoOvercount == Cardinality(CommittedDeltas) + corr <= Tasks

\* Witnesses: the correct configurations must reach each of these.
NeverAllPublished == ~(\A w \in Writers : wst[w] = "committed" /\ wid[w] # 0)
                     \/ pubFolded # Writers
NeverDeclined == nextId - 1 < low + K
NeverLateFold == ~(\E w \in Writers : wid[w] # 0 /\ wid[w] < sealMax /\ w \notin sealSet
                                      /\ wst[w] = "committed")
\* The folder published two rounds with its own delta pending, committed, and a later round folded
\* the delta and moved low past it.
NeverFolderTwoRounds == ~(HasFolder /\ fpubs = 2 /\ wst[FolderWriter] = "committed"
                          /\ wid[FolderWriter] \in folded /\ low > wid[FolderWriter])
\* The hot key's live pending row holds two batches.
NeverHotSpans == psum[2] < 2
\* One key applied and another still pending: an apply over more than one batch.
NeverPartialApply == ~(applied # {} /\ Pending # {})
\* A delta rolled back in a savepoint of a writer that committed, below low.
NeverSubAborted == ~(\E w \in Writers : wst[w] = "committed" /\ wid[w] \in subAborted
                                        /\ low > wid[w])
NeverRepaired == corr = 0
NeverBothRepaired == ~(\A r \in Repairers : rst[r] = "committed")
=============================================================================
