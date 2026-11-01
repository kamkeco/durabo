---------------------------- MODULE MetricRounds ----------------------------
(***************************************************************************)
(* E18's counts (docs/design/observability.md, 2.1 and 2.2, a design not  *)
(* built yet): insert-only deltas, one per transition, folded by tick's    *)
(* metrics job in rounds, and the repair.                                  *)
(*                                                                         *)
(* A writer is one transaction: it begins (its xid assigned), inserts one  *)
(* delta (its id allocated from a sequence, after the xid), and commits or *)
(* aborts. A writer may also begin and never insert (a long transaction    *)
(* that writes elsewhere in the database).                                 *)
(*                                                                         *)
(* A round of the fold: Seal1 reads the last id allocated and whether the  *)
(* transactions recorded at the last recorded seal have all ended; Seal2,  *)
(* a later statement, takes the snapshot (the committed writers), the      *)
(* greatest id visible in it and the running transactions; Fold folds, in  *)
(* id order from low, one delta the seal sees per step (a batch); Publish  *)
(* applies the pending sum into the cut and publishes it with the new low. *)
(* An exact-now read, at any state, sums the cut, the pending rows and the *)
(* visible deltas with low <= id < low + K, and answers only when the last *)
(* id allocated is below low + K.                                          *)
(*                                                                         *)
(* The repair: a delta of a committed writer lost (deleted as the owner);  *)
(* repairers in REPEATABLE READ transactions, whose snapshot is taken when *)
(* they begin, write the queue's witness row first (first updater wins: a  *)
(* witness committed after the snapshot raises 40001, one held makes them  *)
(* wait), then insert the correction their snapshot computes.             *)
(*                                                                         *)
(* Variant: "correct"; "PartialPublish" (round 1's fold: a fold that       *)
(* stopped on its budget publishes its totals, folded oldest first by id   *)
(* among every visible delta, with no seal: GPT-6 Astra's review B3);       *)
(* "LowFromFolded" (low passes the last id folded, ignoring transactions   *)
(* in flight: a cursor that skips the dead prefix without the horizon);    *)
(* "NoWitness" (two repairs in REPEATABLE READ, no witness row: review B2).*)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Writers, Repairers, K, Fold, Variant

N == Cardinality(Writers)
Ids == 1..N

VARIABLES
  wst,       \* each writer: "idle", "running", "inserted", "committed", "aborted"
  wid,       \* each writer's delta id, 0 before it inserts
  nextId,    \* the sequence's next value
  corder,    \* ghost: writers in commit order
  folded,    \* ids folded (deleted from the deltas)
  lost,      \* ids deleted by hand (drift)
  phase,     \* the fold: "seal1", "seal2", "fold", "publish"
  sealSet,   \* the round's snapshot: committed writers
  sealMax,   \* the greatest id visible in it
  cursor,    \* the last id the round passed
  lastRead,  \* the last id allocated, read by Seal1
  clear,     \* Seal1: every transaction recorded at the last recorded seal has ended
  hMax,      \* the recorded seal's last id (0: none recorded)
  hRun,      \* the transactions running at the recorded seal
  nextLow,   \* the low this round publishes (0: unchanged)
  pending,   \* deltas folded this round, not yet applied
  cut,       \* the newest cut row's value
  pubFolded, \* ghost: the writers whose deltas the published cut holds
  low,       \* every delta with id < low is folded, lost or aborted
  rst,       \* each repairer: "idle", "begun", "witness", "inserted", "committed", "aborted"
  rcorr,     \* each repairer's correction, computed from its snapshot
  rwv,       \* each repairer's snapshot of the witness row's version
  wOwner,    \* who holds the witness row lock: a repairer or "none"
  wVer,      \* the witness row's committed version
  corr       \* committed corrections, summed

vars == <<wst, wid, nextId, corder, folded, lost, phase, sealSet, sealMax, cursor, lastRead,
          clear, hMax, hRun, nextLow, pending, cut, pubFolded, low, rst, rcorr, rwv, wOwner,
          wVer, corr>>

Allocated == 1..(nextId - 1)
WriterOf(d) == CHOOSE w \in Writers : wid[w] = d
Committed == {w \in Writers : wst[w] = "committed"}
Running == {w \in Writers : wst[w] \in {"running", "inserted"}}
\* A delta a statement sees now: its writer committed, not lost, not folded.
Visible(d) == WriterOf(d) \in Committed /\ d \notin lost
CommittedDeltas == {wid[w] : w \in {x \in Committed : wid[x] # 0}} \ lost
Tasks == Cardinality({w \in Committed : wid[w] # 0})
Max(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

TypeOK ==
  /\ wst \in [Writers -> {"idle", "running", "inserted", "committed", "aborted"}]
  /\ wid \in [Writers -> 0..N]
  /\ nextId \in 1..(N + 1)
  /\ folded \subseteq Ids /\ lost \subseteq Ids
  /\ phase \in {"seal1", "seal2", "fold", "publish"}
  /\ sealSet \subseteq Writers /\ pubFolded \subseteq Writers
  /\ low \in 1..(N + 1)
  /\ rst \in [Repairers -> {"idle", "begun", "witness", "inserted", "committed", "aborted"}]

Init ==
  /\ wst = [w \in Writers |-> "idle"] /\ wid = [w \in Writers |-> 0] /\ nextId = 1
  /\ corder = <<>> /\ folded = {} /\ lost = {}
  /\ phase = "seal1" /\ sealSet = {} /\ sealMax = 0 /\ cursor = 0 /\ lastRead = 0
  /\ clear = FALSE /\ hMax = 0 /\ hRun = {} /\ nextLow = 0 /\ pending = 0 /\ cut = 0
  /\ pubFolded = {} /\ low = 1
  /\ rst = [r \in Repairers |-> "idle"] /\ rcorr = [r \in Repairers |-> 0]
  /\ rwv = [r \in Repairers |-> 0] /\ wOwner = "none" /\ wVer = 0 /\ corr = 0

---------------------------------------------------------------------------
\* Writers.
WBegin(w) == /\ wst[w] = "idle" /\ wst' = [wst EXCEPT ![w] = "running"]
             /\ UNCHANGED <<wid, nextId, corder, folded, lost, phase, sealSet, sealMax, cursor,
                            lastRead, clear, hMax, hRun, nextLow, pending, cut, pubFolded, low,
                            rst, rcorr, rwv, wOwner, wVer, corr>>
WInsert(w) == /\ wst[w] = "running" /\ wst' = [wst EXCEPT ![w] = "inserted"]
              /\ wid' = [wid EXCEPT ![w] = nextId] /\ nextId' = nextId + 1
              /\ UNCHANGED <<corder, folded, lost, phase, sealSet, sealMax, cursor, lastRead,
                             clear, hMax, hRun, nextLow, pending, cut, pubFolded, low, rst, rcorr,
                             rwv, wOwner, wVer, corr>>
WCommit(w) == /\ wst[w] \in {"running", "inserted"} /\ wst' = [wst EXCEPT ![w] = "committed"]
              /\ corder' = Append(corder, w)
              /\ UNCHANGED <<wid, nextId, folded, lost, phase, sealSet, sealMax, cursor, lastRead,
                             clear, hMax, hRun, nextLow, pending, cut, pubFolded, low, rst, rcorr,
                             rwv, wOwner, wVer, corr>>
WAbort(w) == /\ wst[w] \in {"running", "inserted"} /\ wst' = [wst EXCEPT ![w] = "aborted"]
             /\ UNCHANGED <<wid, nextId, corder, folded, lost, phase, sealSet, sealMax, cursor,
                            lastRead, clear, hMax, hRun, nextLow, pending, cut, pubFolded, low,
                            rst, rcorr, rwv, wOwner, wVer, corr>>
\* Drift: an unfolded committed delta deleted by hand, once.
Lose(w) == /\ Repairers # {} /\ lost = {}
           /\ wst[w] = "committed" /\ wid[w] # 0 /\ wid[w] \notin folded
           /\ lost' = {wid[w]}
           /\ UNCHANGED <<wst, wid, nextId, corder, folded, phase, sealSet, sealMax, cursor,
                          lastRead, clear, hMax, hRun, nextLow, pending, cut, pubFolded, low, rst,
                          rcorr, rwv, wOwner, wVer, corr>>

---------------------------------------------------------------------------
\* The fold, in rounds.
Seal1 == /\ Fold /\ phase = "seal1" /\ Variant # "PartialPublish"
         /\ lastRead' = nextId - 1
         /\ clear' = (hRun \cap Running = {})
         /\ phase' = "seal2"
         /\ UNCHANGED <<wst, wid, nextId, corder, folded, lost, sealSet, sealMax, cursor, hMax, hRun,
                        nextLow, pending, cut, pubFolded, low, rst, rcorr, rwv, wOwner, wVer, corr>>
Seal2 == /\ phase = "seal2"
         /\ sealSet' = Committed
         /\ sealMax' = Max({d \in Allocated : Visible(d) /\ d \notin folded})
         /\ cursor' = low - 1
         /\ nextLow' = IF clear /\ hMax # 0 THEN hMax + 1 ELSE 0
         /\ hMax' = IF clear THEN lastRead ELSE hMax
         /\ hRun' = IF clear THEN Running ELSE hRun
         /\ phase' = "fold"
         /\ UNCHANGED <<wst, wid, nextId, corder, folded, lost, lastRead, clear, pending, cut,
                        pubFolded, low, rst, rcorr, rwv, wOwner, wVer, corr>>
SealEligible == {d \in Allocated : d > cursor /\ d <= sealMax /\ d \notin folded /\ d \notin lost
                                   /\ WriterOf(d) \in sealSet}
FoldStep == /\ phase = "fold"
            /\ IF SealEligible = {}
               THEN /\ phase' = "publish" /\ UNCHANGED <<folded, pending, cursor>>
               ELSE /\ folded' = folded \cup {Min(SealEligible)} /\ pending' = pending + 1
                    /\ cursor' = Min(SealEligible) /\ UNCHANGED phase
            /\ UNCHANGED <<wst, wid, nextId, corder, lost, sealSet, sealMax, lastRead, clear, hMax,
                           hRun, nextLow, cut, pubFolded, low, rst, rcorr, rwv, wOwner, wVer, corr>>
Publish == /\ phase = "publish"
           /\ cut' = cut + pending /\ pending' = 0
           /\ pubFolded' = {WriterOf(d) : d \in folded}
           /\ low' = IF Variant = "LowFromFolded"
                     THEN IF folded = {} THEN low ELSE Max({low, Max(folded) + 1})
                     ELSE Max({low, nextLow})
           /\ phase' = "seal1"
           /\ UNCHANGED <<wst, wid, nextId, corder, folded, lost, sealSet, sealMax, cursor,
                          lastRead, clear, hMax, hRun, nextLow, rst, rcorr, rwv, wOwner, wVer, corr>>
\* Round 1's fold: one batch of the oldest visible deltas by id, totals published whatever was left.
OldFold == /\ Fold /\ Variant = "PartialPublish"
           /\ LET el == {d \in Allocated : Visible(d) /\ d \notin folded} IN
              /\ el # {}
              /\ folded' = folded \cup {Min(el)}
              /\ cut' = cut + 1
              /\ pubFolded' = {WriterOf(d) : d \in folded \cup {Min(el)}}
           /\ UNCHANGED <<wst, wid, nextId, corder, lost, phase, sealSet, sealMax, cursor, lastRead,
                          clear, hMax, hRun, nextLow, pending, low, rst, rcorr, rwv, wOwner, wVer, corr>>

---------------------------------------------------------------------------
\* Repairs, in REPEATABLE READ: the snapshot at the first statement.
RBegin(r) == /\ rst[r] = "idle" /\ rst' = [rst EXCEPT ![r] = "begun"]
             \* What the counts lack, as the snapshot sees it: the committed tasks less the
             \* deltas and corrections it sees (cut, pending and unfolded deltas sum to them).
             /\ rcorr' = [rcorr EXCEPT ![r] = Tasks - (Cardinality(CommittedDeltas) + corr)]
             /\ rwv' = [rwv EXCEPT ![r] = wVer]
             /\ UNCHANGED <<wst, wid, nextId, corder, folded, lost, phase, sealSet, sealMax, cursor,
                            lastRead, clear, hMax, hRun, nextLow, pending, cut, pubFolded, low,
                            wOwner, wVer, corr>>
\* The witness row's update: waits for a holder; 40001 if a repair committed after the snapshot.
RWitness(r) == /\ rst[r] = "begun"
               /\ IF Variant = "NoWitness"
                  THEN /\ rst' = [rst EXCEPT ![r] = "witness"] /\ UNCHANGED wOwner
                  ELSE /\ wOwner = "none"
                       /\ IF wVer # rwv[r]
                          THEN rst' = [rst EXCEPT ![r] = "aborted"] /\ UNCHANGED wOwner
                          ELSE rst' = [rst EXCEPT ![r] = "witness"] /\ wOwner' = r
               /\ UNCHANGED <<wst, wid, nextId, corder, folded, lost, phase, sealSet, sealMax, cursor,
                              lastRead, clear, hMax, hRun, nextLow, pending, cut, pubFolded, low,
                              rcorr, rwv, wVer, corr>>
RCommit(r) == /\ rst[r] = "witness" /\ rst' = [rst EXCEPT ![r] = "committed"]
              /\ corr' = corr + rcorr[r]
              /\ wVer' = IF Variant = "NoWitness" THEN wVer ELSE wVer + 1
              /\ wOwner' = IF Variant = "NoWitness" THEN wOwner ELSE "none"
              /\ UNCHANGED <<wst, wid, nextId, corder, folded, lost, phase, sealSet, sealMax, cursor,
                             lastRead, clear, hMax, hRun, nextLow, pending, cut, pubFolded, low,
                             rcorr, rwv>>

---------------------------------------------------------------------------
Next ==
  \/ \E w \in Writers : WBegin(w) \/ WInsert(w) \/ WCommit(w) \/ WAbort(w) \/ Lose(w)
  \/ Seal1 \/ Seal2 \/ FoldStep \/ Publish \/ OldFold
  \/ \E r \in Repairers : RBegin(r) \/ RWitness(r) \/ RCommit(r)
  \/ (/\ \A w \in Writers : wst[w] \in {"committed", "aborted"}
      /\ \A r \in Repairers : rst[r] \in {"committed", "aborted"}
      /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
\* B3: the published cut is the counts of a snapshot: the writers it holds are a prefix of the
\* commit order.
CutIsSnapshot == \E k \in 0..Len(corder) :
                   pubFolded = {corder[i] : i \in {j \in 1..k : wid[corder[j]] # 0}}

\* B3: an exact-now read that answers is exact: cut + pending + the visible deltas in its id range.
ExactAnswer == Cardinality({d \in Allocated : d >= low /\ d < low + K /\ Visible(d) /\ d \notin folded})
               + cut + pending
ExactNowCorrect == (nextId - 1 < low + K) => ExactAnswer = Cardinality(CommittedDeltas)

\* Every delta below low is folded, lost or its writer's transaction aborted.
LowSound == \A d \in Allocated : d < low => d \in folded \/ d \in lost \/ wst[WriterOf(d)] = "aborted"

\* B2: corrections never exceed the drift: the counts never exceed the committed tasks.
NoOvercount == Cardinality(CommittedDeltas) + corr <= Tasks

\* Witnesses: the correct configurations must reach each of these.
NeverAllPublished == ~(\A w \in Writers : wst[w] = "committed" /\ wid[w] # 0)
                     \/ pubFolded # Writers
NeverDeclined == nextId - 1 < low + K
NeverLateFold == ~(\E w \in Writers : wid[w] # 0 /\ wid[w] < sealMax /\ w \notin sealSet
                                      /\ wst[w] = "committed")
NeverRepaired == corr = 0
NeverRefused == \A r \in Repairers : rst[r] # "aborted"
=============================================================================
