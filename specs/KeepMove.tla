------------------------------ MODULE KeepMove ------------------------------
(***************************************************************************)
(* A kept task's move from one partition to another, its history in        *)
(* several batches, composed with Resume, readers, both buckets'           *)
(* retirement and the row-delete cursor: P2's keep-move with P3's batches  *)
(* and B's cursor, E17's history layout,                                   *)
(* docs/design/upgrades-and-history.md (round 3, Astra's follow-up; round  *)
(* 4, Astra's B4-R3), designed, not built.                                 *)
(*                                                                         *)
(* T is finished and in bucket b1, sealed, with two history rows h1 and h2 *)
(* there, more than one 8 MiB batch together: each batch moves one. T's    *)
(* parent waits, so the keep rule keeps T, until the parent finishes (a    *)
(* step). b2 is the newest bucket.                                         *)
(*                                                                         *)
(* Every action is a committed transaction or a statement of one, so the   *)
(* state is what a fresh snapshot sees.                                    *)
(*                                                                         *)
(*   the keep-move (tick), under T's finished row lock: moves T's row from *)
(*     b1 to b2 and records history_from = b1 on it, one transaction;      *)
(*   a batch (job 72's shape): locks T's row FOR UPDATE SKIP LOCKED, moves *)
(*     one history row from b1 to b2, and clears history_from with the     *)
(*     last;                                                               *)
(*   Resume, once: a statement that takes T's row lock, waiting for a      *)
(*     batch; a later one that moves T and its history back to the live    *)
(*     tables from both T's bucket and history_from, clearing it;          *)
(*   a reader: T and its history in one snapshot (one statement, or a      *)
(*     STABLE function's statements), from the live tables, T's bucket    *)
(*     and the bucket history_from names;                                  *)
(*   each bucket's retirement, P2 collapsed to a step: when no task in it  *)
(*     is kept and none in it, or naming it, has history to move; it goes  *)
(*     with what is in it;                                                 *)
(*   the row-delete cursor (round 4, Astra's B4-R3), once T is no longer   *)
(*     kept (a keep-move sets row_delete): each batch under T's finished   *)
(*     row lock (FOR UPDATE SKIP LOCKED) deletes one history row wherever  *)
(*     it is and, in the transaction that deletes a row but not T, marks T *)
(*     (finished.deleting); the last deletes T. A marked task is gone for  *)
(*     every action: Resume answers not_found, the keep-move and job 72    *)
(*     never move it, the keep rule isn't asked again, and readers see it  *)
(*     marked, without its history. T's parent may be resumed (keeping T   *)
(*     again) once after it finished.                                      *)
(*                                                                         *)
(* Variants, each a broken design TLC must catch:                          *)
(*   "taskbucketonly" readers read history from T's bucket alone (round 2, *)
(*                    "checkpoints() reads the finished task's bucket"):   *)
(*                    ReadAll;                                             *)
(*   "resumeoneside"  Resume moves back what is in T's bucket alone:       *)
(*                    NoSplit;                                             *)
(*   "retiresource"   b1 retires while a task names it in history_from:    *)
(*                    HistoryOnce (T's rows still there go with it);       *)
(*   "retiredest"     b2 retires with T while its history_from is set:     *)
(*                    NoOrphan;                                            *)
(*   "nomark"         the cursor deletes without the mark (main's engine   *)
(*                    before ws/tick-jobs round 4, and round 3's cursor):  *)
(*                    NoSplit (Astra's partial_history_then_resume: a      *)
(*                    Resume between two batches revives T without the     *)
(*                    history the first deleted).                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANT Variant
ASSUME Variant \in {"correct", "taskbucketonly", "resumeoneside", "retiresource",
                    "retiredest", "nomark"}

H == {"h1", "h2"}
None == "none"

VARIABLES
    tin,       \* the places holding T's row: a subset of {"active", "b1", "b2"}
    hin,       \* hin[h]: the places holding history row h: a subset of {"live", "b1", "b2"}
    from,      \* T's history_from: "b1" while its history is partly in b1, else None
    kept,      \* T's parent still waits
    ret1, ret2,
    goneWith,  \* the bucket that went with T: None, "b1", "b2"
    jpc,       \* the batch: "idle", "locked"
    rpc,       \* Resume: "idle", "waiting", "locked", "done"
    midResume, \* Resume moved T back with history still in b1
    dpc, dtask, dhist, dmid,  \* the reader: done?, T found, history rows found, read mid-move
    dmark,     \* the reader found T marked
    marked,    \* T's deletion has begun (finished.deleting)
    cpc,       \* the cursor's batch: "idle", "locked"
    rekept,    \* T's parent was resumed once, keeping T again
    refused,   \* Resume answered not_found for a marked T
    cursorGone \* the cursor deleted T, over more than one batch

vars == <<tin, hin, from, kept, ret1, ret2, goneWith, jpc, rpc, midResume, dpc, dtask, dhist,
          dmid, dmark, marked, cpc, rekept, refused, cursorGone>>
New == <<dmark, marked, cpc, rekept, refused, cursorGone>>

TypeOK ==
    /\ tin \subseteq {"active", "b1", "b2"} /\ hin \in [H -> SUBSET {"live", "b1", "b2"}]
    /\ from \in {"b1", None} /\ kept \in BOOLEAN /\ ret1 \in BOOLEAN /\ ret2 \in BOOLEAN
    /\ goneWith \in {None, "b1", "b2"}
    /\ jpc \in {"idle", "locked"} /\ rpc \in {"idle", "waiting", "locked", "done"}
    /\ midResume \in BOOLEAN /\ dpc \in {"idle", "done"} /\ dtask \in 0..3
    /\ dhist \in 0..6 /\ dmid \in BOOLEAN /\ dmark \in BOOLEAN /\ marked \in BOOLEAN
    /\ cpc \in {"idle", "locked"} /\ rekept \in BOOLEAN /\ refused \in BOOLEAN
    /\ cursorGone \in BOOLEAN

Init ==
    /\ tin = {"b1"} /\ hin = [h \in H |-> {"b1"}] /\ from = None /\ kept = TRUE
    /\ ret1 = FALSE /\ ret2 = FALSE /\ goneWith = None /\ jpc = "idle" /\ rpc = "idle" /\ midResume = FALSE
    /\ dpc = "idle" /\ dtask = 0 /\ dhist = 0 /\ dmid = FALSE /\ dmark = FALSE
    /\ marked = FALSE /\ cpc = "idle" /\ rekept = FALSE /\ refused = FALSE /\ cursorGone = FALSE

Gone == tin = {}
Bucket == IF "b2" \in tin THEN "b2" ELSE IF "b1" \in tin THEN "b1" ELSE None
\* Resume holds T's row from its first statement to its commit, the cursor's batch for its own.
RowFree == rpc \notin {"locked"} /\ cpc = "idle"

\* A marked task is never moved again.
KeepMoveTask ==
    /\ tin = {"b1"} /\ kept /\ ~marked /\ ~ret1 /\ ~ret2 /\ jpc = "idle" /\ RowFree
    /\ tin' = {"b2"}
    /\ from' = IF \E h \in H : "b1" \in hin[h] THEN "b1" ELSE None
    /\ UNCHANGED <<hin, kept, ret1, ret2, goneWith, jpc, rpc, midResume, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED New

BatchLock ==
    /\ jpc = "idle" /\ from = "b1" /\ "b2" \in tin /\ ~marked /\ RowFree
    /\ jpc' = "locked"
    /\ UNCHANGED <<tin, hin, from, kept, ret1, ret2, goneWith, rpc, midResume, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED New

\* One batch: one row, the 8 MiB bound; the flag goes with the last.
BatchMove ==
    /\ jpc = "locked"
    /\ \E h \in H :
         /\ "b1" \in hin[h]
         /\ hin' = [hin EXCEPT ![h] = (@ \ {"b1"}) \cup {"b2"}]
         /\ from' = IF \E g \in H \ {h} : "b1" \in hin[g] THEN "b1" ELSE None
    /\ jpc' = "idle"
    /\ UNCHANGED <<tin, kept, ret1, ret2, goneWith, rpc, midResume, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED New

ResumeLock ==
    /\ rpc = "idle" /\ Bucket # None
    /\ rpc' = IF jpc = "locked" \/ cpc = "locked" THEN "waiting" ELSE "locked"
    /\ UNCHANGED <<tin, hin, from, kept, ret1, ret2, goneWith, jpc, midResume, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED New

ResumeAcquire ==
    /\ rpc = "waiting" /\ jpc = "idle" /\ cpc = "idle"
    /\ rpc' = "locked"
    /\ UNCHANGED <<tin, hin, from, kept, ret1, ret2, goneWith, jpc, midResume, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED New

\* A later statement: what it sees includes every batch committed during the wait.
\* T's bucket went while Resume waited: its update of the bucket's row finds it retiring, and
\* Resume answers not_found, as for a task retention deleted (P1). So it does for a marked T: its
\* deletion has begun, and is one-way (round 4).
ResumeNotFound ==
    /\ rpc = "locked" /\ (Gone \/ marked)
    /\ rpc' = "done" /\ refused' = (marked /\ ~Gone)
    /\ UNCHANGED <<tin, hin, from, kept, ret1, ret2, goneWith, jpc, midResume, dpc, dtask, dhist,
                   dmid>>
    /\ UNCHANGED <<dmark, marked, cpc, rekept, cursorGone>>

ResumeMove ==
    /\ rpc = "locked" /\ ~Gone /\ ~marked
    /\ LET places == IF Variant = "resumeoneside" THEN {Bucket}
                     ELSE {Bucket} \cup (IF from = None THEN {} ELSE {from})
       IN hin' = [h \in H |-> IF hin[h] \cap places # {} THEN (hin[h] \ places) \cup {"live"}
                              ELSE hin[h]]
    /\ midResume' = ("b2" \in tin /\ \E h \in H : "b1" \in hin[h])
    /\ tin' = {"active"} /\ from' = None /\ rpc' = "done"
    /\ UNCHANGED <<kept, ret1, ret2, goneWith, jpc, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED New

\* A marked T reads as being deleted: its row, none of its history.
Read ==
    /\ dpc = "idle"
    /\ LET places == {"live", Bucket} \cup
                     (IF from = None \/ Variant = "taskbucketonly" THEN {} ELSE {from})
       IN /\ dtask' = Cardinality(tin)
          /\ dhist' = IF Gone \/ marked THEN 0
                      ELSE Cardinality({h \in H : hin[h] \cap places # {}})
    /\ dmid' = (from = "b1") /\ dmark' = marked
    /\ dpc' = "done"
    /\ UNCHANGED <<tin, hin, from, kept, ret1, ret2, goneWith, jpc, rpc, midResume>>
    /\ UNCHANGED <<marked, cpc, rekept, refused, cursorGone>>

ParentEnds ==
    /\ kept /\ kept' = FALSE
    /\ UNCHANGED <<tin, hin, from, ret1, ret2, goneWith, jpc, rpc, midResume, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED New

\* The parent is resumed once after it finished (it reads T's recorded result from its own
\* wait_results, not T's history): the keep rule would keep T again.
ParentResumed ==
    /\ ~kept /\ ~rekept /\ kept' = TRUE /\ rekept' = TRUE
    /\ UNCHANGED <<tin, hin, from, ret1, ret2, goneWith, jpc, rpc, midResume, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED <<dmark, marked, cpc, refused, cursorGone>>

\* The row-delete cursor (round 4). It locks T's finished row FOR UPDATE SKIP LOCKED; it asks the
\* keep rule before the first deletion (T not kept), never after.
CursorLock ==
    /\ cpc = "idle" /\ Bucket # None /\ "active" \notin tin /\ (marked \/ ~kept)
    /\ jpc = "idle" /\ rpc # "locked"
    /\ cpc' = "locked"
    /\ UNCHANGED <<tin, hin, from, kept, ret1, ret2, goneWith, jpc, rpc, midResume, dpc, dtask, dhist,
                   dmid>>
    /\ UNCHANGED <<dmark, marked, rekept, refused, cursorGone>>

\* One batch: one history row, wherever it is (8 MiB); the transaction that deletes a row and
\* not T marks T, and the last deletes T with its last row.
CursorBatch ==
    /\ cpc = "locked"
    /\ LET left == {h \in H : hin[h] # {}}
       IN IF Cardinality(left) <= 1
          THEN /\ hin' = [h \in H |-> {}] /\ tin' = {} /\ from' = None
               /\ marked' = marked /\ cursorGone' = marked
          ELSE \E h \in left :
               /\ hin' = [hin EXCEPT ![h] = {}]
               /\ tin' = tin
               /\ from' = IF from = "b1" /\ ~\E g \in left \ {h} : "b1" \in hin[g] THEN None ELSE from
               /\ marked' = (Variant # "nomark") /\ cursorGone' = cursorGone
    /\ cpc' = "idle"
    /\ UNCHANGED <<kept, ret1, ret2, goneWith, jpc, rpc, midResume, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED <<dmark, rekept, refused>>

\* b1 retires: no kept task in it, nothing in it or naming it pending, nobody holding T's row
\* there (a mover holds b1's row until it commits: P2).
Retire1 ==
    /\ ~ret1 /\ ("b1" \notin tin \/ ~kept)
    /\ Variant = "retiresource" \/ from # "b1"
    /\ jpc = "idle" /\ rpc # "locked" /\ cpc = "idle"
    /\ ret1' = TRUE /\ tin' = tin \ {"b1"} /\ hin' = [h \in H |-> hin[h] \ {"b1"}]
    /\ goneWith' = IF "b1" \in tin THEN "b1" ELSE goneWith
    /\ UNCHANGED <<from, kept, ret2, jpc, rpc, midResume, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED New

\* b2, the destination, once it is no longer the newest and has been sealed (collapsed).
Retire2 ==
    /\ ~ret2 /\ ("b2" \notin tin \/ ~kept)
    /\ Variant = "retiredest" \/ "b2" \notin tin \/ from = None
    /\ jpc = "idle" /\ rpc # "locked" /\ cpc = "idle"
    /\ ret2' = TRUE /\ tin' = tin \ {"b2"} /\ hin' = [h \in H |-> hin[h] \ {"b2"}]
    /\ goneWith' = IF "b2" \in tin THEN "b2" ELSE goneWith
    /\ UNCHANGED <<from, kept, ret1, jpc, rpc, midResume, dpc, dtask, dhist, dmid>>
    /\ UNCHANGED New

Terminal ==
    /\ dpc = "done" /\ jpc = "idle" /\ rpc \in {"idle", "done"} /\ cpc = "idle" /\ ~kept
    /\ ret1 /\ ret2
Done == Terminal /\ UNCHANGED vars

Next ==
    \/ KeepMoveTask \/ BatchLock \/ BatchMove \/ ResumeLock \/ ResumeAcquire \/ ResumeMove
    \/ ResumeNotFound
    \/ Read \/ ParentEnds \/ ParentResumed \/ CursorLock \/ CursorBatch \/ Retire1 \/ Retire2
    \/ Done

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

\* T is in exactly one place until a bucket goes with it.
OnePlace == Gone \/ Cardinality(tin) = 1

\* Every history row is in exactly one place while T exists and isn't being deleted, and nowhere
\* after.
HistoryOnce == \A h \in H : IF Gone THEN hin[h] = {}
                            ELSE Cardinality(hin[h]) = 1 \/ (marked /\ hin[h] = {})

\* A read finds T with all its history, or T marked and none of it, or nothing once T is gone.
ReadAll == dpc = "idle" \/ (dtask = 1 /\ dhist = Cardinality(H)) \/ (dtask = 0 /\ dhist = 0)
           \/ (dmark /\ dtask = 1 /\ dhist = 0)

\* A live task's history is all in the live tables.
NoSplit == "active" \in tin => \A h \in H : hin[h] = {"live"}

\* Nothing of T's is left when a bucket goes with it.
NoOrphan == Gone => \A h \in H : hin[h] = {}

\* Once its deletion has begun, T is never live again.
MarkedStaysGone == marked => "active" \notin tin

(***************************************************************************)
(* Reachability witnesses, each violated on the correct configuration.     *)
(***************************************************************************)

\* T and its history moved to b2 in two batches, and b1 retired after.
NeverMovedInBatches == ~(ret1 /\ tin = {"b2"} /\ \A h \in H : hin[h] = {"b2"})
\* A reader read T between two batches and found all of its history.
NeverReadMidMove == ~(dpc = "done" /\ dmid /\ dhist = Cardinality(H))
\* Resume moved T back while part of its history was still in b1.
NeverResumedMidMove == ~midResume
\* Resume waited for a batch.
NeverResumeWaited == rpc # "waiting"
\* b2 went with T once its parent finished and its history had all moved.
NeverDestRetiredWithT == goneWith # "b2"
\* Resume between two of the cursor's batches answered not_found.
NeverRefusedMarked == ~refused
\* The cursor deleted T over two batches.
NeverDeletedInBatches == ~cursorGone
\* A reader found T marked.
NeverReadMarked == ~(dpc = "done" /\ dmark)
\* The parent was resumed after T finished, and the cursor still deleted T.
NeverRekeptThenDeleted == ~(rekept /\ cursorGone)

=============================================================================
