------------------------------ MODULE TaskMove ------------------------------
(***************************************************************************)
(* A final transition moves a task and its history while others look it up *)
(* (P1), and history that moves after the final transition (P3): E17's     *)
(* history layout, docs/design/upgrades-and-history.md, designed, not      *)
(* built.                                                                  *)
(*                                                                         *)
(* One task T with two history rows: h1 fits the final transition's bound  *)
(* (1 MiB and 500 rows) and h2 doesn't, so the transition leaves it        *)
(* pending. T's parent waits, or doesn't (chosen at the start): when it    *)
(* waits, the retention guard on ripresa.tasks would keep T's row.         *)
(*                                                                         *)
(* Places: T's row is in the active table or in its finished partition b;  *)
(* each history row in the live tables or in b. Every action is a          *)
(* committed transaction, or a statement of one, so the state is what a    *)
(* fresh snapshot sees; an older snapshot a statement keeps is data.       *)
(*                                                                         *)
(*   Finish, under T's active row lock, taken first: sets the final state, *)
(*     inserts T into b, moves h1, marks the rest pending, and deletes the *)
(*     active row under the transaction-local marker, which the guard lets *)
(*     through; no foreign key cascades. Twice at most, the second after a *)
(*     Resume.                                                             *)
(*   job 72, one batch: locks T's finished row FOR UPDATE SKIP LOCKED,     *)
(*     moves h2 into T's bucket, clears the pending flag, commits.         *)
(*   Resume, once: a statement that takes T's finished row lock, waiting   *)
(*     for a batch that holds it; then a later statement, whose snapshot   *)
(*     sees what that batch committed, moves T and every history row in b  *)
(*     back, through the guard with the marker.                            *)
(*   a reader: T by id, one statement over both places.                    *)
(*   b's retirement, P2 collapsed to a step: when T isn't kept, nothing of *)
(*     T's is pending and nobody holds T's row, b goes with what is in it. *)
(*                                                                         *)
(* Not modelled: several tasks, keep-moves and the barriers (BucketRetire  *)
(* has them), LeaseCall's lookup loop, byte counts.                        *)
(*                                                                         *)
(* Variants, each a broken design TLC must catch:                          *)
(*   "tworeads"      the read in two statements, active table first, each  *)
(*                   with a fresh snapshot (READ COMMITTED, VOLATILE):     *)
(*                   ReadOnce;                                             *)
(*   "guardskips"    the guard skips the move's delete of a kept task      *)
(*                   (review F4): OnePlace;                                *)
(*   "cascade"       the six cascading foreign keys kept (review F4):      *)
(*                   HistoryOnce;                                          *)
(*   "resumeonestmt" Resume reads what to move back in the statement that  *)
(*                   waited for the lock, at its older snapshot: NoSplit;  *)
(*   "nolock72"      job 72's batch without the row lock: NoSplit;         *)
(*   "retirepending" b retired while T's history is pending: NoOrphan.     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANT Variant
ASSUME Variant \in {"correct", "tworeads", "guardskips", "cascade", "resumeonestmt",
                    "nolock72", "retirepending"}

H == {"h1", "h2"}
MaxFinishes == 2
MaxResumes == 1
NoRead == 9

VARIABLES
    tin,        \* the places holding T's row: a subset of {"active", "b"}
    tstate,     \* "live" or "final"
    hin,        \* hin[h]: the places holding history row h: a subset of {"live", "b"}
    pending,    \* T's finished row says history is pending
    kept,       \* T's parent waits, so the keep rule keeps T
    retired,    \* b is gone, with what was in it
    finishes, resumes,
    jpc,        \* job 72: "idle", or "locked" (holding T's row; with "nolock72", having read it)
    rpc,        \* Resume: "idle", "waiting" (for the row lock), "locked"
    rview,      \* the history rows in b at the snapshot of Resume's first statement
    dpc, dres   \* the reader: "idle", "half" (the active table read, "tworeads"), "done"

vars == <<tin, tstate, hin, pending, kept, retired, finishes, resumes, jpc, rpc, rview,
          dpc, dres>>

TypeOK ==
    /\ tin \subseteq {"active", "b"} /\ tstate \in {"live", "final"}
    /\ hin \in [H -> SUBSET {"live", "b"}] /\ pending \in BOOLEAN /\ kept \in BOOLEAN
    /\ retired \in BOOLEAN /\ finishes \in 0..MaxFinishes /\ resumes \in 0..MaxResumes
    /\ jpc \in {"idle", "locked"} /\ rpc \in {"idle", "waiting", "locked"}
    /\ rview \subseteq H /\ dpc \in {"idle", "half", "done"} /\ dres \in Nat

Init ==
    /\ tin = {"active"} /\ tstate = "live" /\ hin = [h \in H |-> {"live"}]
    /\ pending = FALSE /\ kept \in BOOLEAN /\ retired = FALSE
    /\ finishes = 0 /\ resumes = 0
    /\ jpc = "idle" /\ rpc = "idle" /\ rview = {}
    /\ dpc = "idle" /\ dres = NoRead

Finished(x) == "b" \in tin /\ tstate = "final" /\ x

Finish ==
    /\ "active" \in tin /\ tstate = "live" /\ finishes < MaxFinishes
    /\ LET skipped == Variant = "guardskips" /\ kept    \* the guard keeps the active row
           cascaded == Variant = "cascade" /\ ~skipped  \* the delete takes the live rows
           h2 == IF cascaded THEN hin["h2"] \ {"live"} ELSE hin["h2"]
       IN /\ tin' = IF skipped THEN {"active", "b"} ELSE {"b"}
          /\ hin' = [h \in H |-> IF h = "h1" THEN (hin[h] \ {"live"}) \cup {"b"} ELSE h2]
          /\ pending' = ("live" \in h2)
    /\ tstate' = "final" /\ finishes' = finishes + 1
    /\ UNCHANGED <<kept, retired, resumes, jpc, rpc, rview, dpc, dres>>

JobLock ==
    /\ jpc = "idle" /\ Finished(pending)
    /\ Variant = "nolock72" \/ rpc # "locked"    \* SKIP LOCKED: Resume holds the row
    /\ jpc' = "locked"
    /\ UNCHANGED <<tin, tstate, hin, pending, kept, retired, finishes, resumes, rpc, rview,
                   dpc, dres>>

\* The batch moves h2 into the bucket it found T in, b.
JobMove ==
    /\ jpc = "locked"
    /\ hin' = [hin EXCEPT !["h2"] = IF "live" \in @ THEN (@ \ {"live"}) \cup {"b"} ELSE @]
    /\ pending' = FALSE /\ jpc' = "idle"
    /\ UNCHANGED <<tin, tstate, kept, retired, finishes, resumes, rpc, rview, dpc, dres>>

ResumeLock ==
    /\ rpc = "idle" /\ resumes < MaxResumes /\ Finished(~retired)
    /\ rview' = {h \in H : "b" \in hin[h]}
    /\ rpc' = IF jpc = "locked" /\ Variant # "nolock72" THEN "waiting" ELSE "locked"
    /\ UNCHANGED <<tin, tstate, hin, pending, kept, retired, finishes, resumes, jpc, dpc,
                   dres>>

ResumeAcquire ==
    /\ rpc = "waiting" /\ jpc = "idle"
    /\ rpc' = "locked"
    /\ UNCHANGED <<tin, tstate, hin, pending, kept, retired, finishes, resumes, jpc, rview,
                   dpc, dres>>

ResumeMove ==
    /\ rpc = "locked"
    /\ LET back == IF Variant = "resumeonestmt" THEN rview ELSE {h \in H : "b" \in hin[h]}
       IN hin' = [h \in H |-> IF h \in back THEN (hin[h] \ {"b"}) \cup {"live"} ELSE hin[h]]
    /\ tin' = (tin \ {"b"}) \cup {"active"} /\ tstate' = "live" /\ pending' = FALSE
    /\ rpc' = "idle" /\ resumes' = resumes + 1 /\ rview' = {}
    /\ UNCHANGED <<kept, retired, finishes, jpc, dpc, dres>>

ReadOnceStatement ==
    /\ dpc = "idle" /\ Variant # "tworeads"
    /\ dres' = Cardinality(tin) /\ dpc' = "done"
    /\ UNCHANGED <<tin, tstate, hin, pending, kept, retired, finishes, resumes, jpc, rpc,
                   rview>>

ReadActive ==
    /\ dpc = "idle" /\ Variant = "tworeads"
    /\ dres' = (IF "active" \in tin THEN 1 ELSE 0) /\ dpc' = "half"
    /\ UNCHANGED <<tin, tstate, hin, pending, kept, retired, finishes, resumes, jpc, rpc,
                   rview>>

ReadFinished ==
    /\ dpc = "half"
    /\ dres' = dres + (IF "b" \in tin THEN 1 ELSE 0) /\ dpc' = "done"
    /\ UNCHANGED <<tin, tstate, hin, pending, kept, retired, finishes, resumes, jpc, rpc,
                   rview>>

Retire ==
    /\ Finished(~retired /\ ~kept)
    /\ Variant = "retirepending" \/ ~pending
    /\ rpc = "idle" /\ jpc = "idle"
    /\ retired' = TRUE /\ tin' = tin \ {"b"} /\ hin' = [h \in H |-> hin[h] \ {"b"}]
    /\ UNCHANGED <<tstate, pending, kept, finishes, resumes, jpc, rpc, rview, dpc, dres>>

Terminal ==
    /\ dpc = "done" /\ rpc = "idle" /\ jpc = "idle" /\ ~pending
    /\ retired \/ (tin = {"b"} /\ kept /\ resumes = MaxResumes)
Done == Terminal /\ UNCHANGED vars

Next ==
    \/ Finish \/ JobLock \/ JobMove \/ ResumeLock \/ ResumeAcquire \/ ResumeMove
    \/ ReadOnceStatement \/ ReadActive \/ ReadFinished \/ Retire \/ Done

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

\* T is in exactly one place until b goes with it.
OnePlace == retired \/ Cardinality(tin) = 1

\* Every history row is in exactly one place until b goes with it.
HistoryOnce == \A h \in H : Cardinality(hin[h]) = 1 \/ (retired /\ hin[h] = {})

\* A read finds T exactly once, or not at all once b is gone.
ReadOnce == dres \in {NoRead, 1} \/ (dres = 0 /\ retired)

\* A live task's history is all in the live tables: a resumed task replays
\* with every checkpoint.
NoSplit == ("active" \in tin /\ tstate = "live") => \A h \in H : hin[h] = {"live"}

\* Nothing of T's is left behind when b goes with it.
NoOrphan == retired => \A h \in H : hin[h] = {}

(***************************************************************************)
(* Reachability witnesses, each violated on the correct configuration.     *)
(***************************************************************************)

NeverResumeWaited == rpc # "waiting"
NeverBatchMoved == ~("b" \in hin["h2"] /\ tstate = "final")
NeverRefinished == finishes < MaxFinishes
NeverRetired == ~retired
NeverKeptMoved == ~(kept /\ tin = {"b"})

=============================================================================
