----------------------------- MODULE PatchGuard -----------------------------
(***************************************************************************)
(* The conflict guard of ripresa.patched (E11, .ael/versioning.k,          *)
(* invariant.patch_guard). The engine records a patch taken                *)
(* at seq k only while the run holds no checkpoint at k or later. Writers  *)
(* of checkpoints at seqs of k or more (put_checkpoint, sleep,             *)
(* transaction_checkpoint, E06's durable calls and resolvers) run          *)
(* concurrently, at READ COMMITTED, and a checkpoint changes no task row   *)
(* when progress_ms is unset.                                              *)
(*                                                                         *)
(* The guard decides on rows that may be absent, so (contract section 3,   *)
(* Snapshots) it needs a witness, a uniqueness mechanism or an isolation   *)
(* restriction. The design takes the restriction: patched refuses          *)
(* REPEATABLE READ and SERIALIZABLE with 25000 before anything; at READ    *)
(* COMMITTED it locks the task row in one statement and reads the          *)
(* checkpoints in a later one, whose snapshot holds every checkpoint       *)
(* committed before the lock was granted. Every writer of a checkpoint at  *)
(* a seq of 0 or more holds the task row lock from before its insert until *)
(* its transaction ends.                                                   *)
(*                                                                         *)
(* Each action is one atomic step. Snapshots are sets of committed writers.*)
(* Isolation: the level of patched's transaction ("RC" or "RR").           *)
(* Variant: "correct"; "NoRefusal" (patched runs under REPEATABLE READ,    *)
(* every statement reading its transaction's snapshot, taken before the    *)
(* lock: GPT-6 Astra's review B2); "SameStatement" (READ COMMITTED, the    *)
(* read in the lock's own statement, whose snapshot predates the lock      *)
(* wait); "WriterNoLock" (a writer inserts without the task row lock).     *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS Writers, Isolation, Variant

VARIABLES
  lock,      \* who holds the task row lock: "none", "patched" or a writer
  wpc,       \* each writer: "idle", "locked", "inserted", "done"
  cp,        \* each writer's checkpoint at a seq of k or more: "none", "uncommitted", "committed"
  ppc,       \* patched: "idle", "begun", "waiting", "locked", "read", "inserted", "done", "refused"
  snap,      \* the writers whose checkpoint patched's deciding snapshot holds
  decision,  \* "none", "stored", "conflict"
  patch,     \* "none", "uncommitted", "committed"
  before,    \* ghost: writers whose checkpoint committed before the patch did
  waited     \* ghost: patched's lock statement started while a writer held the lock

vars == <<lock, wpc, cp, ppc, snap, decision, patch, before, waited>>

Committed == {w \in Writers : cp[w] = "committed"}

TypeOK ==
  /\ lock \in Writers \cup {"none", "patched"}
  /\ wpc \in [Writers -> {"idle", "locked", "inserted", "done"}]
  /\ cp \in [Writers -> {"none", "uncommitted", "committed"}]
  /\ ppc \in {"idle", "begun", "waiting", "locked", "read", "inserted", "done", "refused"}
  /\ snap \subseteq Writers
  /\ decision \in {"none", "stored", "conflict"}
  /\ patch \in {"none", "uncommitted", "committed"}
  /\ before \subseteq Writers
  /\ waited \in BOOLEAN

Init ==
  /\ lock = "none"
  /\ wpc = [w \in Writers |-> "idle"]
  /\ cp = [w \in Writers |-> "none"]
  /\ ppc = "idle" /\ snap = {} /\ decision = "none" /\ patch = "none"
  /\ before = {} /\ waited = FALSE

---------------------------------------------------------------------------
(* A checkpoint writer: lock_lease's SELECT ... FOR NO KEY UPDATE, the     *)
(* insert, COMMIT, which releases the lock.                                *)

WLock(w) ==
  /\ wpc[w] = "idle"
  /\ IF Variant = "WriterNoLock"
       THEN UNCHANGED lock
       ELSE lock = "none" /\ lock' = w
  /\ wpc' = [wpc EXCEPT ![w] = "locked"]
  /\ UNCHANGED <<cp, ppc, snap, decision, patch, before, waited>>

WInsert(w) ==
  /\ wpc[w] = "locked"
  /\ wpc' = [wpc EXCEPT ![w] = "inserted"]
  /\ cp' = [cp EXCEPT ![w] = "uncommitted"]
  /\ UNCHANGED <<lock, ppc, snap, decision, patch, before, waited>>

WCommit(w) ==
  /\ wpc[w] = "inserted"
  /\ wpc' = [wpc EXCEPT ![w] = "done"]
  /\ cp' = [cp EXCEPT ![w] = "committed"]
  /\ lock' = IF lock = w THEN "none" ELSE lock
  /\ before' = IF patch # "committed" THEN before \cup {w} ELSE before
  /\ UNCHANGED <<ppc, snap, decision, patch, waited>>

---------------------------------------------------------------------------
(* patched.                                                                *)

\* The call starts. Correct: REPEATABLE READ and SERIALIZABLE are refused
\* with 25000 before anything. Under "NoRefusal" the transaction's snapshot
\* is taken here, or earlier by the caller's own statements.
PBegin ==
  /\ ppc = "idle"
  /\ IF Isolation = "RR" /\ Variant # "NoRefusal"
       THEN ppc' = "refused" /\ UNCHANGED snap
       ELSE /\ ppc' = "begun"
            /\ snap' = IF Isolation = "RR" THEN Committed ELSE snap
  /\ UNCHANGED <<lock, wpc, cp, decision, patch, before, waited>>

\* The lock's statement starts; under "SameStatement" its snapshot, which the
\* read in the same statement uses, is taken now, before any lock wait.
PLockStart ==
  /\ ppc = "begun"
  /\ ppc' = "waiting"
  /\ snap' = IF Isolation = "RC" /\ Variant = "SameStatement" THEN Committed ELSE snap
  /\ waited' = (lock # "none")
  /\ UNCHANGED <<lock, wpc, cp, decision, patch, before>>

PLockGrant ==
  /\ ppc = "waiting" /\ lock = "none"
  /\ lock' = "patched" /\ ppc' = "locked"
  /\ UNCHANGED <<wpc, cp, snap, decision, patch, before, waited>>

\* The read of the checkpoints at k or later, and the decision. Correct: a
\* later statement, whose READ COMMITTED snapshot is taken now.
PRead ==
  /\ ppc = "locked"
  /\ LET s == IF Isolation = "RC" /\ Variant # "SameStatement" THEN Committed ELSE snap
     IN /\ snap' = s
        /\ decision' = IF s # {} THEN "conflict" ELSE "stored"
  /\ ppc' = "read"
  /\ UNCHANGED <<lock, wpc, cp, patch, before, waited>>

PInsert ==
  /\ ppc = "read" /\ decision = "stored"
  /\ ppc' = "inserted" /\ patch' = "uncommitted"
  /\ UNCHANGED <<lock, wpc, cp, snap, decision, before, waited>>

\* COMMIT (after conflict, nothing was written), releasing the lock.
PCommit ==
  /\ \/ ppc = "inserted"
     \/ ppc = "read" /\ decision = "conflict"
  /\ ppc' = "done"
  /\ patch' = IF patch = "uncommitted" THEN "committed" ELSE patch
  /\ lock' = "none"
  /\ UNCHANGED <<wpc, cp, snap, decision, before, waited>>

---------------------------------------------------------------------------

Terminated ==
  /\ ppc \in {"done", "refused"}
  /\ \A w \in Writers : wpc[w] = "done"

Next ==
  \/ \E w \in Writers : WLock(w) \/ WInsert(w) \/ WCommit(w)
  \/ PBegin \/ PLockStart \/ PLockGrant \/ PRead \/ PInsert \/ PCommit
  \/ (Terminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* The guard's promise: a patch is never recorded while the run holds a
\* checkpoint at k or later, so no such checkpoint committed before it.
GuardHolds == patch = "committed" => before = {}

\* Witnesses: the correct configuration must reach each of these.
NeverStored == patch # "committed"
NeverConflict == decision # "conflict"
\* patched waited for a writer's lock, and its later statement saw the checkpoint.
NeverWaitedConflict == ~(waited /\ decision = "conflict")
=============================================================================
