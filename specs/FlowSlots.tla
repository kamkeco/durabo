----------------------------- MODULE FlowSlots ------------------------------
(***************************************************************************)
(* Flow-control slots (E09, provisional): a concurrency limit per key.      *)
(*                                                                          *)
(* Sources: docs/spec/state-machine.md T03, T17, T20, T21; invariant I7 in  *)
(* docs/spec/invariants.md.                                                 *)
(*                                                                          *)
(* All tasks share one key with limit Limit. A slot is a holder row; the    *)
(* key row is the lock that serialises everyone who counts or changes the   *)
(* holders:                                                                 *)
(*                                                                          *)
(*   claim: lock the task row (SKIP LOCKED) and the key row; in a new       *)
(*     statement count the holders; below the limit, take a slot and run;   *)
(*     otherwise park the task as held (T20); COMMIT.                       *)
(*   exit (complete, fail, release, ... by the lease holder) and expiry     *)
(*     (T17, by tick): in the transaction that ends the attempt, lock the   *)
(*     key row, delete the slot and admit one held task (T21).              *)
(*   reaper pass (tick): visits every running task whose lease had expired  *)
(*     when the pass began; skips a row that is locked (SKIP LOCKED), and   *)
(*     reaps the rest.                                                      *)
(*                                                                          *)
(* Variant:                                                                 *)
(*   "correct"    as above;                                                 *)
(*   "nokeylock"  claim counts the holders without locking the key row:     *)
(*                must violate SlotsNeverOverAllocated;                     *)
(*   "reapleaks"  expiry ends the attempt but leaves its slot, as an        *)
(*                exception handler that rolls back the release would:      *)
(*                must violate LeakReclaimedInOnePass.                      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Tasks,      \* task ids
    Limit,      \* the key's concurrency limit
    MaxLost,    \* lost leases each task may retry after
    Variant     \* "correct", "nokeylock" or "reapleaks"

ASSUME Limit \in Nat \ {0} /\ MaxLost \in Nat
ASSUME Variant \in {"correct", "nokeylock", "reapleaks"}

None == "none"

VARIABLES
    state,      \* state[t]: "ready", "held", "running" or "done"
    lost,       \* lost[t]: lost leases so far
    expired,    \* expired[t]: the lease has run out (meaningful while running)
    rowLocked,  \* rowLocked[t]: a transaction holds t's row lock
    slots,      \* the holder rows: tasks holding a slot
    keyLock,    \* holder of the key row lock: a task, "tick" or None
    cpc,        \* cpc[t]: t's claim transaction
    hpc,        \* hpc[t]: a lease-owned call of t's holder in flight
    pass,       \* the reaper pass: "off" or "on"
    todo,       \* tasks the current pass has still to visit
    reaped,     \* tasks the current pass reaped
    leakAtEnd   \* ghost: a pass ended with a slot still held by a task it reaped

vars == <<state, lost, expired, rowLocked, slots, keyLock, cpc, hpc, pass,
          todo, reaped, leakAtEnd>>

TypeOK ==
    /\ state \in [Tasks -> {"ready", "held", "running", "done"}]
    /\ lost \in [Tasks -> 0..MaxLost]
    /\ expired \in [Tasks -> BOOLEAN]
    /\ rowLocked \in [Tasks -> BOOLEAN]
    /\ slots \subseteq Tasks
    /\ keyLock \in Tasks \union {"tick", None}
    /\ cpc \in [Tasks -> [phase: {"idle", "locked", "read"}, seen: 0..Cardinality(Tasks)]]
    /\ hpc \in [Tasks -> {"idle", "call"}]
    /\ pass \in {"off", "on"}
    /\ todo \subseteq Tasks /\ reaped \subseteq Tasks
    /\ leakAtEnd \in BOOLEAN

Init ==
    /\ state = [t \in Tasks |-> "ready"]
    /\ lost = [t \in Tasks |-> 0]
    /\ expired = [t \in Tasks |-> FALSE]
    /\ rowLocked = [t \in Tasks |-> FALSE]
    /\ slots = {}
    /\ keyLock = None
    /\ cpc = [t \in Tasks |-> [phase |-> "idle", seen |-> 0]]
    /\ hpc = [t \in Tasks |-> "idle"]
    /\ pass = "off"
    /\ todo = {}
    /\ reaped = {}
    /\ leakAtEnd = FALSE

Running == {t \in Tasks : state[t] = "running"}

\* A slot was freed: admit one held task in the same transaction (T21).
Admit(st) ==
    IF \E h \in Tasks : st[h] = "held"
    THEN \E h \in {u \in Tasks : st[u] = "held"} : state' = [st EXCEPT ![h] = "ready"]
    ELSE state' = st

(***************************************************************************)
(* Claim                                                                    *)
(***************************************************************************)

ClaimLock(t) ==
    /\ state[t] = "ready" /\ cpc[t].phase = "idle" /\ ~rowLocked[t]
    /\ IF Variant = "nokeylock"
       THEN UNCHANGED keyLock
       ELSE keyLock = None /\ keyLock' = t
    /\ rowLocked' = [rowLocked EXCEPT ![t] = TRUE]
    /\ cpc' = [cpc EXCEPT ![t].phase = "locked"]
    /\ UNCHANGED <<state, lost, expired, slots, hpc, pass, todo, reaped, leakAtEnd>>

ClaimCount(t) ==            \* a new statement counts the committed holders
    /\ cpc[t].phase = "locked"
    /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "read", seen |-> Cardinality(slots)]]
    /\ UNCHANGED <<state, lost, expired, rowLocked, slots, keyLock, hpc, pass,
                   todo, reaped, leakAtEnd>>

ClaimCommit(t) ==
    /\ cpc[t].phase = "read"
    /\ IF cpc[t].seen < Limit
       THEN /\ state' = [state EXCEPT ![t] = "running"]      \* T03
            /\ slots' = slots \union {t}
            /\ expired' = [expired EXCEPT ![t] = FALSE]
       ELSE /\ state' = [state EXCEPT ![t] = "held"]         \* T20
            /\ UNCHANGED <<slots, expired>>
    /\ keyLock' = IF keyLock = t THEN None ELSE keyLock
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "idle", seen |-> 0]]
    /\ UNCHANGED <<lost, hpc, pass, todo, reaped, leakAtEnd>>

(***************************************************************************)
(* The lease holder                                                         *)
(***************************************************************************)

LeaseRunsOut(t) ==
    /\ state[t] = "running" /\ ~expired[t]
    /\ expired' = [expired EXCEPT ![t] = TRUE]
    /\ UNCHANGED <<state, lost, rowLocked, slots, keyLock, cpc, hpc, pass, todo,
                   reaped, leakAtEnd>>

\* A lease-owned call locks the task row ... A holder whose lease has run
\* out gets lease_lost and stops (contract section 6, steps 5 and 7), but a
\* call it started earlier may still hold the row when the reaper comes.
CallStart(t) ==
    /\ state[t] = "running" /\ ~expired[t] /\ hpc[t] = "idle" /\ ~rowLocked[t]
    /\ rowLocked' = [rowLocked EXCEPT ![t] = TRUE]
    /\ hpc' = [hpc EXCEPT ![t] = "call"]
    /\ UNCHANGED <<state, lost, expired, slots, keyLock, cpc, pass, todo, reaped,
                   leakAtEnd>>

\* ... and either changes nothing about slots (renew, a checkpoint, or
\* lease_lost) ...
CallKeep(t) ==
    /\ hpc[t] = "call"
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<state, lost, expired, slots, keyLock, cpc, pass, todo, reaped,
                   leakAtEnd>>

\* ... or ends the attempt, freeing the slot in the same transaction.
CallExit(t) ==
    /\ hpc[t] = "call" /\ state[t] = "running" /\ keyLock = None
    /\ slots' = slots \ {t}
    /\ Admit([state EXCEPT ![t] = "done"])
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<lost, expired, keyLock, cpc, pass, todo, reaped, leakAtEnd>>

(***************************************************************************)
(* tick: the reaper pass and the admission job                              *)
(***************************************************************************)

PassStart ==
    /\ pass = "off"
    /\ pass' = "on"
    /\ todo' = {t \in Tasks : state[t] = "running" /\ expired[t]}
    /\ reaped' = {}
    /\ UNCHANGED <<state, lost, expired, rowLocked, slots, keyLock, cpc, hpc,
                   leakAtEnd>>

\* A locked row is skipped. Otherwise lock the key row and reap (T17): the
\* attempt is lost, the task retries or fails, the slot is freed.
PassVisit(t) ==
    /\ pass = "on" /\ t \in todo
    /\ todo' = todo \ {t}
    /\ IF rowLocked[t] \/ ~(state[t] = "running" /\ expired[t])
       THEN UNCHANGED <<state, lost, slots, reaped>>
       ELSE /\ keyLock = None
            /\ slots' = IF Variant = "reapleaks" THEN slots ELSE slots \ {t}
            /\ lost' = [lost EXCEPT ![t] = IF @ < MaxLost THEN @ + 1 ELSE @]
            /\ Admit([state EXCEPT ![t] = IF lost[t] < MaxLost THEN "ready" ELSE "done"])
            /\ reaped' = reaped \union {t}
    /\ UNCHANGED <<expired, rowLocked, keyLock, cpc, hpc, pass, leakAtEnd>>

PassEnd ==
    /\ pass = "on" /\ todo = {}
    /\ pass' = "off"
    /\ leakAtEnd' = (leakAtEnd \/ \E t \in reaped : t \in slots /\ state[t] # "running")
    /\ UNCHANGED <<state, lost, expired, rowLocked, slots, keyLock, cpc, hpc,
                   todo, reaped>>

\* Admission job: a held task whose key has room becomes ready (T21).
AdmitJob(t) ==
    /\ state[t] = "held" /\ keyLock = None /\ Cardinality(slots) < Limit
    /\ state' = [state EXCEPT ![t] = "ready"]
    /\ UNCHANGED <<lost, expired, rowLocked, slots, keyLock, cpc, hpc, pass,
                   todo, reaped, leakAtEnd>>

Next ==
    \/ \E t \in Tasks :
         \/ ClaimLock(t) \/ ClaimCount(t) \/ ClaimCommit(t)
         \/ LeaseRunsOut(t) \/ CallStart(t) \/ CallKeep(t) \/ CallExit(t)
         \/ PassVisit(t) \/ AdmitJob(t)
    \/ PassStart \/ PassEnd

\* Holders may crash, so their calls get no fairness beyond finishing a
\* transaction that holds a row lock. Claims, the clock and tick keep going.
Fairness ==
    /\ \A t \in Tasks :
         /\ WF_vars(ClaimLock(t)) /\ WF_vars(ClaimCount(t)) /\ WF_vars(ClaimCommit(t))
         /\ WF_vars(LeaseRunsOut(t)) /\ WF_vars(CallKeep(t))
         /\ WF_vars(PassVisit(t)) /\ WF_vars(AdmitJob(t))
    /\ WF_vars(PassStart) /\ WF_vars(PassEnd)

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties (I7 in docs/spec/invariants.md)                               *)
(***************************************************************************)

\* I7(1): never more holders, or running tasks, than the limit.
SlotsNeverOverAllocated == Cardinality(slots) <= Limit /\ Cardinality(Running) <= Limit

\* I7(2): every slot belongs to a running task, and every running task holds
\* one: slots are freed in the transaction that ends the attempt.
SlotHoldersAreRunning == slots = Running

\* I7(3): a pass leaves no slot with a task it reaped.
LeakReclaimedInOnePass == ~leakAtEnd

\* A held task is eventually admitted, so nothing is stranded behind a limit.
HeldEventuallyAdmitted == \A t \in Tasks : state[t] = "held" ~> state[t] # "held"

\* No task is lost.
EventuallyDone == <>[](\A t \in Tasks : state[t] = "done")

=============================================================================
