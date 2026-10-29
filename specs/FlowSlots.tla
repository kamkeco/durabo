----------------------------- MODULE FlowSlots ------------------------------
(***************************************************************************)
(* Flow-control slots (E09, provisional): a concurrency limit per key.      *)
(*                                                                          *)
(* Sources: docs/spec/state-machine.md T03, T09, T17, T20, T21; invariant   *)
(* I7 in docs/spec/invariants.md; epics/E09-flow-control.md.                *)
(*                                                                          *)
(* All tasks share one key with limit Limit. A slot is a holder row owned   *)
(* by an attempt, <<task, epoch>>; the key row is the lock that serialises  *)
(* everyone who counts or changes the holders:                              *)
(*                                                                          *)
(*   claim: lock the task row (SKIP LOCKED) and the key row; in a new       *)
(*     statement count the holders; below the limit, take a slot for the    *)
(*     new epoch and run; otherwise park the task as held (T20); COMMIT. A  *)
(*     task that kept its slot through a sleep re-keys that slot to the new *)
(*     epoch instead of counting.                                           *)
(*   exit (complete, fail, ... by the lease holder) and expiry (T17, by     *)
(*     tick): in the transaction that ends the attempt, lock the key row,   *)
(*     delete the attempt's slot and admit one held task (T21).             *)
(*   sleep or wait (T09, T10): ends the attempt. By default the slot goes   *)
(*     with it, as on exit; a limit configured to keep slots (Retain) lets  *)
(*     the task keep it until it runs again or ends.                        *)
(*   reaper pass (tick): visits every running task whose lease had expired  *)
(*     when the pass began; skips a row that is locked (SKIP LOCKED), and   *)
(*     reaps the rest. So the recovery promise is the first *eligible*      *)
(*     pass, one that can lock the row, not every pass.                     *)
(*                                                                          *)
(* PassStart only starts a pass that has something to visit, and every     *)
(* finished state stutters explicitly, so TLC's deadlock check is on.       *)
(*                                                                          *)
(* Variant:                                                                 *)
(*   "correct"    as above;                                                 *)
(*   "nokeylock"  claim counts the holders without locking the key row:     *)
(*                must violate SlotsNeverOverAllocated;                     *)
(*   "reapleaks"  expiry ends the attempt but leaves its slot, as an        *)
(*                exception handler that rolls back the release would:      *)
(*                must violate EligibleSlotFreedInPass.                     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Tasks,      \* task ids
    Limit,      \* the key's concurrency limit
    MaxLost,    \* lost leases each task may retry after
    MaxSleeps,  \* sleeps or waits, all tasks together
    Retain,     \* TRUE: the limit keeps a sleeping or waiting task's slot
    Variant     \* "correct", "nokeylock" or "reapleaks"

ASSUME Limit \in Nat \ {0} /\ MaxLost \in Nat /\ MaxSleeps \in Nat
ASSUME Retain \in BOOLEAN
ASSUME Variant \in {"correct", "nokeylock", "reapleaks"}

None == "none"
MaxEpoch == MaxLost + MaxSleeps + 1
Epochs == 1..MaxEpoch

VARIABLES
    state,      \* state[t]: "ready", "held", "running", "sleeping" or "done"
    epoch,      \* epoch[t]: claims so far
    lost,       \* lost[t]: lost leases so far
    sleeps,     \* sleeps and waits so far, all tasks together
    expired,    \* expired[t]: the lease has run out (meaningful while running)
    rowLocked,  \* rowLocked[t]: a transaction holds t's row lock
    slots,      \* the holder rows: <<task, epoch>> of the attempt owning each slot
    keyLock,    \* holder of the key row lock: a task, "tick" or None
    cpc,        \* cpc[t]: t's claim transaction
    hpc,        \* hpc[t]: a lease-owned call of t's holder in flight
    pass,       \* the reaper pass: "off" or "on"
    todo,       \* tasks the current pass has still to visit
    eligible,   \* attempts the current pass found unlocked and expired
    skipped,    \* ghost: a pass skipped an expired holder because its row was locked
    leakAtEnd   \* ghost: a pass ended with a slot of an attempt it found eligible

vars == <<state, epoch, lost, sleeps, expired, rowLocked, slots, keyLock, cpc,
          hpc, pass, todo, eligible, skipped, leakAtEnd>>

TypeOK ==
    /\ state \in [Tasks -> {"ready", "held", "running", "sleeping", "done"}]
    /\ epoch \in [Tasks -> 0..MaxEpoch]
    /\ lost \in [Tasks -> 0..MaxLost]
    /\ sleeps \in 0..MaxSleeps
    /\ expired \in [Tasks -> BOOLEAN]
    /\ rowLocked \in [Tasks -> BOOLEAN]
    /\ slots \subseteq Tasks \X Epochs
    /\ keyLock \in Tasks \union {"tick", None}
    /\ cpc \in [Tasks -> [phase: {"idle", "locked", "read"}, seen: 0..Cardinality(Tasks)]]
    /\ hpc \in [Tasks -> {"idle", "call"}]
    /\ pass \in {"off", "on"}
    /\ todo \subseteq Tasks /\ eligible \subseteq Tasks \X Epochs
    /\ skipped \in BOOLEAN /\ leakAtEnd \in BOOLEAN

Init ==
    /\ state = [t \in Tasks |-> "ready"]
    /\ epoch = [t \in Tasks |-> 0]
    /\ lost = [t \in Tasks |-> 0]
    /\ sleeps = 0
    /\ expired = [t \in Tasks |-> FALSE]
    /\ rowLocked = [t \in Tasks |-> FALSE]
    /\ slots = {}
    /\ keyLock = None
    /\ cpc = [t \in Tasks |-> [phase |-> "idle", seen |-> 0]]
    /\ hpc = [t \in Tasks |-> "idle"]
    /\ pass = "off"
    /\ todo = {}
    /\ eligible = {}
    /\ skipped = FALSE
    /\ leakAtEnd = FALSE

Running == {t \in Tasks : state[t] = "running"}

\* The slot of t's current attempt, or the one t kept through a sleep.
Slot(t) == <<t, epoch[t]>>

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
    /\ UNCHANGED <<state, epoch, lost, sleeps, expired, slots, hpc, pass, todo,
                   eligible, skipped, leakAtEnd>>

ClaimCount(t) ==            \* a new statement counts the committed holders
    /\ cpc[t].phase = "locked"
    /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "read", seen |-> Cardinality(slots)]]
    /\ UNCHANGED <<state, epoch, lost, sleeps, expired, rowLocked, slots, keyLock,
                   hpc, pass, todo, eligible, skipped, leakAtEnd>>

ClaimCommit(t) ==
    LET e == epoch[t] + 1
        kept == Retain /\ Slot(t) \in slots      \* kept through a sleep
    IN
    /\ cpc[t].phase = "read"
    /\ IF kept \/ cpc[t].seen < Limit
       THEN /\ state' = [state EXCEPT ![t] = "running"]      \* T03
            /\ epoch' = [epoch EXCEPT ![t] = e]
            /\ slots' = (IF kept THEN slots \ {Slot(t)} ELSE slots) \union {<<t, e>>}
            /\ expired' = [expired EXCEPT ![t] = FALSE]
       ELSE /\ state' = [state EXCEPT ![t] = "held"]         \* T20
            /\ UNCHANGED <<epoch, slots, expired>>
    /\ keyLock' = IF keyLock = t THEN None ELSE keyLock
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "idle", seen |-> 0]]
    /\ UNCHANGED <<lost, sleeps, hpc, pass, todo, eligible, skipped, leakAtEnd>>

(***************************************************************************)
(* The lease holder                                                         *)
(***************************************************************************)

LeaseRunsOut(t) ==
    /\ state[t] = "running" /\ ~expired[t]
    /\ expired' = [expired EXCEPT ![t] = TRUE]
    /\ UNCHANGED <<state, epoch, lost, sleeps, rowLocked, slots, keyLock, cpc, hpc,
                   pass, todo, eligible, skipped, leakAtEnd>>

\* A lease-owned call locks the task row ... A holder whose lease has run
\* out gets lease_lost and stops (contract section 6, steps 5 and 7), but a
\* call it started earlier may still hold the row when the reaper comes.
CallStart(t) ==
    /\ state[t] = "running" /\ ~expired[t] /\ hpc[t] = "idle" /\ ~rowLocked[t]
    /\ rowLocked' = [rowLocked EXCEPT ![t] = TRUE]
    /\ hpc' = [hpc EXCEPT ![t] = "call"]
    /\ UNCHANGED <<state, epoch, lost, sleeps, expired, slots, keyLock, cpc, pass,
                   todo, eligible, skipped, leakAtEnd>>

\* ... and either changes nothing about slots (renew, a checkpoint, or
\* lease_lost) ...
CallKeep(t) ==
    /\ hpc[t] = "call"
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<state, epoch, lost, sleeps, expired, slots, keyLock, cpc, pass,
                   todo, eligible, skipped, leakAtEnd>>

\* ... or ends the attempt, freeing its slot in the same transaction ...
CallExit(t) ==
    /\ hpc[t] = "call" /\ state[t] = "running" /\ keyLock = None
    /\ slots' = slots \ {Slot(t)}
    /\ Admit([state EXCEPT ![t] = "done"])
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<epoch, lost, sleeps, expired, keyLock, cpc, pass, todo,
                   eligible, skipped, leakAtEnd>>

\* ... or suspends it (sleep, wait), keeping the slot only if the limit says so.
CallSleep(t) ==
    /\ hpc[t] = "call" /\ state[t] = "running" /\ keyLock = None
    /\ sleeps < MaxSleeps
    /\ sleeps' = sleeps + 1
    /\ IF Retain
       THEN /\ state' = [state EXCEPT ![t] = "sleeping"]
            /\ UNCHANGED slots
       ELSE /\ slots' = slots \ {Slot(t)}
            /\ Admit([state EXCEPT ![t] = "sleeping"])
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<epoch, lost, expired, keyLock, cpc, pass, todo, eligible,
                   skipped, leakAtEnd>>

\* The sleep is over (tick promotes it) or the wait is resolved.
Wake(t) ==
    /\ state[t] = "sleeping" /\ ~rowLocked[t]
    /\ state' = [state EXCEPT ![t] = "ready"]
    /\ UNCHANGED <<epoch, lost, sleeps, expired, rowLocked, slots, keyLock, cpc, hpc,
                   pass, todo, eligible, skipped, leakAtEnd>>

(***************************************************************************)
(* tick: the reaper pass and the admission job                              *)
(***************************************************************************)

PassStart ==
    /\ pass = "off"
    /\ \E t \in Tasks : state[t] = "running" /\ expired[t]
    /\ pass' = "on"
    /\ todo' = {t \in Tasks : state[t] = "running" /\ expired[t]}
    /\ eligible' = {}
    /\ UNCHANGED <<state, epoch, lost, sleeps, expired, rowLocked, slots, keyLock,
                   cpc, hpc, skipped, leakAtEnd>>

\* A locked row is skipped. Otherwise lock the key row and reap (T17): the
\* attempt is lost, the task retries or fails, the attempt's slot is freed.
PassVisit(t) ==
    /\ pass = "on" /\ t \in todo
    /\ todo' = todo \ {t}
    /\ IF rowLocked[t] \/ ~(state[t] = "running" /\ expired[t])
       THEN /\ skipped' = (skipped \/ (rowLocked[t] /\ state[t] = "running" /\ expired[t]))
            /\ UNCHANGED <<state, lost, slots, eligible>>
       ELSE /\ keyLock = None
            /\ eligible' = eligible \union {Slot(t)}
            /\ slots' = IF Variant = "reapleaks" THEN slots ELSE slots \ {Slot(t)}
            /\ lost' = [lost EXCEPT ![t] = IF @ < MaxLost THEN @ + 1 ELSE @]
            /\ Admit([state EXCEPT ![t] = IF lost[t] < MaxLost THEN "ready" ELSE "done"])
            /\ UNCHANGED skipped
    /\ UNCHANGED <<epoch, sleeps, expired, rowLocked, keyLock, cpc, hpc, pass, leakAtEnd>>

PassEnd ==
    /\ pass = "on" /\ todo = {}
    /\ pass' = "off"
    /\ leakAtEnd' = (leakAtEnd \/ eligible \cap slots # {})
    /\ UNCHANGED <<state, epoch, lost, sleeps, expired, rowLocked, slots, keyLock,
                   cpc, hpc, todo, eligible, skipped>>

\* Admission job: a held task whose key has room becomes ready (T21).
AdmitJob(t) ==
    /\ state[t] = "held" /\ keyLock = None /\ Cardinality(slots) < Limit
    /\ state' = [state EXCEPT ![t] = "ready"]
    /\ UNCHANGED <<epoch, lost, sleeps, expired, rowLocked, slots, keyLock, cpc,
                   hpc, pass, todo, eligible, skipped, leakAtEnd>>

\* Every task is done and nothing is in flight: only stuttering is left.
Done == /\ \A t \in Tasks : state[t] = "done" /\ cpc[t].phase = "idle" /\ hpc[t] = "idle"
        /\ pass = "off"
Finished == Done /\ UNCHANGED vars

Next ==
    \/ \E t \in Tasks :
         \/ ClaimLock(t) \/ ClaimCount(t) \/ ClaimCommit(t)
         \/ LeaseRunsOut(t) \/ CallStart(t) \/ CallKeep(t) \/ CallExit(t)
         \/ CallSleep(t) \/ Wake(t) \/ PassVisit(t) \/ AdmitJob(t)
    \/ PassStart \/ PassEnd \/ Finished

\* Holders may crash, so their calls get no fairness beyond finishing a
\* transaction that holds a row lock. Claims, the clock, wake-ups and tick
\* keep going.
Fairness ==
    /\ \A t \in Tasks :
         /\ WF_vars(ClaimLock(t)) /\ WF_vars(ClaimCount(t)) /\ WF_vars(ClaimCommit(t))
         /\ WF_vars(LeaseRunsOut(t)) /\ WF_vars(CallKeep(t)) /\ WF_vars(Wake(t))
         /\ WF_vars(PassVisit(t)) /\ WF_vars(AdmitJob(t))
    /\ WF_vars(PassStart) /\ WF_vars(PassEnd)

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties (I7 in docs/spec/invariants.md)                               *)
(***************************************************************************)

\* I7(1): never more holders, or running tasks, than the limit.
SlotsNeverOverAllocated == Cardinality(slots) <= Limit /\ Cardinality(Running) <= Limit

\* I7(2): every running attempt holds exactly its own slot, and a slot
\* belongs to its task's latest attempt: running, or (Retain) suspended or
\* woken and not yet claimed again. Nothing else holds one, once every
\* eligible pass has run.
SlotsOwnedByAttempts ==
    /\ \A t \in Running : Slot(t) \in slots
    /\ \A s \in slots :
         LET t == s[1] IN
         /\ s[2] = epoch[t]
         /\ \/ state[t] = "running"
            \/ Retain /\ state[t] \in {"sleeping", "ready"}

\* I7(3): a pass frees the slot of every expired attempt it could lock.
EligibleSlotFreedInPass == ~leakAtEnd

\* I7(3), eventually: an expired attempt's slot is freed, by the first pass
\* that finds its row unlocked.
ExpiredSlotEventuallyFreed ==
    \A t \in Tasks, e \in Epochs :
        (<<t, e>> \in slots /\ epoch[t] = e /\ state[t] = "running" /\ expired[t])
            ~> <<t, e>> \notin slots

\* A held task is eventually admitted, so nothing is stranded behind a limit.
HeldEventuallyAdmitted == \A t \in Tasks : state[t] = "held" ~> state[t] # "held"

\* No task is lost.
EventuallyDone == <>[](\A t \in Tasks : state[t] = "done")

(***************************************************************************)
(* Reachability witnesses: scripts/check-tla.sh requires TLC to violate     *)
(* each one alone on a correct configuration.                               *)
(***************************************************************************)

NeverHeld == \A t \in Tasks : state[t] # "held"
NeverReaped == \A t \in Tasks : lost[t] = 0
NeverLockedHolderSkipped == ~skipped
NeverSleptHoldingSlot == ~\E t \in Tasks : state[t] = "sleeping" /\ Slot(t) \in slots
NeverAllDone == ~\A t \in Tasks : state[t] = "done"

=============================================================================
