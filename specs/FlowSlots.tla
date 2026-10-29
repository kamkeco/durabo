----------------------------- MODULE FlowSlots ------------------------------
(***************************************************************************)
(* Flow-control slots (E09): a concurrency limit per key.                   *)
(*                                                                          *)
(* Sources: docs/spec/state-machine.md T03, T09, T17, T20, T21; invariant   *)
(* I7 in docs/spec/invariants.md; epics/E09-flow-control.md; the SQL in     *)
(* sql/ripresa/750_flow.sql and 200_claim.sql.                              *)
(*                                                                          *)
(* All tasks share one key with limit Limit. The key has Limit slot rows,   *)
(* Slots. Each is either a free token (a row of ripresa.flow_free) or a     *)
(* holder (a row of ripresa.flow_slots) owned by an attempt <<task,         *)
(* epoch>>; every transaction that moves a slot deletes one row and inserts *)
(* the other, so a slot is always exactly one of the two. No claim locks the *)
(* key: claims spread over the tokens, so a hot key isn't one hot row.      *)
(*                                                                          *)
(*   claim: lock the task row (SKIP LOCKED); lock a free token (SKIP        *)
(*     LOCKED); COMMIT turns the token into a holder for the new epoch and  *)
(*     runs the task (T03). With no token it could lock (none free, or      *)
(*     every free one locked by another claim) it parks the task as held    *)
(*     (T20). A task that kept its slot through a sleep re-keys its holder  *)
(*     to the new epoch instead. A claim can be killed before COMMIT: its   *)
(*     transaction rolls back and changes nothing.                          *)
(*   exit (complete, fail, ... by the lease holder) and expiry (T17, by     *)
(*     tick): in the transaction that ends the attempt, turn the attempt's  *)
(*     holder back into a token and admit one held task (T21), if the free  *)
(*     tokens outnumber the tasks admitted and not yet claimed. Holder rows *)
(*     are only ever locked by their own task's transactions, which hold    *)
(*     its row first, so freeing never waits.                               *)
(*   sleep or wait (T09, T10): ends the attempt. By default the slot goes   *)
(*     with it, as on exit; a limit configured to keep slots (Retain) lets  *)
(*     the task keep it until it runs again or ends.                        *)
(*   reaper pass (tick): visits every running task whose lease had expired  *)
(*     when the pass began; skips a row that is locked (SKIP LOCKED), and   *)
(*     reaps the rest. So the recovery promise is the first *eligible*      *)
(*     pass, one that can lock the row, not every pass.                     *)
(*   admission job (tick): a held task becomes ready while the free tokens  *)
(*     outnumber the admitted tasks not yet claimed (T21). A claim that     *)
(*     parks while a slot frees, or while a claim it skipped rolls back,    *)
(*     commits a held task that the freer couldn't see: this job is what    *)
(*     admits it (NeverStranded shows the race happens).                    *)
(*                                                                          *)
(* PassStart only starts a pass that has something to visit, and every     *)
(* finished state stutters explicitly, so TLC's deadlock check is on.       *)
(*                                                                          *)
(* Variant:                                                                 *)
(*   "correct"    as above;                                                 *)
(*   "nokeylock"  claim takes a free token without locking its row (it      *)
(*                trusts what it read): must violate                        *)
(*                SlotsNeverOverAllocated;                                  *)
(*   "reapleaks"  expiry ends the attempt but leaves its holder, as an      *)
(*                exception handler that rolls back the release would:      *)
(*                must violate EligibleSlotFreedInPass.                     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Tasks,      \* task ids
    Limit,      \* the key's concurrency limit
    MaxLost,    \* lost leases each task may retry after
    MaxSleeps,  \* sleeps or waits, all tasks together
    MaxAborts,  \* claims killed before COMMIT, all tasks together
    Retain,     \* TRUE: the limit keeps a sleeping or waiting task's slot
    Variant     \* "correct", "nokeylock" or "reapleaks"

ASSUME Limit \in Nat \ {0} /\ MaxLost \in Nat /\ MaxSleeps \in Nat /\ MaxAborts \in Nat
ASSUME Retain \in BOOLEAN
ASSUME Variant \in {"correct", "nokeylock", "reapleaks"}

None == "none"
Nobody == <<None, 0>>   \* a slot without a holder
MaxEpoch == MaxLost + MaxSleeps + 1
Epochs == 1..MaxEpoch
Slots == 1..Limit

VARIABLES
    state,      \* state[t]: "ready", "held", "running", "sleeping" or "done"
    epoch,      \* epoch[t]: claims so far
    lost,       \* lost[t]: lost leases so far
    sleeps,     \* sleeps and waits so far, all tasks together
    aborts,     \* claims killed before COMMIT so far
    expired,    \* expired[t]: the lease has run out (meaningful while running)
    rowLocked,  \* rowLocked[t]: a transaction holds t's row lock
    free,       \* the free tokens: rows of flow_free
    holder,     \* holder[s]: <<task, epoch>> of the attempt owning slot s (a flow_slots row), or Nobody
    slotLock,   \* slotLock[s]: the claim holding token s's row lock, or None
    admitted,   \* tasks admitted (T21) and not yet claimed
    cpc,        \* cpc[t]: t's claim transaction, and the token it locked
    hpc,        \* hpc[t]: a lease-owned call of t's holder in flight
    pass,       \* the reaper pass: "off" or "on"
    todo,       \* tasks the current pass has still to visit
    eligible,   \* attempts the current pass found unlocked and expired
    skipped,    \* ghost: a pass skipped an expired holder because its row was locked
    leakAtEnd   \* ghost: a pass ended with a slot of an attempt it found eligible

vars == <<state, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder, slotLock,
          admitted, cpc, hpc, pass, todo, eligible, skipped, leakAtEnd>>

TypeOK ==
    /\ state \in [Tasks -> {"ready", "held", "running", "sleeping", "done"}]
    /\ epoch \in [Tasks -> 0..MaxEpoch]
    /\ lost \in [Tasks -> 0..MaxLost]
    /\ sleeps \in 0..MaxSleeps
    /\ aborts \in 0..MaxAborts
    /\ expired \in [Tasks -> BOOLEAN]
    /\ rowLocked \in [Tasks -> BOOLEAN]
    /\ free \subseteq Slots
    /\ holder \in [Slots -> (Tasks \X Epochs) \union {Nobody}]
    /\ slotLock \in [Slots -> Tasks \union {None}]
    /\ admitted \subseteq Tasks
    /\ cpc \in [Tasks -> [phase: {"idle", "took", "park", "kept"}, slot: Slots \union {0}]]
    /\ hpc \in [Tasks -> {"idle", "call"}]
    /\ pass \in {"off", "on"}
    /\ todo \subseteq Tasks /\ eligible \subseteq Tasks \X Epochs
    /\ skipped \in BOOLEAN /\ leakAtEnd \in BOOLEAN

Init ==
    /\ state = [t \in Tasks |-> "ready"]
    /\ epoch = [t \in Tasks |-> 0]
    /\ lost = [t \in Tasks |-> 0]
    /\ sleeps = 0
    /\ aborts = 0
    /\ expired = [t \in Tasks |-> FALSE]
    /\ rowLocked = [t \in Tasks |-> FALSE]
    /\ free = Slots
    /\ holder = [s \in Slots |-> Nobody]
    /\ slotLock = [s \in Slots |-> None]
    /\ admitted = {}
    /\ cpc = [t \in Tasks |-> [phase |-> "idle", slot |-> 0]]
    /\ hpc = [t \in Tasks |-> "idle"]
    /\ pass = "off"
    /\ todo = {}
    /\ eligible = {}
    /\ skipped = FALSE
    /\ leakAtEnd = FALSE

Running == {t \in Tasks : state[t] = "running"}
Held == {t \in Tasks : state[t] = "held"}

\* The slots t's current attempt holds (or kept through a sleep).
SlotsOf(t) == {s \in Slots : holder[s] = <<t, epoch[t]>>}

\* The holders without the slots in S, which become tokens again.
Without(S) == [s \in Slots |-> IF s \in S THEN Nobody ELSE holder[s]]

\* Slots S were freed: admit one held task in the same transaction (T21), when
\* the free tokens (fr, after the release) outnumber the admitted tasks.
AdmitOne(st, fr) ==
    IF (\E h \in Tasks : st[h] = "held") /\ Cardinality(fr) > Cardinality(admitted)
    THEN \E h \in {u \in Tasks : st[u] = "held"} :
           /\ state' = [st EXCEPT ![h] = "ready"]
           /\ admitted' = admitted \union {h}
    ELSE /\ state' = st
         /\ UNCHANGED admitted

(***************************************************************************)
(* Claim                                                                    *)
(***************************************************************************)

\* Lock the task row (SKIP LOCKED) and, unless the task kept its slot, a free
\* token another claim doesn't hold (SKIP LOCKED); with none, the claim will
\* park. Both locks are taken in the claim's transaction before it decides
\* and only it can release them, so one step stands for the two.
ClaimLock(t) ==
    /\ state[t] = "ready" /\ cpc[t].phase = "idle" /\ ~rowLocked[t]
    /\ rowLocked' = [rowLocked EXCEPT ![t] = TRUE]
    /\ IF SlotsOf(t) # {}
       THEN /\ cpc' = [cpc EXCEPT ![t].phase = "kept"]
            /\ UNCHANGED slotLock
       ELSE IF Variant = "nokeylock"
       THEN IF free # {}
            THEN /\ \E s \in free : cpc' = [cpc EXCEPT ![t] = [phase |-> "took", slot |-> s]]
                 /\ UNCHANGED slotLock
            ELSE /\ cpc' = [cpc EXCEPT ![t].phase = "park"]
                 /\ UNCHANGED slotLock
       ELSE IF \E s \in free : slotLock[s] = None
            THEN \E s \in {u \in free : slotLock[u] = None} :
                   /\ slotLock' = [slotLock EXCEPT ![s] = t]
                   /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "took", slot |-> s]]
            ELSE /\ cpc' = [cpc EXCEPT ![t].phase = "park"]
                 /\ UNCHANGED slotLock
    /\ UNCHANGED <<state, epoch, lost, sleeps, aborts, expired, free, holder, admitted,
                   hpc, pass, todo, eligible, skipped, leakAtEnd>>

ClaimCommit(t) ==
    LET e == epoch[t] + 1
        c == cpc[t]
    IN
    /\ c.phase \in {"took", "park", "kept"}
    /\ IF c.phase = "park"
       THEN /\ state' = [state EXCEPT ![t] = "held"]          \* T20
            /\ UNCHANGED <<epoch, expired, free, holder, slotLock>>
       ELSE /\ state' = [state EXCEPT ![t] = "running"]       \* T03
            /\ epoch' = [epoch EXCEPT ![t] = e]
            /\ expired' = [expired EXCEPT ![t] = FALSE]
            /\ IF c.phase = "kept"
               THEN /\ holder' = [s \in Slots |-> IF s \in SlotsOf(t) THEN <<t, e>> ELSE holder[s]]
                    /\ UNCHANGED <<free, slotLock>>
               ELSE /\ holder' = [holder EXCEPT ![c.slot] = <<t, e>>]
                    /\ free' = free \ {c.slot}
                    /\ slotLock' = IF slotLock[c.slot] = t
                                   THEN [slotLock EXCEPT ![c.slot] = None] ELSE slotLock
    /\ admitted' = admitted \ {t}
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "idle", slot |-> 0]]
    /\ UNCHANGED <<lost, sleeps, aborts, hpc, pass, todo, eligible, skipped, leakAtEnd>>

\* The worker is killed mid-claim: the transaction rolls back.
ClaimAbort(t) ==
    /\ cpc[t].phase # "idle" /\ aborts < MaxAborts
    /\ aborts' = aborts + 1
    /\ slotLock' = [s \in Slots |-> IF slotLock[s] = t THEN None ELSE slotLock[s]]
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "idle", slot |-> 0]]
    /\ UNCHANGED <<state, epoch, lost, sleeps, expired, free, holder, admitted, hpc, pass,
                   todo, eligible, skipped, leakAtEnd>>

(***************************************************************************)
(* The lease holder                                                         *)
(***************************************************************************)

LeaseRunsOut(t) ==
    /\ state[t] = "running" /\ ~expired[t]
    /\ expired' = [expired EXCEPT ![t] = TRUE]
    /\ UNCHANGED <<state, epoch, lost, sleeps, aborts, rowLocked, free, holder, slotLock,
                   admitted, cpc, hpc, pass, todo, eligible, skipped, leakAtEnd>>

\* A lease-owned call locks the task row ... A holder whose lease has run
\* out gets lease_lost and stops (contract section 6, steps 5 and 7), but a
\* call it started earlier may still hold the row when the reaper comes.
CallStart(t) ==
    /\ state[t] = "running" /\ ~expired[t] /\ hpc[t] = "idle" /\ ~rowLocked[t]
    /\ rowLocked' = [rowLocked EXCEPT ![t] = TRUE]
    /\ hpc' = [hpc EXCEPT ![t] = "call"]
    /\ UNCHANGED <<state, epoch, lost, sleeps, aborts, expired, free, holder, slotLock,
                   admitted, cpc, pass, todo, eligible, skipped, leakAtEnd>>

\* ... and either changes nothing about slots (renew, a checkpoint, or
\* lease_lost) ...
CallKeep(t) ==
    /\ hpc[t] = "call"
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<state, epoch, lost, sleeps, aborts, expired, free, holder, slotLock,
                   admitted, cpc, pass, todo, eligible, skipped, leakAtEnd>>

\* ... or ends the attempt, freeing its slot in the same transaction ...
CallExit(t) ==
    /\ hpc[t] = "call" /\ state[t] = "running"
    /\ holder' = Without(SlotsOf(t))
    /\ free' = free \union SlotsOf(t)
    /\ AdmitOne([state EXCEPT ![t] = "done"], free \union SlotsOf(t))
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<epoch, lost, sleeps, aborts, expired, slotLock, cpc, pass, todo,
                   eligible, skipped, leakAtEnd>>

\* ... or suspends it (sleep, wait), keeping the slot only if the limit says so.
CallSleep(t) ==
    /\ hpc[t] = "call" /\ state[t] = "running"
    /\ sleeps < MaxSleeps
    /\ sleeps' = sleeps + 1
    /\ IF Retain
       THEN /\ state' = [state EXCEPT ![t] = "sleeping"]
            /\ UNCHANGED <<holder, free, admitted>>
       ELSE /\ holder' = Without(SlotsOf(t))
            /\ free' = free \union SlotsOf(t)
            /\ AdmitOne([state EXCEPT ![t] = "sleeping"], free \union SlotsOf(t))
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<epoch, lost, aborts, expired, slotLock, cpc, pass, todo, eligible,
                   skipped, leakAtEnd>>

\* The sleep is over (tick promotes it) or the wait is resolved.
Wake(t) ==
    /\ state[t] = "sleeping" /\ ~rowLocked[t]
    /\ state' = [state EXCEPT ![t] = "ready"]
    /\ UNCHANGED <<epoch, lost, sleeps, aborts, expired, rowLocked, free, holder, slotLock,
                   admitted, cpc, hpc, pass, todo, eligible, skipped, leakAtEnd>>

(***************************************************************************)
(* tick: the reaper pass and the admission job                              *)
(***************************************************************************)

PassStart ==
    /\ pass = "off"
    /\ \E t \in Tasks : state[t] = "running" /\ expired[t]
    /\ pass' = "on"
    /\ todo' = {t \in Tasks : state[t] = "running" /\ expired[t]}
    /\ eligible' = {}
    /\ UNCHANGED <<state, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder,
                   slotLock, admitted, cpc, hpc, skipped, leakAtEnd>>

\* A locked row is skipped. Otherwise reap (T17): the attempt is lost, the
\* task retries or fails, the attempt's slot becomes a token again.
PassVisit(t) ==
    /\ pass = "on" /\ t \in todo
    /\ todo' = todo \ {t}
    /\ IF rowLocked[t] \/ ~(state[t] = "running" /\ expired[t])
       THEN /\ skipped' = (skipped \/ (rowLocked[t] /\ state[t] = "running" /\ expired[t]))
            /\ UNCHANGED <<state, lost, free, holder, admitted, eligible>>
       ELSE LET S == IF Variant = "reapleaks" THEN {} ELSE SlotsOf(t) IN
            /\ eligible' = eligible \union {<<t, epoch[t]>>}
            /\ holder' = Without(S)
            /\ free' = free \union S
            /\ lost' = [lost EXCEPT ![t] = IF @ < MaxLost THEN @ + 1 ELSE @]
            /\ AdmitOne([state EXCEPT ![t] = IF lost[t] < MaxLost THEN "ready" ELSE "done"],
                        free \union S)
            /\ UNCHANGED skipped
    /\ UNCHANGED <<epoch, sleeps, aborts, expired, rowLocked, slotLock, cpc, hpc, pass,
                   leakAtEnd>>

PassEnd ==
    /\ pass = "on" /\ todo = {}
    /\ pass' = "off"
    /\ leakAtEnd' = (leakAtEnd \/ \E s \in Slots : holder[s] \in eligible)
    /\ UNCHANGED <<state, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder,
                   slotLock, admitted, cpc, hpc, todo, eligible, skipped>>

\* Admission job: a held task becomes ready while the free tokens, locked or
\* not, outnumber the admitted tasks not yet claimed (T21).
AdmitJob(t) ==
    /\ state[t] = "held" /\ Cardinality(free) > Cardinality(admitted)
    /\ state' = [state EXCEPT ![t] = "ready"]
    /\ admitted' = admitted \union {t}
    /\ UNCHANGED <<epoch, lost, sleeps, aborts, expired, rowLocked, free, holder, slotLock,
                   cpc, hpc, pass, todo, eligible, skipped, leakAtEnd>>

\* Every task is done and nothing is in flight: only stuttering is left.
Done == /\ \A t \in Tasks : state[t] = "done" /\ cpc[t].phase = "idle" /\ hpc[t] = "idle"
        /\ pass = "off"
Finished == Done /\ UNCHANGED vars

Next ==
    \/ \E t \in Tasks :
         \/ ClaimLock(t) \/ ClaimCommit(t) \/ ClaimAbort(t)
         \/ LeaseRunsOut(t) \/ CallStart(t) \/ CallKeep(t) \/ CallExit(t)
         \/ CallSleep(t) \/ Wake(t) \/ PassVisit(t) \/ AdmitJob(t)
    \/ PassStart \/ PassEnd \/ Finished

\* Holders may crash, so their calls get no fairness beyond finishing a
\* transaction that holds a row lock. Claims, the clock, wake-ups and tick
\* keep going.
Fairness ==
    /\ \A t \in Tasks :
         /\ WF_vars(ClaimLock(t)) /\ WF_vars(ClaimCommit(t))
         /\ WF_vars(LeaseRunsOut(t)) /\ WF_vars(CallKeep(t)) /\ WF_vars(Wake(t))
         /\ WF_vars(PassVisit(t)) /\ WF_vars(AdmitJob(t))
    /\ WF_vars(PassStart) /\ WF_vars(PassEnd)

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties (I7 in docs/spec/invariants.md)                               *)
(***************************************************************************)

\* I7(1): never more running tasks than the limit, and every slot is exactly
\* one of a free token and a holder (the catalog's conservation check: tokens
\* plus holders equal the limit, with no slot both).
SlotsNeverOverAllocated ==
    /\ Cardinality(Running) <= Limit
    /\ \A s \in Slots : (s \in free) = (holder[s] = Nobody)

\* I7(2): every running attempt holds its own slot, and a slot belongs to its
\* task's latest attempt: running, or (Retain) suspended or woken and not yet
\* claimed again. Nothing else holds one, once every eligible pass has run.
SlotsOwnedByAttempts ==
    /\ \A t \in Running : SlotsOf(t) # {}
    /\ \A s \in Slots :
         holder[s] # Nobody =>
           LET t == holder[s][1] IN
           /\ holder[s][2] = epoch[t]
           /\ \/ state[t] = "running"
              \/ Retain /\ state[t] \in {"sleeping", "ready"}

\* I7(3): a pass frees the slot of every expired attempt it could lock.
EligibleSlotFreedInPass == ~leakAtEnd

\* I7(3), eventually: an expired attempt's slot is freed, by the first pass
\* that finds its row unlocked.
ExpiredSlotEventuallyFreed ==
    \A t \in Tasks, e \in Epochs :
        (/\ \E s \in Slots : holder[s] = <<t, e>>
         /\ epoch[t] = e /\ state[t] = "running" /\ expired[t])
            ~> ~\E s \in Slots : holder[s] = <<t, e>>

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
NeverSleptHoldingSlot == ~\E t \in Tasks : state[t] = "sleeping" /\ SlotsOf(t) # {}
NeverAllDone == ~\A t \in Tasks : state[t] = "done"
\* A claim was killed before COMMIT.
NeverAborted == aborts = 0
\* A task is held while a token is free for it, and nothing in flight will
\* admit it: only the admission job can (the park raced a free).
NeverStranded ==
    ~(/\ Held # {} /\ Cardinality(free) > Cardinality(admitted)
      /\ \A t \in Tasks : cpc[t].phase = "idle" /\ hpc[t] = "idle"
      /\ pass = "off")

=============================================================================
