----------------------------- MODULE FlowSlots ------------------------------
(***************************************************************************)
(* Flow-control slots (E09): a concurrency limit per key, and its changes.  *)
(*                                                                          *)
(* Sources: docs/spec/state-machine.md T03, T09, T17, T20, T21; invariant   *)
(* I7 in docs/spec/invariants.md; epics/E09-flow-control.md; the SQL in     *)
(* sql/ripresa/750_flow.sql, 755_flow_claim.sql, 760_flow_tick.sql and      *)
(* 200_claim.sql.                                                           *)
(*                                                                          *)
(* All tasks share one key, whose limit starts at Limit. Its slots are      *)
(* rows, each either a free token (a row of ripresa.flow_free) or a holder  *)
(* (a row of ripresa.flow_slots) owned by an attempt <<task, epoch>>; every *)
(* transaction that moves a slot deletes one row and inserts the other, so  *)
(* a slot is always exactly one of the two. A lowered limit owes slots      *)
(* (rows of ripresa.flow_owed, counted in owed): tokens + holders - owed =  *)
(* the limit at every commit. No claim locks the key: claims spread over    *)
(* the tokens, so a hot key isn't one hot row.                              *)
(*                                                                          *)
(*   claim: lock the task row (SKIP LOCKED); lock a free token (SKIP        *)
(*     LOCKED). While an owed row it can lock (SKIP LOCKED) is beside the   *)
(*     token, both pay the debt and it locks another token. COMMIT deletes  *)
(*     the pairs and turns the last token into a holder for the new epoch  *)
(*     (T03). With no token it could lock (none free, or every free one     *)
(*     locked by another transaction), or with owed rows left that only     *)
(*     other transactions hold, a free or a claim paying them, which may    *)
(*     still roll back (review N2), it parks the task as held (T20). A      *)
(*     transaction pays at most 100 debts and then leaves its task ready    *)
(*     (review N3): this model's few slots never reach that bound, and its  *)
(*     effect, debts paid and nothing taken, is the flow job's JobPay. A    *)
(*     task that kept its slot through a sleep re-keys its holder to the    *)
(*     new epoch instead; once the limit is removed, it drops it and runs   *)
(*     without a slot. A claim can be killed before COMMIT: its transaction *)
(*     rolls back and changes nothing.                                      *)
(*   exit (complete, fail, ... by the lease holder) and expiry (T17, by     *)
(*     tick): in the transaction that ends the attempt, delete the          *)
(*     attempt's holder; it pays an owed row the transaction can lock (SKIP *)
(*     LOCKED), or becomes a token again and admits one held task (T21) if  *)
(*     the free tokens outnumber the tasks admitted and not yet claimed, or *)
(*     nothing when the limit is gone. Holder rows are locked only by their *)
(*     own task's transactions, which hold its row first, and by the flow   *)
(*     job's sweep, which takes the task's row first (SKIP LOCKED); never   *)
(*     by put_queue. So freeing never waits. The lease holder's exit that   *)
(*     pays an owed row is two steps, the owed row locked and then COMMIT   *)
(*     or a rollback (a 40001, a client's transaction): while it is in      *)
(*     flight, other frees can't lock that row (review N2). It stands for   *)
(*     every free: the reaper's and a sleep's are one step, which only      *)
(*     leaves out interleavings the exit has.                               *)
(*   sleep or wait (T09, T10): ends the attempt. By default the slot goes   *)
(*     with it, as on exit; a limit configured to keep slots (Retain) lets  *)
(*     the task keep it until it runs again or ends. Once the limit is      *)
(*     removed, the flow job's sweep deletes a sleeping task's holder but   *)
(*     leaves a waiting one's, as it leaves a running one's: the calls that *)
(*     wake a waiting task (a send, a child's end) lock its row and wait,   *)
(*     and the sweep never makes a worker's call wait for tick. Its next    *)
(*     claim drops the holder, or its end frees it.                         *)
(*   reaper pass (tick): visits every running task whose lease had expired  *)
(*     when the pass began; skips a row that is locked (SKIP LOCKED), and   *)
(*     reaps the rest. So the recovery promise is the first *eligible*      *)
(*     pass, one that can lock the row, not every pass.                     *)
(*   flow job (tick): a held task becomes ready while the free tokens       *)
(*     outnumber the admitted tasks not yet claimed (T21), and every held   *)
(*     task once the limit is removed. A claim that parks while a slot      *)
(*     frees, or while a claim it skipped rolls back, commits a held task   *)
(*     that the freer couldn't see: this job is what admits it              *)
(*     (NeverStranded shows the race happens). Once the limit is removed,   *)
(*     the job also sweeps its tokens and the holders of tasks that are     *)
(*     neither running nor waiting, each after the task's row, all SKIP     *)
(*     LOCKED. And it pays the limit's debts with its tokens, a token and   *)
(*     an owed row that no transaction holds deleted together (JobPay), as  *)
(*     a claim does.                                                        *)
(*   put_queue (an administrator, up to MaxChanges times, one at a time:    *)
(*     the queue's advisory lock): Lower deletes free tokens, waiting for   *)
(*     claims that hold them, and owes the rest; its owed rows are          *)
(*     invisible until it commits, so a free that runs meanwhile returns a  *)
(*     token beside them, which the next claim pays with. Raise adds        *)
(*     tokens, at once; claims pay what the limit still owes with them.     *)
(*     Remove deletes the tokens, waiting for the claims that hold any,     *)
(*     and the limit; a free that runs meanwhile still sees the limit and   *)
(*     pays an owed row, or returns a token, which the flow job sweeps with *)
(*     the owed rows left. It never takes an owed row or a holder row, and  *)
(*     never a task. A removed limit isn't set again here: a new limit is a *)
(*     new row, whose slots the tasks running under the old one don't      *)
(*     hold.                                                                *)
(*                                                                          *)
(* PassStart only starts a pass that has something to visit, and every     *)
(* finished state stutters explicitly, so TLC's deadlock check is on.       *)
(*                                                                          *)
(* Variant:                                                                 *)
(*   "correct"       as above;                                              *)
(*   "nokeylock"     claim takes a free token without locking its row (it   *)
(*                   trusts what it read): must violate                     *)
(*                   SlotsNeverOverAllocated;                               *)
(*   "reapleaks"     expiry ends the attempt but leaves its holder, as an   *)
(*                   exception handler that rolls back the release would:   *)
(*                   must violate EligibleSlotFreedInPass;                  *)
(*   "removeholders" Remove also deletes the limit's holder rows (review    *)
(*                   F1): must violate NoWorkerWaitsOnPutQueue;             *)
(*   "ignoreowed"    claim takes a token without looking for an owed row    *)
(*                   beside it (review F2): must violate NoGrantAtLimit;    *)
(*   "ignorelocked"  claim takes a token when it can lock no owed row,      *)
(*                   without looking for owed rows other transactions hold  *)
(*                   (review N2): must violate NoGrantAtLimit;              *)
(*   "snapshots"     correct, with one REPEATABLE READ transaction of a     *)
(*                   holder's worker (contract section 3, "Snapshots";      *)
(*                   review B1): SnapBegin takes its snapshot (snapx: the   *)
(*                   owed rows and the limit as of then), limit changes may *)
(*                   commit after it, and SnapFreeTake then frees the       *)
(*                   holder's slot and takes one for a ready task in the    *)
(*                   same transaction, as one claim does when it fails an   *)
(*                   expired head that kept its slot and takes the next.    *)
(*                   Both lock the limit's row first (flow_fresh): a change *)
(*                   committed since the snapshot fails the transaction     *)
(*                   with 40001, so what they decide from is the committed *)
(*                   state;                                                 *)
(*   "snapshotfree"  the same transaction decides from its snapshot: the    *)
(*                   free misses a debt a lowering committed since and      *)
(*                   returns a token, and the take grants it: must violate  *)
(*                   NoGrantAtLimit.                                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Tasks,      \* task ids
    Limit,      \* the key's concurrency limit at the start
    MaxLimit,   \* the largest limit Raise sets (>= Limit)
    MaxChanges, \* put_queue's limit changes, all together
    MaxLost,    \* lost leases each task may retry after
    MaxSleeps,  \* sleeps or waits, all tasks together
    MaxAborts,  \* claims killed before COMMIT, all tasks together
    Retain,     \* TRUE: the limit keeps a sleeping or waiting task's slot
    Variant     \* "correct", "nokeylock", "reapleaks", "removeholders", "ignoreowed" or "ignorelocked"

ASSUME Limit \in Nat \ {0} /\ MaxLimit \in Nat /\ MaxLimit >= Limit
ASSUME MaxChanges \in Nat /\ MaxLost \in Nat /\ MaxSleeps \in Nat /\ MaxAborts \in Nat
ASSUME Retain \in BOOLEAN
ASSUME Variant \in {"correct", "nokeylock", "reapleaks", "removeholders", "ignoreowed", "ignorelocked",
                    "snapshots", "snapshotfree"}

None == "none"
Nobody == <<None, 0>>   \* a slot without a holder
MaxEpoch == MaxLost + MaxSleeps + 1
Epochs == 1..MaxEpoch
\* Slot numbers: tokens + holders = the limit + what it owes, and a lowering
\* owes fewer slots than there are tasks, so this many numbers never run out.
SlotIds == 1..(MaxLimit + Cardinality(Tasks))
\* No put_queue in flight.
NoAdmin == [op |-> "none", to |-> 0, tokens |-> {}, holders |-> {}]
Min(a, b) == IF a < b THEN a ELSE b
NoSnap == [phase |-> "idle", t |-> None, owed |-> 0, limit |-> 0, stale |-> FALSE]
SnapshotVariant == Variant \in {"snapshots", "snapshotfree"}
\* A limit change committed: an open snapshot predates it.
Stale(x) == IF x.phase = "open" THEN [x EXCEPT !.stale = TRUE] ELSE x

VARIABLES
    state,      \* state[t]: "ready", "held", "running", "sleeping", "waiting" or "done"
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
    cpc,        \* cpc[t]: t's claim transaction, the token it took and the tokens it pays debts with
    hpc,        \* hpc[t]: a lease-owned call of t's holder in flight ("call"), or its exit, an owed row locked to pay and not committed ("pay")
    pass,       \* the reaper pass: "off" or "on"
    todo,       \* tasks the current pass has still to visit
    eligible,   \* attempts the current pass found unlocked and expired
    limit,      \* the limit committed: max_running, or 0 once removed
    owed,       \* committed owed rows (flow_owed)
    adm,        \* put_queue in flight: what it has locked, and its new limit
    changes,    \* limit changes started so far
    skipped,    \* ghost: a pass skipped an expired holder because its row was locked
    leakAtEnd,  \* ghost: a pass ended with a slot of an attempt it found eligible
    overGrant,  \* ghost: a claim took a token while the slots in use reached the limit
    waited,     \* ghost: a worker's transaction needed a row put_queue holds
    paid,       \* ghost: a claim paid a debt with a token beside an owed row
    orphaned,   \* ghost: a removal committed beside a token a free returned meanwhile
    seen,       \* ghost: what the witnesses below look for, reached
    snapx       \* "snapshots"/"snapshotfree": the holder's REPEATABLE READ transaction

vars == <<snapx, state, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder, slotLock,
          admitted, cpc, hpc, pass, todo, eligible, limit, owed, adm, changes, skipped,
          leakAtEnd, overGrant, waited, paid, orphaned, seen>>

TypeOK ==
    /\ state \in [Tasks -> {"ready", "held", "running", "sleeping", "waiting", "done"}]
    /\ epoch \in [Tasks -> 0..MaxEpoch]
    /\ lost \in [Tasks -> 0..MaxLost]
    /\ sleeps \in 0..MaxSleeps
    /\ aborts \in 0..MaxAborts
    /\ expired \in [Tasks -> BOOLEAN]
    /\ rowLocked \in [Tasks -> BOOLEAN]
    /\ free \subseteq SlotIds
    /\ holder \in [SlotIds -> (Tasks \X Epochs) \union {Nobody}]
    /\ slotLock \in [SlotIds -> Tasks \union {None}]
    /\ admitted \subseteq Tasks
    /\ cpc \in [Tasks -> [phase: {"idle", "took", "park", "kept", "free"}, slot: SlotIds \union {0},
                          pay: SUBSET SlotIds]]
    /\ hpc \in [Tasks -> {"idle", "call", "pay"}]
    /\ pass \in {"off", "on"}
    /\ todo \subseteq Tasks /\ eligible \subseteq Tasks \X Epochs
    /\ limit \in 0..MaxLimit /\ owed \in 0..Cardinality(Tasks) /\ changes \in 0..MaxChanges
    /\ adm \in [op: {"none", "lower", "remove"}, to: 0..MaxLimit, tokens: SUBSET SlotIds,
                holders: SUBSET SlotIds]
    /\ skipped \in BOOLEAN /\ leakAtEnd \in BOOLEAN /\ overGrant \in BOOLEAN
    /\ waited \in BOOLEAN /\ paid \in BOOLEAN /\ orphaned \in BOOLEAN
    /\ seen \subseteq {"debtpark", "jobpay", "payabort"}
    /\ snapx \in [phase: {"idle", "open", "used"}, t: Tasks \union {None}, owed: Nat,
                  limit: 0..MaxLimit, stale: BOOLEAN]

Init ==
    /\ state = [t \in Tasks |-> "ready"]
    /\ epoch = [t \in Tasks |-> 0]
    /\ lost = [t \in Tasks |-> 0]
    /\ sleeps = 0
    /\ aborts = 0
    /\ expired = [t \in Tasks |-> FALSE]
    /\ rowLocked = [t \in Tasks |-> FALSE]
    /\ free = 1..Limit
    /\ holder = [s \in SlotIds |-> Nobody]
    /\ slotLock = [s \in SlotIds |-> None]
    /\ admitted = {}
    /\ cpc = [t \in Tasks |-> [phase |-> "idle", slot |-> 0, pay |-> {}]]
    /\ hpc = [t \in Tasks |-> "idle"]
    /\ pass = "off"
    /\ todo = {}
    /\ eligible = {}
    /\ limit = Limit
    /\ owed = 0
    /\ adm = NoAdmin
    /\ changes = 0
    /\ skipped = FALSE
    /\ leakAtEnd = FALSE
    /\ overGrant = FALSE
    /\ waited = FALSE
    /\ paid = FALSE
    /\ orphaned = FALSE
    /\ seen = {}
    /\ snapx = NoSnap

Running == {t \in Tasks : state[t] = "running"}
Held == {t \in Tasks : state[t] = "held"}
HolderSlots == {s \in SlotIds : holder[s] # Nobody}

\* The slots t's current attempt holds (or kept through a sleep).
SlotsOf(t) == {s \in SlotIds : holder[s] = <<t, epoch[t]>>}

\* The holders without the slots in S.
Without(S) == [s \in SlotIds |-> IF s \in S THEN Nobody ELSE holder[s]]

\* Owed rows no other transaction holds: claims hold one per token they pay
\* with, an exit paying one holds it until it commits; put_queue holds none.
\* A lowering's own owed rows are invisible until it commits.
OwedFree == owed - Cardinality(UNION {cpc[u].pay : u \in Tasks})
                 - Cardinality({u \in Tasks : hpc[u] = "pay"})

\* Tokens a claim can lock: no claim holds them and no put_queue deletes them.
Lockable == {s \in free : slotLock[s] = None /\ s \notin adm.tokens}

\* A worker's transaction deletes or updates the holders S: it would wait if
\* put_queue held one.
Touch(S) == waited' = (waited \/ S \cap adm.holders # {})

\* Slots S were freed: admit one held task in the same transaction (T21), when
\* the limit has room: the free tokens (fr, after the release) minus its owed
\* rows, locked or not, outnumber the admitted tasks (flow_room: a token beside
\* a debt pays it at the next claim, which would park the task again).
AdmitOne(st, fr) ==
    IF (\E h \in Tasks : st[h] = "held") /\ Cardinality(fr) > owed + Cardinality(admitted)
    THEN \E h \in {u \in Tasks : st[u] = "held"} :
           /\ state' = [st EXCEPT ![h] = "ready"]
           /\ admitted' = admitted \union {h}
    ELSE /\ state' = st
         /\ UNCHANGED admitted

\* The transaction that sets the task states st frees the holders S (at most
\* one: there is one limit): each pays an owed row it can lock, or becomes a
\* token and admits a held task, or, once the limit is removed, just goes.
Release(S, st) ==
    /\ holder' = Without(S)
    /\ Touch(S)
    /\ IF S = {}
       THEN /\ state' = st
            /\ UNCHANGED <<snapx, free, owed, admitted>>
       ELSE IF OwedFree > 0
       THEN /\ owed' = owed - 1
            /\ state' = st
            /\ UNCHANGED <<snapx, free, admitted>>
       ELSE IF limit > 0
       THEN /\ free' = free \union S
            /\ AdmitOne(st, free \union S)
            /\ UNCHANGED owed
       ELSE /\ state' = st
            /\ UNCHANGED <<snapx, free, owed, admitted>>

(***************************************************************************)
(* Claim                                                                    *)
(***************************************************************************)

\* Lock the task row (SKIP LOCKED) and, unless the task kept its slot, the
\* tokens: pairs of a token and an owed row, both SKIP LOCKED, while there
\* are, then one token for the task; with none left, or with owed rows left
\* that only other transactions hold (it sees them, but can't lock one), the
\* claim will park, and a token it locked stays locked until it ends.
\* Every lock is taken in the claim's transaction before it decides and only
\* it can release them, so one step stands for them all.
ClaimLock(t) ==
    /\ state[t] = "ready" /\ cpc[t].phase = "idle" /\ ~rowLocked[t]
    /\ rowLocked' = [rowLocked EXCEPT ![t] = TRUE]
    /\ Touch(SlotsOf(t))
    /\ IF limit = 0
       THEN /\ cpc' = [cpc EXCEPT ![t].phase = "free"]
            /\ UNCHANGED <<snapx, slotLock, overGrant, paid, seen>>
       ELSE IF SlotsOf(t) # {}
       THEN /\ cpc' = [cpc EXCEPT ![t].phase = "kept"]
            /\ UNCHANGED <<snapx, slotLock, overGrant, paid, seen>>
       ELSE IF Variant = "nokeylock"
       THEN /\ IF free # {}
               THEN \E s \in free : cpc' = [cpc EXCEPT ![t] = [phase |-> "took", slot |-> s, pay |-> {}]]
               ELSE cpc' = [cpc EXCEPT ![t].phase = "park"]
            /\ UNCHANGED <<snapx, slotLock, overGrant, paid, seen>>
       ELSE LET k == IF Variant = "ignoreowed" THEN 0 ELSE Min(Cardinality(Lockable), OwedFree)
                \* Owed rows left after its pairs: other transactions' (review N2).
                heldDebt == Variant \notin {"ignoreowed", "ignorelocked"} /\ owed > k
            IN \E P \in SUBSET Lockable :
                 /\ Cardinality(P) = k
                 /\ paid' = (paid \/ P # {})
                 /\ IF Lockable \ P # {} /\ ~heldDebt
                    THEN \E s \in Lockable \ P :
                           /\ slotLock' = [u \in SlotIds |-> IF u \in P \union {s} THEN t ELSE slotLock[u]]
                           /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "took", slot |-> s, pay |-> P]]
                           /\ overGrant' = (overGrant \/
                                Cardinality(HolderSlots) + Cardinality({u \in Tasks : cpc[u].phase = "took"})
                                  >= limit)
                           /\ UNCHANGED seen
                    ELSE /\ \E X \in SUBSET (Lockable \ P) :
                              /\ Cardinality(X) = Min(1, Cardinality(Lockable \ P))
                              /\ slotLock' = [u \in SlotIds |-> IF u \in P \union X THEN t ELSE slotLock[u]]
                         /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "park", slot |-> 0, pay |-> P]]
                         /\ seen' = IF Lockable \ P # {} THEN seen \union {"debtpark"} ELSE seen
                         /\ UNCHANGED overGrant
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, aborts, expired, free, holder, admitted,
                   hpc, pass, todo, eligible, limit, owed, adm, changes, skipped, leakAtEnd,
                   orphaned>>

ClaimCommit(t) ==
    LET e == epoch[t] + 1
        c == cpc[t]
    IN
    /\ c.phase # "idle"
    /\ IF c.phase = "park"
       THEN /\ state' = [state EXCEPT ![t] = "held"]          \* T20
            /\ UNCHANGED <<snapx, epoch, expired, holder>>
       ELSE /\ state' = [state EXCEPT ![t] = "running"]       \* T03
            /\ epoch' = [epoch EXCEPT ![t] = e]
            /\ expired' = [expired EXCEPT ![t] = FALSE]
            /\ holder' = CASE c.phase = "kept" ->
                                [s \in SlotIds |-> IF s \in SlotsOf(t) THEN <<t, e>> ELSE holder[s]]
                           [] c.phase = "free" -> Without(SlotsOf(t))
                           [] OTHER -> [holder EXCEPT ![c.slot] = <<t, e>>]
    /\ free' = free \ (c.pay \union (IF c.phase = "took" THEN {c.slot} ELSE {}))
    /\ owed' = owed - Cardinality(c.pay)
    /\ slotLock' = [s \in SlotIds |-> IF slotLock[s] = t THEN None ELSE slotLock[s]]
    /\ admitted' = admitted \ {t}
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "idle", slot |-> 0, pay |-> {}]]
    /\ UNCHANGED <<snapx, lost, sleeps, aborts, hpc, pass, todo, eligible, limit, adm, changes,
                   skipped, leakAtEnd, overGrant, waited, paid, orphaned, seen>>

\* The worker is killed mid-claim: the transaction rolls back.
ClaimAbort(t) ==
    /\ cpc[t].phase # "idle" /\ aborts < MaxAborts
    /\ aborts' = aborts + 1
    /\ slotLock' = [s \in SlotIds |-> IF slotLock[s] = t THEN None ELSE slotLock[s]]
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ cpc' = [cpc EXCEPT ![t] = [phase |-> "idle", slot |-> 0, pay |-> {}]]
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, expired, free, holder, admitted, hpc, pass,
                   todo, eligible, limit, owed, adm, changes, skipped, leakAtEnd, overGrant,
                   waited, paid, orphaned, seen>>

(***************************************************************************)
(* The lease holder                                                         *)
(***************************************************************************)

LeaseRunsOut(t) ==
    /\ state[t] = "running" /\ ~expired[t]
    /\ expired' = [expired EXCEPT ![t] = TRUE]
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, aborts, rowLocked, free, holder, slotLock,
                   admitted, cpc, hpc, pass, todo, eligible, limit, owed, adm, changes,
                   skipped, leakAtEnd, overGrant, waited, paid, orphaned, seen>>

\* A lease-owned call locks the task row ... A holder whose lease has run
\* out gets lease_lost and stops (contract section 6, steps 5 and 7), but a
\* call it started earlier may still hold the row when the reaper comes.
CallStart(t) ==
    /\ state[t] = "running" /\ ~expired[t] /\ hpc[t] = "idle" /\ ~rowLocked[t]
    /\ rowLocked' = [rowLocked EXCEPT ![t] = TRUE]
    /\ hpc' = [hpc EXCEPT ![t] = "call"]
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, aborts, expired, free, holder, slotLock,
                   admitted, cpc, pass, todo, eligible, limit, owed, adm, changes, skipped,
                   leakAtEnd, overGrant, waited, paid, orphaned, seen>>

\* ... and either changes nothing about slots (renew, a checkpoint, or
\* lease_lost) ...
CallKeep(t) ==
    /\ hpc[t] = "call"
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, aborts, expired, free, holder, slotLock,
                   admitted, cpc, pass, todo, eligible, limit, owed, adm, changes, skipped,
                   leakAtEnd, overGrant, waited, paid, orphaned, seen>>

\* ... or ends the attempt, freeing its slot in the same transaction. One
\* that pays an owed row does it in two steps: here it deletes the holder and
\* locks the owed row, which no other free can lock while it is in flight;
\* COMMIT (CallPay) or a rollback (CallPayAbort) follows ...
CallExit(t) ==
    /\ hpc[t] = "call" /\ state[t] = "running"
    /\ IF SlotsOf(t) # {} /\ OwedFree > 0
       THEN /\ hpc' = [hpc EXCEPT ![t] = "pay"]
            /\ Touch(SlotsOf(t))
            /\ UNCHANGED <<snapx, state, rowLocked, free, holder, owed, admitted>>
       ELSE /\ Release(SlotsOf(t), [state EXCEPT ![t] = "done"])
            /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
            /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<snapx, epoch, lost, sleeps, aborts, expired, slotLock, cpc, pass, todo,
                   eligible, limit, adm, changes, skipped, leakAtEnd, overGrant, paid, orphaned, seen>>

\* ... and commits: the holder is gone and the debt paid ...
CallPay(t) ==
    /\ hpc[t] = "pay"
    /\ state' = [state EXCEPT ![t] = "done"]
    /\ holder' = Without(SlotsOf(t))
    /\ owed' = owed - 1
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<snapx, epoch, lost, sleeps, aborts, expired, free, slotLock, admitted, cpc, pass,
                   todo, eligible, limit, adm, changes, skipped, leakAtEnd, overGrant, waited,
                   paid, orphaned, seen>>

\* ... or rolls back (a 40001 at REPEATABLE READ, a client's transaction): the
\* attempt runs on, holding its slot, and the owed row is free again.
CallPayAbort(t) ==
    /\ hpc[t] = "pay" /\ aborts < MaxAborts
    /\ aborts' = aborts + 1
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ seen' = seen \union {"payabort"}
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, expired, free, holder, slotLock, admitted, cpc,
                   pass, todo, eligible, limit, owed, adm, changes, skipped, leakAtEnd, overGrant,
                   waited, paid, orphaned>>

\* ... or suspends it, a sleep or a wait (E06's receive, wait_tasks), keeping
\* the slot only if the limit says so.
CallSleep(t) ==
    /\ hpc[t] = "call" /\ state[t] = "running"
    /\ sleeps < MaxSleeps
    /\ sleeps' = sleeps + 1
    /\ \E kind \in {"sleeping", "waiting"} :
         IF Retain
         THEN /\ state' = [state EXCEPT ![t] = kind]
              /\ UNCHANGED <<snapx, holder, free, owed, admitted, waited>>
         ELSE Release(SlotsOf(t), [state EXCEPT ![t] = kind])
    /\ rowLocked' = [rowLocked EXCEPT ![t] = FALSE]
    /\ hpc' = [hpc EXCEPT ![t] = "idle"]
    /\ UNCHANGED <<snapx, epoch, lost, aborts, expired, slotLock, cpc, pass, todo, eligible,
                   limit, adm, changes, skipped, leakAtEnd, overGrant, paid, orphaned, seen>>

\* The sleep is over (tick promotes it) or the wait is resolved.
Wake(t) ==
    /\ state[t] \in {"sleeping", "waiting"} /\ ~rowLocked[t]
    /\ state' = [state EXCEPT ![t] = "ready"]
    /\ UNCHANGED <<snapx, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder, slotLock,
                   admitted, cpc, hpc, pass, todo, eligible, limit, owed, adm, changes,
                   skipped, leakAtEnd, overGrant, waited, paid, orphaned, seen>>

(***************************************************************************)
(* tick: the reaper pass and the flow job                                   *)
(***************************************************************************)

PassStart ==
    /\ pass = "off"
    /\ \E t \in Tasks : state[t] = "running" /\ expired[t]
    /\ pass' = "on"
    /\ todo' = {t \in Tasks : state[t] = "running" /\ expired[t]}
    /\ eligible' = {}
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder,
                   slotLock, admitted, cpc, hpc, limit, owed, adm, changes, skipped,
                   leakAtEnd, overGrant, waited, paid, orphaned, seen>>

\* A locked row is skipped. Otherwise reap (T17): the attempt is lost, the
\* task retries or fails, the attempt's slot is released.
PassVisit(t) ==
    /\ pass = "on" /\ t \in todo
    /\ todo' = todo \ {t}
    /\ IF rowLocked[t] \/ ~(state[t] = "running" /\ expired[t])
       THEN /\ skipped' = (skipped \/ (rowLocked[t] /\ state[t] = "running" /\ expired[t]))
            /\ UNCHANGED <<snapx, state, lost, free, holder, owed, admitted, eligible, waited>>
       ELSE LET S == IF Variant = "reapleaks" THEN {} ELSE SlotsOf(t) IN
            /\ eligible' = eligible \union {<<t, epoch[t]>>}
            /\ lost' = [lost EXCEPT ![t] = IF @ < MaxLost THEN @ + 1 ELSE @]
            /\ Release(S, [state EXCEPT ![t] = IF lost[t] < MaxLost THEN "ready" ELSE "done"])
            /\ UNCHANGED skipped
    /\ UNCHANGED <<snapx, epoch, sleeps, aborts, expired, rowLocked, slotLock, cpc, hpc, pass,
                   limit, adm, changes, leakAtEnd, overGrant, paid, orphaned, seen>>

PassEnd ==
    /\ pass = "on" /\ todo = {}
    /\ pass' = "off"
    /\ leakAtEnd' = (leakAtEnd \/ \E s \in SlotIds : holder[s] \in eligible)
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder,
                   slotLock, admitted, cpc, hpc, todo, eligible, limit, owed, adm, changes,
                   skipped, overGrant, waited, paid, orphaned, seen>>

\* The flow job's admission: a held task becomes ready while the limit has
\* room: the free tokens, locked or not, minus its owed rows outnumber the
\* admitted tasks not yet claimed (T21, flow_room); once the limit is
\* removed, it waits for nothing. Any held task, atomically, under weak
\* fairness: since round 10 of the rate build the SQL visit takes held tasks
\* through a charged, resumable frontier (flow_limit_window: the first 10, then
\* on from a saved position, skipping tasks other transactions hold), which
\* examines every held task within a bounded number of visits of its limit, so
\* a held task beside room is still admitted eventually: the abstraction, and
\* NeverStranded's reading (the race leaves only the job to admit it), stand.
\* What the model doesn't count is how many visits that takes (not the next
\* tick: core-contract.md, "The flow job").
AdmitJob(t) ==
    /\ state[t] = "held"
    /\ limit = 0 \/ Cardinality(free) > owed + Cardinality(admitted)
    /\ state' = [state EXCEPT ![t] = "ready"]
    /\ admitted' = IF limit = 0 THEN admitted ELSE admitted \union {t}
    /\ UNCHANGED <<snapx, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder, slotLock,
                   cpc, hpc, pass, todo, eligible, limit, owed, adm, changes, skipped,
                   leakAtEnd, overGrant, waited, paid, orphaned, seen>>

\* The flow job pays the limit's debts with its tokens, as a claim does: a
\* token no claim holds and put_queue doesn't delete, and an owed row no
\* transaction holds, both SKIP LOCKED, deleted together (flow_pay_debts). A
\* claim that has paid 100 debts leaves the rest to it.
JobPay ==
    /\ Lockable # {} /\ OwedFree > 0
    /\ \E s \in Lockable : free' = free \ {s}
    /\ owed' = owed - 1
    /\ seen' = seen \union {"jobpay"}
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, aborts, expired, rowLocked, holder, slotLock,
                   admitted, cpc, hpc, pass, todo, eligible, limit, adm, changes, skipped,
                   leakAtEnd, overGrant, waited, paid, orphaned>>

\* The flow job's sweep of a removed limit: the tokens and owed rows no claim
\* holds, and the holders of tasks that are neither running nor waiting (the
\* calls that wake a waiting task lock its row, waiting), each after its
\* task's row, all SKIP LOCKED.
Sweep ==
    LET T == {s \in free : slotLock[s] = None}
        H == {s \in HolderSlots : state[holder[s][1]] \notin {"running", "waiting"}
                                  /\ ~rowLocked[holder[s][1]]}
    IN
    /\ limit = 0 /\ (T \union H # {} \/ OwedFree > 0)
    /\ free' = free \ T
    /\ owed' = owed - OwedFree
    /\ holder' = Without(H)
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, aborts, expired, rowLocked, slotLock, admitted,
                   cpc, hpc, pass, todo, eligible, limit, adm, changes, skipped,
                   leakAtEnd, overGrant, waited, paid, orphaned, seen>>

(***************************************************************************)
(* put_queue: the limit's changes                                           *)
(***************************************************************************)

\* Lowering to n: delete free tokens, waiting for the claims that hold any,
\* and owe the rest, in rows nobody sees until COMMIT.
LowerStart(n) ==
    /\ adm.op = "none" /\ changes < MaxChanges /\ 0 < n /\ n < limit
    /\ \A s \in free : slotLock[s] = None
    /\ \E T \in SUBSET free :
         /\ Cardinality(T) = Min(limit - n, Cardinality(free))
         /\ adm' = [NoAdmin EXCEPT !.op = "lower", !.to = n, !.tokens = T]
    /\ changes' = changes + 1
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder,
                   slotLock, admitted, cpc, hpc, pass, todo, eligible, limit, owed, skipped,
                   leakAtEnd, overGrant, waited, paid, orphaned, seen>>

LowerCommit ==
    /\ adm.op = "lower"
    /\ free' = free \ adm.tokens
    /\ owed' = owed + (limit - adm.to - Cardinality(adm.tokens))
    /\ limit' = adm.to
    /\ adm' = NoAdmin
    /\ snapx' = Stale(snapx)
    /\ UNCHANGED <<state, epoch, lost, sleeps, aborts, expired, rowLocked, holder, slotLock,
                   admitted, cpc, hpc, pass, todo, eligible, changes, skipped, leakAtEnd,
                   overGrant, waited, paid, orphaned, seen>>

\* Raising to n adds tokens, at once: it locks nothing anyone else takes. What
\* the limit still owes, the next claims pay with them, as they pay a token a
\* free returned beside a lowering. The flow job admits what they make room for.
Raise(n) ==
    /\ adm.op = "none" /\ changes < MaxChanges /\ limit > 0 /\ limit < n /\ n <= MaxLimit
    /\ \E N \in SUBSET (SlotIds \ (free \union HolderSlots)) :
         /\ Cardinality(N) = n - limit
         /\ free' = free \union N
    /\ limit' = n
    /\ changes' = changes + 1
    /\ snapx' = Stale(snapx)
    /\ UNCHANGED <<state, epoch, lost, sleeps, aborts, expired, rowLocked, holder, slotLock,
                   admitted, cpc, hpc, pass, todo, eligible, owed, adm, skipped, leakAtEnd,
                   overGrant, waited, paid, orphaned, seen>>

\* Removing: delete the tokens, waiting for the claims that hold any, and the
\* limit's row. Owed rows are left to frees and the sweep, so a free that runs
\* meanwhile pays one instead of returning a token a claim could take; holders
\* are left to their tasks and the sweep ("removeholders": deleted too).
RemoveStart ==
    /\ adm.op = "none" /\ changes < MaxChanges /\ limit > 0
    /\ \A s \in free : slotLock[s] = None
    /\ adm' = [NoAdmin EXCEPT !.op = "remove", !.tokens = free,
                              !.holders = IF Variant = "removeholders" THEN HolderSlots ELSE {}]
    /\ changes' = changes + 1
    /\ UNCHANGED <<snapx, state, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder,
                   slotLock, admitted, cpc, hpc, pass, todo, eligible, limit, owed, skipped,
                   leakAtEnd, overGrant, waited, paid, orphaned, seen>>

RemoveCommit ==
    /\ adm.op = "remove"
    /\ free' = free \ adm.tokens
    /\ holder' = Without(adm.holders)
    /\ limit' = 0
    /\ adm' = NoAdmin
    /\ orphaned' = (orphaned \/ free \ adm.tokens # {})
    /\ snapx' = Stale(snapx)
    /\ UNCHANGED <<state, epoch, lost, sleeps, aborts, expired, rowLocked, slotLock, admitted,
                   cpc, hpc, pass, todo, eligible, owed, changes, skipped, leakAtEnd, overGrant,
                   waited, paid, seen>>

\* "snapshots"/"snapshotfree": t's holder's worker begins a REPEATABLE READ
\* transaction, whose snapshot has the owed rows and the limit as of now.
SnapBegin(t) ==
    /\ SnapshotVariant /\ snapx.phase = "idle"
    /\ state[t] = "running" /\ SlotsOf(t) # {} /\ hpc[t] = "idle" /\ ~rowLocked[t]
    /\ snapx' = [phase |-> "open", t |-> t, owed |-> owed, limit |-> limit, stale |-> FALSE]
    /\ UNCHANGED <<state, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder,
                   slotLock, admitted, cpc, hpc, pass, todo, eligible, limit, owed, adm, changes,
                   skipped, leakAtEnd, overGrant, waited, paid, orphaned, seen>>

\* The rest of that transaction, in one step under t's and u's row locks: t's
\* attempt ends, freeing its slot, then u, ready, is claimed. "snapshots":
\* flow_fresh locked the limit's row first, so a change committed since the
\* snapshot fails it with 40001, and otherwise the debts it sees are the
\* committed ones. "snapshotfree": the free pays only a debt the snapshot has,
\* and the take sees no other.
SnapFreeTake(t, u) ==
    LET S0 == SlotsOf(t)
        fresh == Variant = "snapshots"
        lim == IF fresh THEN limit ELSE snapx.limit
        payFree == IF fresh THEN OwedFree > 0 ELSE Min(snapx.owed, OwedFree) > 0
        owed1 == IF payFree THEN owed - 1 ELSE owed
        free1 == IF ~payFree /\ lim > 0 THEN free \union S0 ELSE free
        seenDebt == IF fresh THEN owed1 > 0
                    ELSE snapx.owed - (IF payFree THEN 1 ELSE 0) > 0
        tokens == {s \in free1 : slotLock[s] = None /\ s \notin adm.tokens}
    IN
    /\ snapx.phase = "open" /\ snapx.t = t /\ u # t
    /\ state[t] = "running" /\ S0 # {} /\ hpc[t] = "idle" /\ ~rowLocked[t]
    /\ state[u] = "ready" /\ cpc[u].phase = "idle" /\ ~rowLocked[u]
    /\ snapx' = [snapx EXCEPT !.phase = "used"]
    /\ IF fresh /\ snapx.stale
       THEN UNCHANGED <<state, epoch, lost, sleeps, aborts, expired, rowLocked, free, holder,
                       slotLock, admitted, cpc, hpc, pass, todo, eligible, limit, owed, adm,
                       changes, skipped, leakAtEnd, overGrant, waited, paid, orphaned, seen>>
       ELSE /\ owed' = owed1
            /\ IF ~seenDebt /\ lim > 0 /\ tokens # {}
               THEN \E s \in tokens :
                      /\ free' = free1 \ {s}
                      /\ holder' = [x \in SlotIds |-> IF x = s THEN <<u, epoch[u] + 1>>
                                                     ELSE IF x \in S0 THEN Nobody ELSE holder[x]]
                      /\ state' = [state EXCEPT ![t] = "done", ![u] = "running"]
                      /\ epoch' = [epoch EXCEPT ![u] = @ + 1]
                      /\ expired' = [expired EXCEPT ![u] = FALSE]
                      /\ admitted' = admitted \ {u}
                      /\ overGrant' = (overGrant \/
                           Cardinality(HolderSlots \ S0) + Cardinality({x \in Tasks : cpc[x].phase = "took"})
                             >= limit)
               ELSE /\ free' = free1
                    /\ holder' = Without(S0)
                    /\ state' = [state EXCEPT ![t] = "done"]
                    /\ UNCHANGED <<epoch, expired, admitted, overGrant>>
            /\ UNCHANGED <<lost, sleeps, aborts, rowLocked, slotLock, cpc, hpc, pass, todo,
                           eligible, limit, adm, changes, skipped, leakAtEnd, waited, paid,
                           orphaned, seen>>

\* Every task is done and nothing is in flight: only stuttering is left.
Done == /\ \A t \in Tasks : state[t] = "done" /\ cpc[t].phase = "idle" /\ hpc[t] = "idle"
        /\ pass = "off" /\ adm.op = "none"
Finished == Done /\ UNCHANGED vars

Next ==
    \/ \E t \in Tasks :
         \/ ClaimLock(t) \/ ClaimCommit(t) \/ ClaimAbort(t)
         \/ LeaseRunsOut(t) \/ CallStart(t) \/ CallKeep(t) \/ CallExit(t)
         \/ CallPay(t) \/ CallPayAbort(t)
         \/ CallSleep(t) \/ Wake(t) \/ PassVisit(t) \/ AdmitJob(t)
    \/ \E n \in 1..MaxLimit : LowerStart(n) \/ Raise(n)
    \/ PassStart \/ PassEnd \/ JobPay \/ Sweep \/ LowerCommit \/ RemoveStart \/ RemoveCommit
    \/ \E t, u \in Tasks : SnapBegin(t) \/ SnapFreeTake(t, u)
    \/ Finished

\* Holders may crash, so their calls get no fairness beyond finishing a
\* transaction that holds a row lock. Claims, the clock, wake-ups, tick and
\* an administrator's transaction keep going; limit changes may never come.
Fairness ==
    /\ \A t \in Tasks :
         /\ WF_vars(ClaimLock(t)) /\ WF_vars(ClaimCommit(t))
         /\ WF_vars(LeaseRunsOut(t)) /\ WF_vars(CallKeep(t)) /\ WF_vars(CallPay(t))
         /\ WF_vars(Wake(t)) /\ WF_vars(PassVisit(t)) /\ WF_vars(AdmitJob(t))
    /\ WF_vars(PassStart) /\ WF_vars(PassEnd) /\ WF_vars(JobPay) /\ WF_vars(Sweep)
    /\ WF_vars(LowerCommit) /\ WF_vars(RemoveCommit)

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties (I7 in docs/spec/invariants.md)                               *)
(***************************************************************************)

\* I7(1): no slot is both a token and a holder, tokens plus holders equal the
\* limit plus what it owes, and so never more running tasks than that, while
\* the limit exists.
SlotsNeverOverAllocated ==
    /\ \A s \in SlotIds : ~(s \in free /\ holder[s] # Nobody)
    /\ limit > 0 =>
         /\ Cardinality(free) + Cardinality(HolderSlots) = limit + owed
         /\ Cardinality(Running) <= limit + owed

\* I7(1), changes: a claim takes a token only while the slots in use (holders
\* and the tokens other claims are taking) are fewer than the limit in force,
\* the committed one. A lowered limit grants nothing until running tasks fall
\* below it.
NoGrantAtLimit == ~overGrant

\* I7(3), changes: no worker's transaction (a claim, a lease-owned call, the
\* reaper) ever needs a row put_queue holds.
NoWorkerWaitsOnPutQueue == ~waited

\* I7(2): every running attempt holds its own slot while the limit exists,
\* and a slot belongs to its task's latest attempt: running, or (Retain)
\* suspended or woken and not yet claimed again. Nothing else holds one, once
\* every eligible pass has run.
SlotsOwnedByAttempts ==
    /\ \A t \in Running : limit > 0 => SlotsOf(t) # {}
    /\ \A s \in SlotIds :
         holder[s] # Nobody =>
           LET t == holder[s][1] IN
           /\ holder[s][2] = epoch[t]
           /\ \/ state[t] = "running"
              \/ Retain /\ state[t] \in {"sleeping", "waiting", "ready"}

\* I7(3): a pass frees the slot of every expired attempt it could lock.
EligibleSlotFreedInPass == ~leakAtEnd

\* I7(3), eventually: an expired attempt's slot is freed, by the first pass
\* that finds its row unlocked.
ExpiredSlotEventuallyFreed ==
    \A t \in Tasks, e \in Epochs :
        (/\ \E s \in SlotIds : holder[s] = <<t, e>>
         /\ epoch[t] = e /\ state[t] = "running" /\ expired[t])
            ~> ~\E s \in SlotIds : holder[s] = <<t, e>>

\* A held task is eventually admitted, so nothing is stranded behind a limit.
HeldEventuallyAdmitted == \A t \in Tasks : state[t] = "held" ~> state[t] # "held"

\* A removed limit's rows all go: its tokens, owed rows and holders.
RemovedLimitCleared == limit = 0 ~> (free = {} /\ owed = 0 /\ HolderSlots = {})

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
\* A task is held while the limit has room for it, and nothing in flight will
\* admit it: only the admission job can (the park raced a free).
NeverStranded ==
    ~(/\ Held # {} /\ Cardinality(free) > owed + Cardinality(admitted)
      /\ \A t \in Tasks : cpc[t].phase = "idle" /\ hpc[t] = "idle"
      /\ pass = "off")
\* A free overlapped a lowering, and a claim paid the debt with its token.
NeverPaidAtClaim == ~paid
\* A free overlapped a removal and left a token of the removed limit.
NeverOrphanToken == ~orphaned
\* A task kept its slot past the removal of its limit (the sweep or its next
\* claim deletes it).
NeverKeptPastRemoval ==
    ~(limit = 0 /\ \E s \in HolderSlots : state[holder[s][1]] # "running")
\* A waiting task kept its slot past the removal of its limit, which the sweep
\* leaves to its next claim or its end.
NeverWaitedPastRemoval ==
    ~(limit = 0 /\ \E s \in HolderSlots : state[holder[s][1]] = "waiting")
\* A claim parked beside a token it could lock, because the owed rows left
\* were other transactions' to pay (review N2).
NeverParkedOnHeldDebt == "debtpark" \notin seen
\* The flow job paid a debt with a token.
NeverPaidByJob == "jobpay" \notin seen
\* An exit that had locked an owed row to pay rolled back.
NeverPayAborted == "payabort" \notin seen

\* "snapshots": the transaction's snapshot predates a lowering that committed
\* since, which owes slots the snapshot doesn't have.
NeverSnapshotStale == ~(snapx.phase = "open" /\ snapx.stale /\ snapx.owed < owed)

=============================================================================
