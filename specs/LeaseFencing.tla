---------------------------- MODULE LeaseFencing ----------------------------
(***************************************************************************)
(* Claims, leases, fencing and lease recovery in Ripresa.                   *)
(*                                                                          *)
(* Sources: docs/design/core-contract.md sections 2 and 3, and              *)
(* docs/spec/state-machine.md transitions T02-T09 and T14-T17.             *)
(*                                                                          *)
(* Delivery is at least once: once a lease has expired, a second worker may *)
(* run the task while the first is still executing. What must never happen *)
(* is the first worker changing the task, or writing a checkpoint, after    *)
(* the second claim. Every lease-owned function locks the task row (FOR NO  *)
(* KEY UPDATE), checks state = running, the epoch, the lease token and      *)
(* lease_expires_at > ripresa.now(), and writes under that lock.            *)
(*                                                                          *)
(* Modelling choices                                                        *)
(*                                                                          *)
(*  - A handler is one claim, the pair <<task, epoch>>. The lease token is  *)
(*    unique per claim, so it adds nothing to the race and is left out.     *)
(*  - A lease-owned call takes three steps: Start (the statement begins),   *)
(*    Lock (it gets the row lock, perhaps after waiting) and Finish (it     *)
(*    checks the fence, then commits or returns lease_lost). Other          *)
(*    transactions on the row can commit between Start and Lock, never      *)
(*    between Lock and Finish.                                              *)
(*  - Time is abstract. `expired` means the lease's expiry has passed on    *)
(*    the database clock; `due` means a scheduled task's run_at has. The    *)
(*    fence's clock test compares the lease with statement_timestamp(),     *)
(*    taken when the statement starts, before any lock wait, and a renewal  *)
(*    on another connection can move the lease meanwhile. So once a lease   *)
(*    has expired the model lets the clock test pass or fail freely, which  *)
(*    covers every clock behaviour, jumps included: fencing must not        *)
(*    depend on the clock, only on the lock, the state and the epoch.       *)
(*  - tick reaps with FOR UPDATE SKIP LOCKED, so it only touches an         *)
(*    unlocked row; claim, promote and cancel also need the row unlocked.   *)
(*  - Releases, sleeps and renewals are bounded so the model is finite.     *)
(*                                                                          *)
(* Variant selects how put_checkpoint is written:                           *)
(*   "correct"  it locks the task row and checks the fence under the lock;  *)
(*   "nolock"   it checks the fence in a subquery without locking the row,  *)
(*              then inserts (pgtask's fault, pgtask report section 2);     *)
(*   "nofence"  it inserts without checking the lease at all (Absurd's).    *)
(* Both broken variants must violate CheckpointsFenced.                     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Tasks,        \* task ids
    MaxAttempts,  \* max_attempts of every task
    MaxSuspends,  \* bound on successful releases and sleeps, all tasks together
    MaxRenews,    \* bound on successful renewals, all tasks together
    Seqs,         \* checkpoint sequence numbers a handler may write
    Variant       \* "correct", "nolock" or "nofence"

ASSUME MaxAttempts \in Nat \ {0}
ASSUME MaxSuspends \in Nat /\ MaxRenews \in Nat
ASSUME Seqs \subseteq Nat \ {0}
ASSUME Variant \in {"correct", "nolock", "nofence"}

VARIABLES
    state,       \* state[t]: the task's state
    epoch,       \* epoch[t]: claims so far, the fencing token
    failures,    \* failures[t]: failed attempts and lost leases
    due,         \* due[t]: run_at <= now (meaningful while scheduled or ready)
    expired,     \* expired[t]: lease_expires_at <= now (meaningful while running)
    cancelReq,   \* cancelReq[t]: cancel_requested
    attempt,     \* attempt[t][e]: outcome of the attempt with epoch e
    lock,        \* lock[t]: epoch of the handler holding the row lock, 0 if none
    ckpt,        \* ckpt[t][s]: epoch that wrote checkpoint s, 0 if none
    pc,          \* pc[<<t, e>>]: what the handler of claim e is doing
    suspends,    \* successful releases and sleeps so far
    renews,      \* successful renewals so far
    badCkpt,     \* ghost: a checkpoint was stored by a handler that wasn't live
    staleWrite   \* ghost: a transition was committed by a handler that wasn't live

vars == <<state, epoch, failures, due, expired, cancelReq, attempt, lock, ckpt,
          pc, suspends, renews, badCkpt, staleWrite>>

MaxEpoch == MaxAttempts + MaxSuspends
Epochs == 1..MaxEpoch
Handlers == Tasks \X Epochs
Terminal == {"succeeded", "failed", "cancelled"}
States == {"scheduled", "ready", "running"} \union Terminal
Outcomes == {"none", "running", "succeeded", "failed", "lost",
             "released", "suspended", "cancelled"}
Ops == {"ckpt", "renew", "complete", "fail", "failnr", "release", "sleep", "ack"}
Phases == {"off", "idle", "wait", "locked", "checked"}

Off  == [phase |-> "off", op |-> "none", seq |-> 0]
Idle == [phase |-> "idle", op |-> "none", seq |-> 0]

TypeOK ==
    /\ state \in [Tasks -> States]
    /\ epoch \in [Tasks -> 0..MaxEpoch]
    /\ failures \in [Tasks -> 0..MaxAttempts]
    /\ due \in [Tasks -> BOOLEAN]
    /\ expired \in [Tasks -> BOOLEAN]
    /\ cancelReq \in [Tasks -> BOOLEAN]
    /\ attempt \in [Tasks -> [Epochs -> Outcomes]]
    /\ lock \in [Tasks -> 0..MaxEpoch]
    /\ ckpt \in [Tasks -> [Seqs -> 0..MaxEpoch]]
    /\ pc \in [Handlers -> [phase: Phases, op: Ops \union {"none"},
                            seq: Seqs \union {0}]]
    /\ suspends \in 0..MaxSuspends
    /\ renews \in 0..MaxRenews
    /\ badCkpt \in BOOLEAN
    /\ staleWrite \in BOOLEAN

Init ==
    /\ state \in [Tasks -> {"scheduled", "ready"}]    \* T01 enqueue
    /\ epoch = [t \in Tasks |-> 0]
    /\ failures = [t \in Tasks |-> 0]
    /\ due = [t \in Tasks |-> state[t] = "ready"]
    /\ expired = [t \in Tasks |-> FALSE]
    /\ cancelReq = [t \in Tasks |-> FALSE]
    /\ attempt = [t \in Tasks |-> [e \in Epochs |-> "none"]]
    /\ lock = [t \in Tasks |-> 0]
    /\ ckpt = [t \in Tasks |-> [s \in Seqs |-> 0]]
    /\ pc = [h \in Handlers |-> Off]
    /\ suspends = 0
    /\ renews = 0
    /\ badCkpt = FALSE
    /\ staleWrite = FALSE

(***************************************************************************)
(* Helpers                                                                  *)
(***************************************************************************)

\* What the fence is meant to establish: e is the claim the task runs under.
Live(t, e) == state[t] = "running" /\ epoch[t] = e

\* The fence's clock test. While the lease is live it passes; once expired it
\* may go either way (statement_timestamp() predates the lock wait).
ClockOK(t) == IF expired[t] THEN BOOLEAN ELSE {TRUE}

\* Leaving `running` (or a waiting state) for s. The lease and any pending
\* cancellation go with the attempt; a ready task is due at once.
Leave(t, s) ==
    /\ state' = [state EXCEPT ![t] = s]
    /\ due' = [due EXCEPT ![t] = (s = "ready")]
    /\ expired' = [expired EXCEPT ![t] = FALSE]
    /\ cancelReq' = [cancelReq EXCEPT ![t] = FALSE]

\* Where a failed or lost attempt leaves the task (T06, T07, T17): cancelled
\* when cancellation is pending (OI-1), a retry while the budget lasts (after
\* a delay, or at once), otherwise failed.
AfterFailure(t, retryable) ==
    IF cancelReq[t] THEN {"cancelled"}
    ELSE IF retryable /\ failures[t] + 1 < MaxAttempts THEN {"scheduled", "ready"}
    ELSE {"failed"}

(***************************************************************************)
(* The clock                                                                *)
(***************************************************************************)

TimePasses(t) ==            \* the database clock reaches run_at
    /\ state[t] = "scheduled" /\ ~due[t]
    /\ due' = [due EXCEPT ![t] = TRUE]
    /\ UNCHANGED <<state, epoch, failures, expired, cancelReq, attempt, lock,
                   ckpt, pc, suspends, renews, badCkpt, staleWrite>>

LeaseRunsOut(t) ==          \* the database clock passes lease_expires_at
    /\ state[t] = "running" /\ ~expired[t]
    /\ expired' = [expired EXCEPT ![t] = TRUE]
    /\ UNCHANGED <<state, epoch, failures, due, cancelReq, attempt, lock,
                   ckpt, pc, suspends, renews, badCkpt, staleWrite>>

(***************************************************************************)
(* tick, claim and producers. Each is one transaction that needs the row.   *)
(***************************************************************************)

Promote(t) ==               \* T02
    /\ state[t] = "scheduled" /\ due[t] /\ lock[t] = 0
    /\ state' = [state EXCEPT ![t] = "ready"]
    /\ UNCHANGED <<epoch, failures, due, expired, cancelReq, attempt, lock,
                   ckpt, pc, suspends, renews, badCkpt, staleWrite>>

Claim(t) ==                 \* T03: epoch + 1, a new attempt, a new lease
    /\ state[t] = "ready" /\ lock[t] = 0
    /\ LET e == epoch[t] + 1 IN
         /\ state' = [state EXCEPT ![t] = "running"]
         /\ epoch' = [epoch EXCEPT ![t] = e]
         /\ attempt' = [attempt EXCEPT ![t][e] = "running"]
         /\ pc' = [pc EXCEPT ![<<t, e>>] = Idle]
    /\ UNCHANGED <<failures, due, expired, cancelReq, lock, ckpt, suspends,
                   renews, badCkpt, staleWrite>>

Reap(t) ==                  \* T17: a lost lease counts as a failure
    /\ state[t] = "running" /\ expired[t] /\ lock[t] = 0
    /\ attempt' = [attempt EXCEPT ![t][epoch[t]] = "lost"]
    /\ failures' = [failures EXCEPT ![t] = @ + 1]
    /\ \E s \in AfterFailure(t, TRUE) : Leave(t, s)
    /\ UNCHANGED <<epoch, lock, ckpt, pc, suspends, renews, badCkpt, staleWrite>>

CancelNow(t) ==             \* T14
    /\ state[t] \in {"scheduled", "ready"} /\ lock[t] = 0
    /\ Leave(t, "cancelled")
    /\ UNCHANGED <<epoch, failures, attempt, lock, ckpt, pc, suspends, renews,
                   badCkpt, staleWrite>>

RequestCancel(t) ==         \* T15
    /\ state[t] = "running" /\ ~cancelReq[t] /\ lock[t] = 0
    /\ cancelReq' = [cancelReq EXCEPT ![t] = TRUE]
    /\ UNCHANGED <<state, epoch, failures, due, expired, attempt, lock, ckpt,
                   pc, suspends, renews, badCkpt, staleWrite>>

(***************************************************************************)
(* Handlers: the lease holder, or a worker that still believes it is one.   *)
(***************************************************************************)

CanStart(h, op, s) ==
    /\ (op = "ckpt") = (s # 0)
    /\ op = "ckpt" => ckpt[h[1]][s] = 0        \* replays skip stored seqs
    /\ op = "renew" => renews < MaxRenews
    /\ op \in {"release", "sleep"} => suspends < MaxSuspends
    /\ op = "ack" => cancelReq[h[1]]            \* renew reported cancel_requested

Start(h, op, s) ==
    /\ pc[h].phase = "idle"
    /\ CanStart(h, op, s)
    /\ pc' = [pc EXCEPT ![h] = [phase |-> "wait", op |-> op, seq |-> s]]
    /\ UNCHANGED <<state, epoch, failures, due, expired, cancelReq, attempt,
                   lock, ckpt, suspends, renews, badCkpt, staleWrite>>

\* SELECT ... FOR NO KEY UPDATE. Every lease-owned function does this; in the
\* broken variants put_checkpoint doesn't.
Lock(h) ==
    /\ pc[h].phase = "wait"
    /\ pc[h].op # "ckpt" \/ Variant = "correct"
    /\ lock[h[1]] = 0
    /\ lock' = [lock EXCEPT ![h[1]] = h[2]]
    /\ pc' = [pc EXCEPT ![h].phase = "locked"]
    /\ UNCHANGED <<state, epoch, failures, due, expired, cancelReq, attempt,
                   ckpt, suspends, renews, badCkpt, staleWrite>>

\* The writes of a call whose fence passed, all in the locking transaction.
Commit(h) ==
    LET t == h[1]
        e == h[2]
        op == pc[h].op
        s == pc[h].seq
    IN
    /\ staleWrite' = (staleWrite \/ (op # "ckpt" /\ ~Live(t, e)))
    /\ badCkpt' = (badCkpt \/ (op = "ckpt" /\ ckpt[t][s] = 0 /\ ~Live(t, e)))
    /\ \/ /\ op = "ckpt"               \* stored, or exists: first write wins
          /\ ckpt' = [ckpt EXCEPT ![t][s] = IF @ = 0 THEN e ELSE @]
          /\ pc' = [pc EXCEPT ![h] = Idle]
          /\ UNCHANGED <<state, epoch, failures, due, expired, cancelReq,
                         attempt, suspends, renews>>
       \/ /\ op = "renew"              \* T04: the new expiry may already be past
          /\ renews' = renews + 1
          /\ \E b \in BOOLEAN : expired' = [expired EXCEPT ![t] = b]
          /\ pc' = [pc EXCEPT ![h] = Idle]
          /\ UNCHANGED <<state, epoch, failures, due, cancelReq, attempt, ckpt,
                         suspends>>
       \/ /\ op = "complete"           \* T05, also when cancellation is pending
          /\ attempt' = [attempt EXCEPT ![t][e] = "succeeded"]
          /\ Leave(t, "succeeded")
          /\ pc' = [pc EXCEPT ![h] = Off]
          /\ UNCHANGED <<epoch, failures, ckpt, suspends, renews>>
       \/ /\ op \in {"fail", "failnr"} \* T06, T07
          /\ attempt' = [attempt EXCEPT ![t][e] = "failed"]
          /\ failures' = [failures EXCEPT ![t] = @ + 1]
          /\ \E st \in AfterFailure(t, op = "fail") : Leave(t, st)
          /\ pc' = [pc EXCEPT ![h] = Off]
          /\ UNCHANGED <<epoch, ckpt, suspends, renews>>
       \/ /\ op \in {"release", "sleep"} \* T08, T09: no failure counted
          /\ attempt' = [attempt EXCEPT ![t][e] =
                           IF op = "release" THEN "released" ELSE "suspended"]
          /\ suspends' = suspends + 1
          /\ Leave(t, IF cancelReq[t] THEN "cancelled"
                      ELSE IF op = "release" THEN "ready" ELSE "scheduled")
          /\ pc' = [pc EXCEPT ![h] = Off]
          /\ UNCHANGED <<epoch, failures, ckpt, renews>>
       \/ /\ op = "ack"                \* T16
          /\ attempt' = [attempt EXCEPT ![t][e] = "cancelled"]
          /\ Leave(t, "cancelled")
          /\ pc' = [pc EXCEPT ![h] = Off]
          /\ UNCHANGED <<epoch, failures, ckpt, suspends, renews>>

\* Under the lock: check the fence, then commit or return lease_lost.
Finish(h) ==
    LET t == h[1]
        e == h[2]
    IN
    /\ pc[h].phase = "locked"
    /\ lock' = [lock EXCEPT ![t] = 0]
    /\ \E ok \in ClockOK(t) :
         IF Live(t, e) /\ ok
         THEN Commit(h)
         ELSE /\ pc' = [pc EXCEPT ![h] = Off]   \* lease_lost: nothing written
              /\ UNCHANGED <<state, epoch, failures, due, expired, cancelReq,
                             attempt, ckpt, suspends, renews, badCkpt,
                             staleWrite>>

\* Variant "nolock": the fence is a subquery on the statement's snapshot and
\* the task row isn't locked. The checkpoint's foreign key takes FOR KEY SHARE
\* on the task row, which doesn't conflict with FOR NO KEY UPDATE, so nothing
\* makes the insert wait for a takeover that commits in between.
CheckUnlocked(h) ==
    /\ Variant = "nolock"
    /\ pc[h].phase = "wait" /\ pc[h].op = "ckpt"
    /\ \E ok \in ClockOK(h[1]) :
         pc' = [pc EXCEPT ![h] = IF Live(h[1], h[2]) /\ ok
                                 THEN [@ EXCEPT !.phase = "checked"]
                                 ELSE Off]
    /\ UNCHANGED <<state, epoch, failures, due, expired, cancelReq, attempt,
                   lock, ckpt, suspends, renews, badCkpt, staleWrite>>

\* The INSERT ... ON CONFLICT DO NOTHING commits: after CheckUnlocked in
\* "nolock", straight away in "nofence".
InsertUnlocked(h) ==
    LET t == h[1]
        e == h[2]
        s == pc[h].seq
    IN
    /\ \/ Variant = "nolock" /\ pc[h].phase = "checked"
       \/ Variant = "nofence" /\ pc[h].phase = "wait"
    /\ pc[h].op = "ckpt"
    /\ ckpt' = [ckpt EXCEPT ![t][s] = IF @ = 0 THEN e ELSE @]
    /\ badCkpt' = (badCkpt \/ (ckpt[t][s] = 0 /\ ~Live(t, e)))
    /\ pc' = [pc EXCEPT ![h] = Idle]
    /\ UNCHANGED <<state, epoch, failures, due, expired, cancelReq, attempt,
                   lock, suspends, renews, staleWrite>>

Next ==
    \/ \E t \in Tasks :
         \/ TimePasses(t) \/ LeaseRunsOut(t) \/ Promote(t) \/ Claim(t)
         \/ Reap(t) \/ CancelNow(t) \/ RequestCancel(t)
    \/ \E h \in Handlers :
         \/ \E op \in Ops, s \in Seqs \union {0} : Start(h, op, s)
         \/ Lock(h) \/ Finish(h) \/ CheckUnlocked(h) \/ InsertUnlocked(h)

\* Workers may crash at any point, so handler steps get no fairness, except
\* that a transaction holding the row lock ends (PostgreSQL rolls back a dead
\* session). The clock, tick and claiming workers keep going.
Fairness ==
    /\ \A t \in Tasks :
         /\ WF_vars(TimePasses(t)) /\ WF_vars(LeaseRunsOut(t))
         /\ WF_vars(Promote(t)) /\ WF_vars(Claim(t)) /\ WF_vars(Reap(t))
    /\ \A h \in Handlers : WF_vars(Finish(h))

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Invariants (docs/spec/invariants.md)                                     *)
(***************************************************************************)

\* I1: exactly one running attempt while the task runs, and it is the current
\* epoch's; none otherwise.
AtMostOneLiveLease ==
    \A t \in Tasks, e \in Epochs : attempt[t][e] = "running" <=> Live(t, e)

\* I1: no handler but the live one ever commits a transition.
OnlyCurrentEpochWrites == ~staleWrite

\* I2: no checkpoint is stored by a handler whose claim isn't the live one.
CheckpointsFenced == ~badCkpt

\* I4: only due tasks become ready, so only due tasks run.
NoRunBeforeDue == \A t \in Tasks : state[t] \in {"ready", "running"} => due[t]

\* I5: failures counts failed and lost attempts and nothing else, so release
\* and sleep never use up a retry.
FailuresCountOnlyFailures ==
    \A t \in Tasks :
        failures[t] = Cardinality({e \in Epochs : attempt[t][e] \in {"failed", "lost"}})

\* S1-S6 of the state machine, as far as this model has them.
StatePredicates ==
    \A t \in Tasks :
        /\ cancelReq[t] => state[t] = "running"
        /\ expired[t] => state[t] = "running"
        /\ state[t] \notin Terminal => failures[t] < MaxAttempts
        /\ \A e \in Epochs : (attempt[t][e] = "none") <=> (e > epoch[t])
        /\ \A e \in Epochs : e > epoch[t] => pc[<<t, e>>].phase = "off"
        /\ lock[t] # 0 => pc[<<t, lock[t]>>].phase = "locked"

(***************************************************************************)
(* Temporal properties                                                      *)
(***************************************************************************)

\* I5: the fencing token never goes back.
EpochMonotonic == [][\A t \in Tasks : epoch'[t] >= epoch[t]]_vars

TerminalIsStable ==
    [][\A t \in Tasks : state[t] \in Terminal => state'[t] = state[t]]_vars

\* An attempt's outcome is written once.
AttemptOutcomesFinal ==
    [][\A t \in Tasks, e \in Epochs :
         attempt[t][e] \notin {"none", "running"} => attempt'[t][e] = attempt[t][e]]_vars

\* I2: first write wins; a stored checkpoint never changes.
CheckpointsImmutable ==
    [][\A t \in Tasks, s \in Seqs : ckpt[t][s] # 0 => ckpt'[t][s] = ckpt[t][s]]_vars

\* I6: no task is lost; every task ends, even when every worker crashes.
EventuallyTerminal == <>[](\A t \in Tasks : state[t] \in Terminal)

=============================================================================
