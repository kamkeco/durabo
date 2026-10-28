---------------------------- MODULE LeaseFencing ----------------------------
(***************************************************************************)
(* Claims, leases, fencing, lease recovery and forced cancellation.        *)
(*                                                                          *)
(* Sources: docs/design/core-contract.md sections 2 and 3, and              *)
(* docs/spec/state-machine.md transitions T02-T09, T14-T17 and T23.        *)
(*                                                                          *)
(* Delivery is at least once: once a lease has expired, a second worker may *)
(* run the task while the first is still executing. What must never happen *)
(* is the first worker changing the task, or writing a checkpoint, after    *)
(* the second claim; nor an expired lease coming back to life. Every        *)
(* lease-owned function locks the task row (FOR NO KEY UPDATE), samples     *)
(* ripresa.fence_now() under the lock, checks state = running, the epoch,   *)
(* the lease token and lease expiry > fence_now, and writes under the lock. *)
(*                                                                          *)
(* Modelling choices                                                        *)
(*                                                                          *)
(*  - A handler is one claim <<task, epoch>>, with two connections: "main"  *)
(*    makes the handler's calls (checkpoints and transitions), "renewer"    *)
(*    renews the lease, so a renewal can overlap a checkpoint or a          *)
(*    transition of the same epoch. The lease token is unique per claim,    *)
(*    so it adds nothing to the race and is left out.                       *)
(*  - A lease-owned call takes three steps: Start (the statement begins),   *)
(*    Lock (it gets the row lock, perhaps after waiting) and Finish (it     *)
(*    samples fence_now, checks the fence, then commits or returns          *)
(*    lease_lost). Other transactions on the row can commit between Start  *)
(*    and Lock, never between Lock and Finish.                              *)
(*  - Time is a finite refinement of the database clock: each timer holds  *)
(*    the whole time units left until it fires, and Tick advances the clock *)
(*    by one unit, decrementing every running timer. lease[t] is the time   *)
(*    left on the lease row (-1: no row; 0: expired, expires_at <=          *)
(*    fence_now); runIn[t] until a scheduled task's run_at; graceIn[t]      *)
(*    until a requested cancellation is enforced (OI-7). Tick is enabled    *)
(*    only while some timer runs, so a state with nothing pending can still *)
(*    deadlock, and TLC's deadlock check means something.                   *)
(*  - Start records whether the call's lease had already expired, unreaped, *)
(*    when its statement began (`late`): that is what ExpiredCallsFail is   *)
(*    about. A call that starts after its attempt ended is stopped by the   *)
(*    fence's epoch test, which CheckpointsFenced and                       *)
(*    OnlyCurrentEpochWrites cover.                                         *)
(*  - A call's arguments that only matter if it commits are chosen when it *)
(*    commits: whether a failure is retryable (T06 or T07), and whether a   *)
(*    suspension is a release (T08) or a sleep (T09) and for how long.      *)
(*  - With Jumps, the clock may also jump backwards: any timer may move     *)
(*    back up, which over-approximates every backward jump. Only fencing is *)
(*    checked then; expiry, no revival and timing need a monotonic clock.   *)
(*  - tick reaps and enforces cancellation with SKIP LOCKED, so it only     *)
(*    touches an unlocked row; claim, promote and cancel also need the row  *)
(*    unlocked.                                                             *)
(*  - Releases and sleeps are bounded (MaxSuspends), and so are renewals    *)
(*    (MaxRenews) except while a cancellation is pending: a handler that    *)
(*    ignores cancellation may renew for ever, and only the forced          *)
(*    cancellation (T23) ends it.                                           *)
(*                                                                          *)
(* Variant (correct, or one deliberately broken part):                      *)
(*   "correct"     as above;                                                *)
(*   "nolock"      put_checkpoint checks the fence in a subquery without    *)
(*                 locking the row, then inserts (pgtask's fault):          *)
(*                 must violate CheckpointsFenced;                          *)
(*   "nofence"     put_checkpoint inserts without any fence (Absurd's):     *)
(*                 must violate CheckpointsFenced;                          *)
(*   "noexpiry"    the fence ignores the lease's expiry: must violate       *)
(*                 ExpiredCallsFail;                                        *)
(*   "staleclock"  renew tests expiry against its statement's start time    *)
(*                 (statement_timestamp, read before the lock wait) and     *)
(*                 computes the new expiry from it, so a renewal that       *)
(*                 waited past the expiry revives the lease: must violate   *)
(*                 NoRevival;                                               *)
(*   "noforce"     no forced cancellation: must violate CancelEnforced.     *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Tasks,        \* task ids
    MaxAttempts,  \* max_attempts of every task
    MaxSuspends,  \* bound on successful releases and sleeps, all tasks together
    MaxRenews,    \* bound on successful renewals without a pending cancellation
    Seqs,         \* checkpoint sequence numbers a handler may write
    LeaseLen,     \* lease_ms, in clock units; also the forced-cancel grace
    MaxDelay,     \* longest retry delay, sleep and initial run_at, in units
    Jumps,        \* TRUE: the database clock may jump backwards
    Variant

ASSUME MaxAttempts \in Nat \ {0}
ASSUME MaxSuspends \in Nat /\ MaxRenews \in Nat
ASSUME Seqs \subseteq Nat \ {0}
ASSUME LeaseLen \in Nat /\ LeaseLen >= 2
ASSUME MaxDelay \in Nat \ {0}
ASSUME Jumps \in BOOLEAN
ASSUME Variant \in {"correct", "nolock", "nofence", "noexpiry", "staleclock", "noforce"}

VARIABLES
    state,       \* state[t]: the task's state
    epoch,       \* epoch[t]: claims so far, the fencing token
    failures,    \* failures[t]: failed attempts and lost leases
    runIn,       \* runIn[t]: time until run_at (meaningful while scheduled)
    lease,       \* lease[t]: time left on the lease row; -1 no row, 0 expired
    cancelReq,   \* cancelReq[t]: cancel_requested
    graceIn,     \* graceIn[t]: time until tick enforces the cancellation
    attempt,     \* attempt[t][e]: outcome of the attempt with epoch e
    lock,        \* lock[t]: <<epoch, connection>> holding the row lock, or Free
    ckpt,        \* ckpt[t][s]: epoch that wrote checkpoint s, 0 if none
    pc,          \* pc[<<t, e, conn>>]: what that connection of claim e is doing
    suspends,    \* successful releases and sleeps so far
    renews,      \* successful renewals so far (saturates at MaxRenews)
    badCkpt,     \* ghost: a checkpoint was stored by a handler that wasn't live
    staleWrite,  \* ghost: a transition was committed by a handler that wasn't live
    lateCommit,  \* ghost: a call that started after its lease expired committed
    expiredSeen, \* ghost: expiredSeen[t], the current attempt's lease has expired
    forced       \* ghost: forced[t], tick enforced a cancellation (T23)

vars == <<state, epoch, failures, runIn, lease, cancelReq, graceIn, attempt,
          lock, ckpt, pc, suspends, renews, badCkpt, staleWrite, lateCommit,
          expiredSeen, forced>>

MaxEpoch == MaxAttempts + MaxSuspends
Epochs == 1..MaxEpoch
Conns == {"main", "renewer"}
Calls == Tasks \X Epochs \X Conns
Terminal == {"succeeded", "failed", "cancelled"}
States == {"scheduled", "ready", "running"} \union Terminal
Outcomes == {"none", "running", "succeeded", "failed", "lost",
             "released", "suspended", "cancelled"}
MainOps == {"ckpt", "complete", "fail", "suspend", "ack"}
Phases == {"off", "idle", "wait", "locked", "checked"}
NoLease == -1
Free == <<0, "none">>

Off  == [phase |-> "off", op |-> "none", seq |-> 0, late |-> FALSE]
Idle == [phase |-> "idle", op |-> "none", seq |-> 0, late |-> FALSE]

TypeOK ==
    /\ state \in [Tasks -> States]
    /\ epoch \in [Tasks -> 0..MaxEpoch]
    /\ failures \in [Tasks -> 0..MaxAttempts]
    /\ runIn \in [Tasks -> 0..MaxDelay]
    /\ lease \in [Tasks -> NoLease..LeaseLen]
    /\ cancelReq \in [Tasks -> BOOLEAN]
    /\ graceIn \in [Tasks -> 0..LeaseLen]
    /\ attempt \in [Tasks -> [Epochs -> Outcomes]]
    /\ lock \in [Tasks -> (Epochs \X Conns) \union {Free}]
    /\ ckpt \in [Tasks -> [Seqs -> 0..MaxEpoch]]
    /\ pc \in [Calls -> [phase: Phases, op: MainOps \union {"renew", "none"},
                         seq: Seqs \union {0}, late: BOOLEAN]]
    /\ suspends \in 0..MaxSuspends
    /\ renews \in 0..MaxRenews
    /\ badCkpt \in BOOLEAN /\ staleWrite \in BOOLEAN /\ lateCommit \in BOOLEAN
    /\ expiredSeen \in [Tasks -> BOOLEAN]
    /\ forced \in [Tasks -> BOOLEAN]

Init ==                                                 \* T01 enqueue
    /\ state \in [Tasks -> {"scheduled", "ready"}]
    /\ runIn \in [Tasks -> 0..MaxDelay]
    /\ \A t \in Tasks : (state[t] = "ready") <=> (runIn[t] = 0)
    /\ epoch = [t \in Tasks |-> 0]
    /\ failures = [t \in Tasks |-> 0]
    /\ lease = [t \in Tasks |-> NoLease]
    /\ cancelReq = [t \in Tasks |-> FALSE]
    /\ graceIn = [t \in Tasks |-> 0]
    /\ attempt = [t \in Tasks |-> [e \in Epochs |-> "none"]]
    /\ lock = [t \in Tasks |-> Free]
    /\ ckpt = [t \in Tasks |-> [s \in Seqs |-> 0]]
    /\ pc = [c \in Calls |-> Off]
    /\ suspends = 0
    /\ renews = 0
    /\ badCkpt = FALSE /\ staleWrite = FALSE /\ lateCommit = FALSE
    /\ expiredSeen = [t \in Tasks |-> FALSE]
    /\ forced = [t \in Tasks |-> FALSE]

(***************************************************************************)
(* Helpers                                                                  *)
(***************************************************************************)

\* What the fence's state and epoch test establishes: e is the running claim.
Live(t, e) == state[t] = "running" /\ epoch[t] = e

\* The fence's expiry test, on fence_now sampled under the lock.
ExpiryOK(c) ==
    CASE Variant = "noexpiry" -> TRUE
      [] Variant = "staleclock" /\ pc[c].op = "renew" -> ~pc[c].late
      [] OTHER -> lease[c[1]] > 0

\* Leaving `running` (or a state without a lease) for s, due in d if s is
\* scheduled. The lease row and any pending cancellation go with the attempt.
Leave(t, s, d) ==
    /\ state' = [state EXCEPT ![t] = s]
    /\ runIn' = [runIn EXCEPT ![t] = IF s = "scheduled" THEN d ELSE 0]
    /\ lease' = [lease EXCEPT ![t] = NoLease]
    /\ cancelReq' = [cancelReq EXCEPT ![t] = FALSE]
    /\ graceIn' = [graceIn EXCEPT ![t] = 0]

\* Where a failed or lost attempt leaves the task (T06, T07, T17), as
\* <<state, delay>>: cancelled when cancellation is pending (OI-1), a retry
\* while the budget lasts (at once, or after a delay), otherwise failed.
AfterFailure(t, retryable) ==
    IF cancelReq[t] THEN {<<"cancelled", 0>>}
    ELSE IF retryable /\ failures[t] + 1 < MaxAttempts
         THEN {<<"ready", 0>>} \union {<<"scheduled", d>> : d \in 1..MaxDelay}
         ELSE {<<"failed", 0>>}

Dec(n) == IF n > 0 THEN n - 1 ELSE n

(***************************************************************************)
(* The database clock                                                       *)
(***************************************************************************)

Tick ==
    /\ \E t \in Tasks : (state[t] = "scheduled" /\ runIn[t] > 0)
                        \/ lease[t] > 0 \/ graceIn[t] > 0
    /\ runIn' = [t \in Tasks |-> IF state[t] = "scheduled" THEN Dec(runIn[t]) ELSE runIn[t]]
    /\ lease' = [t \in Tasks |-> Dec(lease[t])]
    /\ graceIn' = [t \in Tasks |-> Dec(graceIn[t])]
    /\ expiredSeen' = [t \in Tasks |-> expiredSeen[t] \/ lease[t] = 1]
    /\ UNCHANGED <<state, epoch, failures, cancelReq, attempt, lock, ckpt, pc,
                   suspends, renews, badCkpt, staleWrite, lateCommit, forced>>

\* A backward jump: any running timer moves back up.
BackJump ==
    /\ Jumps
    /\ \E t \in Tasks :
         \/ /\ lease[t] \in 0..(LeaseLen - 1)
            /\ \E v \in (lease[t] + 1)..LeaseLen : lease' = [lease EXCEPT ![t] = v]
            /\ UNCHANGED <<runIn, graceIn>>
         \/ /\ state[t] = "scheduled" /\ runIn[t] < MaxDelay
            /\ \E v \in (runIn[t] + 1)..MaxDelay : runIn' = [runIn EXCEPT ![t] = v]
            /\ UNCHANGED <<lease, graceIn>>
         \/ /\ cancelReq[t] /\ graceIn[t] < LeaseLen
            /\ \E v \in (graceIn[t] + 1)..LeaseLen : graceIn' = [graceIn EXCEPT ![t] = v]
            /\ UNCHANGED <<lease, runIn>>
    /\ UNCHANGED <<state, epoch, failures, cancelReq, attempt, lock, ckpt, pc,
                   suspends, renews, badCkpt, staleWrite, lateCommit,
                   expiredSeen, forced>>

(***************************************************************************)
(* tick, claim and producers. Each is one transaction that needs the row.   *)
(***************************************************************************)

Promote(t) ==               \* T02: run_at <= fence_now
    /\ state[t] = "scheduled" /\ runIn[t] = 0 /\ lock[t] = Free
    /\ state' = [state EXCEPT ![t] = "ready"]
    /\ UNCHANGED <<epoch, failures, runIn, lease, cancelReq, graceIn, attempt,
                   lock, ckpt, pc, suspends, renews, badCkpt, staleWrite,
                   lateCommit, expiredSeen, forced>>

Claim(t) ==                 \* T03: epoch + 1, a new attempt, lease fence_now + lease_ms
    /\ state[t] = "ready" /\ lock[t] = Free
    /\ LET e == epoch[t] + 1 IN
         /\ state' = [state EXCEPT ![t] = "running"]
         /\ epoch' = [epoch EXCEPT ![t] = e]
         /\ attempt' = [attempt EXCEPT ![t][e] = "running"]
         /\ lease' = [lease EXCEPT ![t] = LeaseLen]
         /\ expiredSeen' = [expiredSeen EXCEPT ![t] = FALSE]
         /\ pc' = [pc EXCEPT ![<<t, e, "main">>] = Idle, ![<<t, e, "renewer">>] = Idle]
    /\ UNCHANGED <<failures, runIn, cancelReq, graceIn, lock, ckpt, suspends,
                   renews, badCkpt, staleWrite, lateCommit, forced>>

Reap(t) ==                  \* T17: a lost lease counts as a failure
    /\ state[t] = "running" /\ lease[t] = 0 /\ lock[t] = Free
    /\ attempt' = [attempt EXCEPT ![t][epoch[t]] = "lost"]
    /\ failures' = [failures EXCEPT ![t] = @ + 1]
    /\ \E sd \in AfterFailure(t, TRUE) : Leave(t, sd[1], sd[2])
    /\ UNCHANGED <<epoch, lock, ckpt, pc, suspends, renews, badCkpt, staleWrite,
                   lateCommit, expiredSeen, forced>>

ForceCancel(t) ==           \* T23: one lease after the request, renewed or not
    /\ Variant # "noforce"
    /\ state[t] = "running" /\ cancelReq[t] /\ graceIn[t] = 0 /\ lock[t] = Free
    /\ attempt' = [attempt EXCEPT ![t][epoch[t]] = "cancelled"]
    /\ Leave(t, "cancelled", 0)
    /\ forced' = [forced EXCEPT ![t] = TRUE]
    /\ UNCHANGED <<epoch, failures, lock, ckpt, pc, suspends, renews, badCkpt,
                   staleWrite, lateCommit, expiredSeen>>

CancelNow(t) ==             \* T14
    /\ state[t] \in {"scheduled", "ready"} /\ lock[t] = Free
    /\ Leave(t, "cancelled", 0)
    /\ UNCHANGED <<epoch, failures, attempt, lock, ckpt, pc, suspends, renews,
                   badCkpt, staleWrite, lateCommit, expiredSeen, forced>>

RequestCancel(t) ==         \* T15: cancel_requested_at, once
    /\ state[t] = "running" /\ ~cancelReq[t] /\ lock[t] = Free
    /\ cancelReq' = [cancelReq EXCEPT ![t] = TRUE]
    /\ graceIn' = [graceIn EXCEPT ![t] = LeaseLen]
    /\ UNCHANGED <<state, epoch, failures, runIn, lease, attempt, lock, ckpt, pc,
                   suspends, renews, badCkpt, staleWrite, lateCommit,
                   expiredSeen, forced>>

(***************************************************************************)
(* Handlers: the lease holder, or a worker that still believes it is one.   *)
(***************************************************************************)

CanStart(c, op, s) ==
    LET t == c[1] IN
    /\ IF c[3] = "renewer" THEN op = "renew" /\ (renews < MaxRenews \/ cancelReq[t])
                           ELSE op \in MainOps
    /\ (op = "ckpt") = (s # 0)
    /\ op = "ckpt" => ckpt[t][s] = 0            \* replays skip stored seqs
    /\ op = "suspend" => suspends < MaxSuspends
    /\ op = "ack" => cancelReq[t]               \* renew reported cancel_requested

Start(c, op, s) ==
    /\ pc[c].phase = "idle"
    /\ CanStart(c, op, s)
    /\ pc' = [pc EXCEPT ![c] = [phase |-> "wait", op |-> op, seq |-> s,
                                late |-> Live(c[1], c[2]) /\ lease[c[1]] = 0]]
    /\ UNCHANGED <<state, epoch, failures, runIn, lease, cancelReq, graceIn,
                   attempt, lock, ckpt, suspends, renews, badCkpt, staleWrite,
                   lateCommit, expiredSeen, forced>>

\* The SDK stops renewing once the handler's own connection is done.
StopRenewing(c) ==
    /\ c[3] = "renewer" /\ pc[c].phase = "idle"
    /\ pc[<<c[1], c[2], "main">>].phase = "off"
    /\ pc' = [pc EXCEPT ![c] = Off]
    /\ UNCHANGED <<state, epoch, failures, runIn, lease, cancelReq, graceIn,
                   attempt, lock, ckpt, suspends, renews, badCkpt, staleWrite,
                   lateCommit, expiredSeen, forced>>

\* SELECT ... FOR NO KEY UPDATE. Every lease-owned function does this; in the
\* "nolock" and "nofence" variants put_checkpoint doesn't.
Lock(c) ==
    /\ pc[c].phase = "wait"
    /\ pc[c].op # "ckpt" \/ Variant \notin {"nolock", "nofence"}
    /\ lock[c[1]] = Free
    /\ lock' = [lock EXCEPT ![c[1]] = <<c[2], c[3]>>]
    /\ pc' = [pc EXCEPT ![c].phase = "locked"]
    /\ UNCHANGED <<state, epoch, failures, runIn, lease, cancelReq, graceIn,
                   attempt, ckpt, suspends, renews, badCkpt, staleWrite,
                   lateCommit, expiredSeen, forced>>

\* The writes of a call whose fence passed, all in the locking transaction.
Commit(c) ==
    LET t == c[1]
        e == c[2]
        op == pc[c].op
        s == pc[c].seq
    IN
    /\ lateCommit' = (lateCommit \/ pc[c].late)
    /\ staleWrite' = (staleWrite \/ (op # "ckpt" /\ ~Live(t, e)))
    /\ badCkpt' = (badCkpt \/ (op = "ckpt" /\ ckpt[t][s] = 0 /\ ~Live(t, e)))
    /\ UNCHANGED <<epoch, expiredSeen, forced>>
    /\ \/ /\ op = "ckpt"               \* stored, or exists: first write wins
          /\ ckpt' = [ckpt EXCEPT ![t][s] = IF @ = 0 THEN e ELSE @]
          /\ pc' = [pc EXCEPT ![c] = Idle]
          /\ UNCHANGED <<state, failures, runIn, lease, cancelReq, graceIn,
                         attempt, suspends, renews>>
       \/ /\ op = "renew"              \* T04: expiry fence_now + lease_ms
          /\ lease' = [lease EXCEPT ![t] = IF @ > 0 THEN LeaseLen ELSE LeaseLen - 1]
          /\ renews' = IF renews < MaxRenews THEN renews + 1 ELSE renews
          /\ pc' = [pc EXCEPT ![c] = Idle]
          /\ UNCHANGED <<state, failures, runIn, cancelReq, graceIn, attempt,
                         ckpt, suspends>>
       \/ /\ op = "complete"           \* T05, also when cancellation is pending
          /\ attempt' = [attempt EXCEPT ![t][e] = "succeeded"]
          /\ Leave(t, "succeeded", 0)
          /\ pc' = [pc EXCEPT ![c] = Off]
          /\ UNCHANGED <<failures, ckpt, suspends, renews>>
       \/ /\ op = "fail"               \* T06 (retryable), T07
          /\ attempt' = [attempt EXCEPT ![t][e] = "failed"]
          /\ failures' = [failures EXCEPT ![t] = @ + 1]
          /\ \E retryable \in BOOLEAN :
               \E sd \in AfterFailure(t, retryable) : Leave(t, sd[1], sd[2])
          /\ pc' = [pc EXCEPT ![c] = Off]
          /\ UNCHANGED <<ckpt, suspends, renews>>
       \/ /\ op = "suspend"            \* T08 release, T09 sleep: no failure counted
          /\ suspends' = suspends + 1
          /\ \E d \in 0..MaxDelay, out \in {"released", "suspended"} :
               /\ out = "released" => d = 0       \* a release keeps run_at
               /\ attempt' = [attempt EXCEPT ![t][e] = out]
               /\ Leave(t, IF cancelReq[t] THEN "cancelled"
                           ELSE IF d = 0 THEN "ready" ELSE "scheduled", d)
          /\ pc' = [pc EXCEPT ![c] = Off]
          /\ UNCHANGED <<failures, ckpt, renews>>
       \/ /\ op = "ack"                \* T16
          /\ attempt' = [attempt EXCEPT ![t][e] = "cancelled"]
          /\ Leave(t, "cancelled", 0)
          /\ pc' = [pc EXCEPT ![c] = Off]
          /\ UNCHANGED <<failures, ckpt, suspends, renews>>

\* Under the lock: sample fence_now, check the fence, then commit or return
\* lease_lost (lost, for a renewal), which ends that connection's work.
Finish(c) ==
    /\ pc[c].phase = "locked"
    /\ lock' = [lock EXCEPT ![c[1]] = Free]
    /\ IF Live(c[1], c[2]) /\ ExpiryOK(c)
       THEN Commit(c)
       ELSE /\ pc' = [pc EXCEPT ![c] = Off]
            /\ UNCHANGED <<state, epoch, failures, runIn, lease, cancelReq,
                           graceIn, attempt, ckpt, suspends, renews, badCkpt,
                           staleWrite, lateCommit, expiredSeen, forced>>

\* Variant "nolock": the fence is a subquery on the statement's snapshot and
\* the task row isn't locked. The checkpoint's foreign key takes FOR KEY SHARE
\* on the task row, which doesn't conflict with FOR NO KEY UPDATE, so nothing
\* makes the insert wait for a takeover that commits in between.
CheckUnlocked(c) ==
    /\ Variant = "nolock"
    /\ pc[c].phase = "wait" /\ pc[c].op = "ckpt"
    /\ pc' = [pc EXCEPT ![c] = IF Live(c[1], c[2]) /\ lease[c[1]] > 0
                                THEN [@ EXCEPT !.phase = "checked"] ELSE Off]
    /\ UNCHANGED <<state, epoch, failures, runIn, lease, cancelReq, graceIn,
                   attempt, lock, ckpt, suspends, renews, badCkpt, staleWrite,
                   lateCommit, expiredSeen, forced>>

\* The INSERT ... ON CONFLICT DO NOTHING commits: after CheckUnlocked in
\* "nolock", straight away in "nofence".
InsertUnlocked(c) ==
    LET t == c[1]
        e == c[2]
        s == pc[c].seq
    IN
    /\ \/ Variant = "nolock" /\ pc[c].phase = "checked"
       \/ Variant = "nofence" /\ pc[c].phase = "wait"
    /\ pc[c].op = "ckpt"
    /\ ckpt' = [ckpt EXCEPT ![t][s] = IF @ = 0 THEN e ELSE @]
    /\ badCkpt' = (badCkpt \/ (ckpt[t][s] = 0 /\ ~Live(t, e)))
    /\ lateCommit' = (lateCommit \/ pc[c].late)
    /\ pc' = [pc EXCEPT ![c] = Idle]
    /\ UNCHANGED <<state, epoch, failures, runIn, lease, cancelReq, graceIn,
                   attempt, lock, suspends, renews, staleWrite, expiredSeen,
                   forced>>

\* Every task is terminal and every connection has stopped: the only
\* behaviour left is stuttering, said explicitly so that TLC's deadlock check
\* reports any other state without a successor.
Done == /\ \A t \in Tasks : state[t] \in Terminal
        /\ \A c \in Calls : pc[c].phase = "off"
Finished == Done /\ UNCHANGED vars

Next ==
    \/ Tick \/ BackJump \/ Finished
    \/ \E t \in Tasks :
         \/ Promote(t) \/ Claim(t) \/ Reap(t) \/ ForceCancel(t)
         \/ CancelNow(t) \/ RequestCancel(t)
    \/ \E c \in Calls :
         \/ \E op \in MainOps \union {"renew"}, s \in Seqs \union {0} : Start(c, op, s)
         \/ StopRenewing(c) \/ Lock(c) \/ Finish(c) \/ CheckUnlocked(c)
         \/ InsertUnlocked(c)

\* Workers may crash at any point, so handler steps get no fairness, except
\* that a transaction holding the row lock ends (PostgreSQL rolls back a dead
\* session's). The clock, tick and claiming workers keep going. Enforcing a
\* cancellation needs strong fairness: a handler that keeps renewing holds
\* the row now and then, and the promise is the first pass that finds it
\* unlocked.
Fairness ==
    /\ WF_vars(Tick)
    /\ \A t \in Tasks :
         /\ WF_vars(Promote(t)) /\ WF_vars(Claim(t)) /\ WF_vars(Reap(t))
         /\ SF_vars(ForceCancel(t))
    /\ \A c \in Calls : WF_vars(Finish(c))

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Invariants (docs/spec/invariants.md)                                     *)
(***************************************************************************)

\* I1(1): exactly one running attempt while the task runs, and it is the
\* current epoch's; none otherwise.
AtMostOneLiveLease ==
    \A t \in Tasks, e \in Epochs : attempt[t][e] = "running" <=> Live(t, e)

\* I1(2): no handler but the live one ever commits a transition.
OnlyCurrentEpochWrites == ~staleWrite

\* I2: no checkpoint is stored by a handler whose claim isn't the live one.
CheckpointsFenced == ~badCkpt

\* I1(4): a call whose statement starts after its lease expired never
\* commits, even while tick hasn't reaped the attempt yet.
ExpiredCallsFail == ~lateCommit

\* I1(4): expired authority never revives. Once the current attempt's lease
\* has expired, it stays expired for as long as the attempt runs.
NoRevival == \A t \in Tasks : expiredSeen[t] /\ state[t] = "running" => lease[t] = 0

\* I4: only due tasks become ready, so only due tasks run.
NoRunBeforeDue == \A t \in Tasks : state[t] \in {"ready", "running"} => runIn[t] = 0

\* I5: failures counts failed and lost attempts and nothing else, so release
\* and sleep never use up a retry.
FailuresCountOnlyFailures ==
    \A t \in Tasks :
        failures[t] = Cardinality({e \in Epochs : attempt[t][e] \in {"failed", "lost"}})

\* S1-S6 of the state machine, as far as this model has them.
StatePredicates ==
    \A t \in Tasks :
        /\ cancelReq[t] => state[t] = "running"
        /\ graceIn[t] > 0 => cancelReq[t]
        /\ (lease[t] # NoLease) <=> (state[t] = "running")      \* S4
        /\ state[t] \notin Terminal => failures[t] < MaxAttempts
        /\ \A e \in Epochs : (attempt[t][e] = "none") <=> (e > epoch[t])
        /\ \A e \in Epochs, k \in Conns : e > epoch[t] => pc[<<t, e, k>>].phase = "off"
        /\ lock[t] # Free => pc[<<t, lock[t][1], lock[t][2]>>].phase = "locked"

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

\* I6: no task is lost; every task ends, even when every worker crashes,
\* under the fairness above and with handlers that suspend and renew only
\* finitely often unless cancelled.
EventuallyTerminal == <>[](\A t \in Tasks : state[t] \in Terminal)

\* OI-7: a requested cancellation ends the task, even if the handler keeps
\* renewing and never acknowledges.
CancelEnforced == \A t \in Tasks : cancelReq[t] ~> state[t] \in Terminal

(***************************************************************************)
(* Reachability witnesses. Each NeverX claims that X never happens;         *)
(* scripts/check-tla.sh checks the correct configuration against each one   *)
(* alone and requires TLC to find X, so the configuration can't pass by     *)
(* never reaching the situations its properties are about.                 *)
(***************************************************************************)

NeverRenewed == renews = 0
NeverLostThenSucceeded ==
    ~\E t \in Tasks : state[t] = "succeeded" /\ \E e \in Epochs : attempt[t][e] = "lost"
NeverSuspendedThenSucceeded ==
    ~\E t \in Tasks : state[t] = "succeeded" /\ \E e \in Epochs : attempt[t][e] = "suspended"
NeverForcedCancel == ~\E t \in Tasks : forced[t]
\* A stale handler's call is in flight while a newer claim runs.
NeverStaleCallRaces ==
    ~\E c \in Calls : c[2] < epoch[c[1]] /\ state[c[1]] = "running"
                      /\ pc[c].phase \in {"wait", "locked"}
\* A call that started after its lease expired holds the row while its
\* attempt is still running, unreaped: only the expiry test can stop it.
NeverLateCallLocked ==
    ~\E c \in Calls : pc[c].phase = "locked" /\ pc[c].late /\ Live(c[1], c[2])
\* A retry replays past a checkpoint and writes the next one.
NeverRetryCheckpoint == ~\E t \in Tasks, s \in Seqs : ckpt[t][s] > 1

=============================================================================
