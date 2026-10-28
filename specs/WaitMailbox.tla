---------------------------- MODULE WaitMailbox -----------------------------
(***************************************************************************)
(* Durable waits on a task's mailbox (E06, provisional): registration,     *)
(* resolution by a message, a deadline or cancellation, the drop of a wait  *)
(* by a maintenance quarantine, and replay.                                 *)
(*                                                                          *)
(* Sources: docs/spec/state-machine.md T10, T11a-T11d, T13, T19; invariants *)
(* I2 and I3 in docs/spec/invariants.md; contract section 9 on ws/waits.    *)
(*                                                                          *)
(*   waiter (receive at seq s, lease-owned, epoch e)                        *)
(*     1. lock the task row (FOR NO KEY UPDATE)                             *)
(*     2. in a new statement, look for an unconsumed message                *)
(*     3. found: consume it and write it as a holder checkpoint, keep       *)
(*        running; otherwise register the wait (s, e, with or without a     *)
(*        deadline), end the attempt `waiting`; COMMIT                      *)
(*                                                                          *)
(*   sender (send to the task's mailbox)                                    *)
(*     1. insert the message                                                *)
(*     2. lock the task row                                                 *)
(*     3. in a new statement, look for an open wait                         *)
(*     4. found: resolve it with the message (T11a); COMMIT                 *)
(*                                                                          *)
(*   tick resolves a wait whose deadline passed (T11b), cancel resolves an  *)
(*   open wait with `cancelled` and cancels the task (T11c), and a          *)
(*   maintenance quarantine drops the wait without an outcome (T11d): the   *)
(*   resumed task's replay registers it again at the same seq, and the      *)
(*   messages stay in the mailbox. All of them hold the same row lock.      *)
(*                                                                          *)
(* Every resolution writes the outcome as a resolver checkpoint, carrying   *)
(* the registering attempt's epoch (invariant I2), in the transaction that  *)
(* closes the wait.                                                         *)
(*                                                                          *)
(* Under READ COMMITTED a transaction sees only what others have committed, *)
(* and a statement sees what was committed when it started. Each read is    *)
(* therefore its own step, and writes become visible at COMMIT. The row     *)
(* lock is what forces the waiter and the sender to serialise: whichever    *)
(* commits second sees the other's write.                                   *)
(*                                                                          *)
(* Variant:                                                                 *)
(*   "correct"       as above;                                              *)
(*   "waiternolock"  the waiter registers its wait without the row lock;    *)
(*   "sendernolock"  the sender never locks the task row, like pgtask's     *)
(*                   wait_for_result waker (pgtask report section 3).       *)
(* Both broken variants must violate NoLostWakeup.                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Msgs,       \* message ids (strings), one sender each
    NumWaits,   \* the task receives NumWaits times, at seqs 1..NumWaits
    MaxQuar,    \* maintenance quarantines (and resumes) allowed
    Variant     \* "correct", "waiternolock" or "sendernolock"

ASSUME NumWaits \in Nat \ {0} /\ MaxQuar \in Nat
ASSUME Variant \in {"correct", "waiternolock", "sendernolock"}

Seqs == 1..NumWaits
NoMsg == "none"
Outcomes == {"value", "timeout", "cancelled"}
MaxEpoch == 1 + NumWaits + MaxQuar
TStates == {"running", "waiting", "ready", "quarantined", "succeeded", "cancelled"}

VARIABLES
    tstate,     \* the task's state
    epoch,      \* claims so far; the task starts running at epoch 1
    cur,        \* seq of the durable operation the task is at
    lock,       \* holder of the task row lock: "none", "waiter" or a message id
    wait,       \* wait[s]: "none", "open", or the outcome of its registration
    wepoch,     \* wepoch[s]: epoch of the latest registration of s, 0 if none
    hasDl,      \* hasDl[s]: that registration has a deadline
    resolved,   \* ghost: resolved[s] counts the transactions that resolved s
    ckpt,       \* ckpt[s]: the checkpoint of seq s, with its provenance
    msg,        \* msg[m]: "unsent", "pending" (inserted, uncommitted), "committed"
    consumed,   \* consumed[m]: seq of the wait that consumed m, 0 if none
    quars,      \* quarantines so far
    badProv,    \* ghost: a checkpoint was written without its writer's authority
    wpc,        \* the waiter's transaction
    spc         \* spc[m]: the transaction sending m

vars == <<tstate, epoch, cur, lock, wait, wepoch, hasDl, resolved, ckpt, msg,
          consumed, quars, badProv, wpc, spc>>

NoCkpt == [outcome |-> "none", msg |-> NoMsg, by |-> "none", epoch |-> 0]

TypeOK ==
    /\ tstate \in TStates
    /\ epoch \in 1..MaxEpoch
    /\ cur \in 1..(NumWaits + 1)
    /\ lock \in {"none", "waiter"} \union Msgs
    /\ wait \in [Seqs -> {"none", "open"} \union Outcomes]
    /\ wepoch \in [Seqs -> 0..MaxEpoch]
    /\ hasDl \in [Seqs -> BOOLEAN]
    /\ resolved \in [Seqs -> 0..3]
    /\ ckpt \in [Seqs -> [outcome: {"none"} \union Outcomes, msg: Msgs \union {NoMsg},
                          by: {"none", "holder", "resolver"}, epoch: 0..MaxEpoch]]
    /\ msg \in [Msgs -> {"unsent", "pending", "committed"}]
    /\ consumed \in [Msgs -> 0..NumWaits]
    /\ quars \in 0..MaxQuar
    /\ badProv \in BOOLEAN
    /\ wpc \in [phase: {"idle", "locked", "checked"}, found: Msgs \union {NoMsg}]
    /\ spc \in [Msgs -> [phase: {"idle", "inserted", "locked", "read", "done"},
                         found: 0..NumWaits]]

Init ==
    /\ tstate = "running"
    /\ epoch = 1
    /\ cur = 1
    /\ lock = "none"
    /\ wait = [s \in Seqs |-> "none"]
    /\ wepoch = [s \in Seqs |-> 0]
    /\ hasDl = [s \in Seqs |-> FALSE]
    /\ resolved = [s \in Seqs |-> 0]
    /\ ckpt = [s \in Seqs |-> NoCkpt]
    /\ msg = [m \in Msgs |-> "unsent"]
    /\ consumed = [m \in Msgs |-> 0]
    /\ quars = 0
    /\ badProv = FALSE
    /\ wpc = [phase |-> "idle", found |-> NoMsg]
    /\ spc = [m \in Msgs |-> [phase |-> "idle", found |-> 0]]

\* What a statement starting now sees in the mailbox.
Available == {m \in Msgs : msg[m] = "committed" /\ consumed[m] = 0}

\* A resolver closes the open registration of s with an outcome and writes
\* it as the resolver checkpoint of s, with the registering attempt's epoch,
\* in the same transaction. First write wins, as in put_checkpoint. A
\* resolver acts only on an open registration of a task that is waiting.
Resolve(s, outcome, m) ==
    /\ wait' = [wait EXCEPT ![s] = outcome]
    /\ resolved' = [resolved EXCEPT ![s] = @ + 1]
    /\ ckpt' = [ckpt EXCEPT ![s] = IF @.outcome = "none"
                                   THEN [outcome |-> outcome, msg |-> m,
                                         by |-> "resolver", epoch |-> wepoch[s]]
                                   ELSE @]
    /\ badProv' = (badProv \/ wait[s] # "open" \/ tstate # "waiting" \/ wepoch[s] = 0)

(***************************************************************************)
(* The waiter: the lease holder at `epoch`                                  *)
(***************************************************************************)

WLock ==
    /\ Variant # "waiternolock"
    /\ tstate = "running" /\ cur \in Seqs /\ wpc.phase = "idle"
    /\ lock = "none"
    /\ lock' = "waiter"
    /\ wpc' = [wpc EXCEPT !.phase = "locked"]
    /\ UNCHANGED <<tstate, epoch, cur, wait, wepoch, hasDl, resolved, ckpt, msg,
                   consumed, quars, badProv, spc>>

WCheck ==
    /\ \/ Variant # "waiternolock" /\ wpc.phase = "locked"
       \/ Variant = "waiternolock" /\ wpc.phase = "idle"
          /\ tstate = "running" /\ cur \in Seqs
    /\ IF Available = {}
       THEN wpc' = [phase |-> "checked", found |-> NoMsg]
       ELSE \E m \in Available : wpc' = [phase |-> "checked", found |-> m]
    /\ UNCHANGED <<tstate, epoch, cur, lock, wait, wepoch, hasDl, resolved, ckpt,
                   msg, consumed, quars, badProv, spc>>

WCommit ==
    /\ wpc.phase = "checked"
    /\ lock' = IF lock = "waiter" THEN "none" ELSE lock
    /\ wpc' = [phase |-> "idle", found |-> NoMsg]
    /\ badProv' = (badProv \/ tstate # "running")
    /\ IF wpc.found # NoMsg
       THEN /\ ckpt' = [ckpt EXCEPT ![cur] =              \* received at once
                          IF @.outcome = "none"
                          THEN [outcome |-> "value", msg |-> wpc.found,
                                by |-> "holder", epoch |-> epoch]
                          ELSE @]
            /\ wait' = [wait EXCEPT ![cur] = "value"]
            /\ resolved' = [resolved EXCEPT ![cur] = @ + 1]
            /\ consumed' = [consumed EXCEPT ![wpc.found] = cur]
            /\ cur' = cur + 1
            /\ UNCHANGED <<tstate, wepoch, hasDl>>
       ELSE /\ wait' = [wait EXCEPT ![cur] = "open"]   \* T10: register, suspend
            /\ wepoch' = [wepoch EXCEPT ![cur] = epoch]
            /\ \E d \in BOOLEAN : hasDl' = [hasDl EXCEPT ![cur] = d]
            /\ tstate' = "waiting"
            /\ UNCHANGED <<cur, resolved, ckpt, consumed>>
    /\ UNCHANGED <<epoch, msg, quars, spc>>

(***************************************************************************)
(* Senders                                                                  *)
(***************************************************************************)

SInsert(m) ==
    /\ spc[m].phase = "idle"
    /\ msg' = [msg EXCEPT ![m] = "pending"]
    /\ spc' = [spc EXCEPT ![m].phase = "inserted"]
    /\ UNCHANGED <<tstate, epoch, cur, lock, wait, wepoch, hasDl, resolved, ckpt,
                   consumed, quars, badProv, wpc>>

SLock(m) ==
    /\ spc[m].phase = "inserted"
    /\ IF Variant = "sendernolock"
       THEN UNCHANGED lock
       ELSE lock = "none" /\ lock' = m
    /\ spc' = [spc EXCEPT ![m].phase = "locked"]
    /\ UNCHANGED <<tstate, epoch, cur, wait, wepoch, hasDl, resolved, ckpt, msg,
                   consumed, quars, badProv, wpc>>

SRead(m) ==
    /\ spc[m].phase = "locked"
    /\ LET open == {s \in Seqs : wait[s] = "open"} IN
         spc' = [spc EXCEPT ![m] = [phase |-> "read",
                                    found |-> IF open = {} THEN 0
                                              ELSE CHOOSE s \in open : TRUE]]
    /\ UNCHANGED <<tstate, epoch, cur, lock, wait, wepoch, hasDl, resolved, ckpt,
                   msg, consumed, quars, badProv, wpc>>

\* T11a. The UPDATE re-checks that the wait is still open, so a sender never
\* resolves a wait twice even without the lock; what the lock prevents is
\* the wait being registered after the sender looked.
SCommit(m) ==
    LET s == spc[m].found IN
    /\ spc[m].phase = "read"
    /\ msg' = [msg EXCEPT ![m] = "committed"]
    /\ lock' = IF lock = m THEN "none" ELSE lock
    /\ spc' = [spc EXCEPT ![m] = [phase |-> "done", found |-> 0]]
    /\ IF s # 0 /\ wait[s] = "open"
       THEN /\ Resolve(s, "value", m)
            /\ consumed' = [consumed EXCEPT ![m] = s]
            /\ tstate' = "ready"
       ELSE UNCHANGED <<wait, resolved, ckpt, consumed, tstate, badProv>>
    /\ UNCHANGED <<epoch, cur, wepoch, hasDl, quars, wpc>>

(***************************************************************************)
(* tick, cancel, quarantine, resume and the next claim                      *)
(***************************************************************************)

Timeout(s) ==               \* T11b; SKIP LOCKED
    /\ wait[s] = "open" /\ hasDl[s] /\ lock = "none"
    /\ Resolve(s, "timeout", NoMsg)
    /\ tstate' = "ready"
    /\ UNCHANGED <<epoch, cur, lock, wepoch, hasDl, msg, consumed, quars, wpc, spc>>

CancelWaiting ==            \* T11c
    /\ tstate = "waiting" /\ lock = "none"
    /\ Resolve(cur, "cancelled", NoMsg)
    /\ tstate' = "cancelled"
    /\ UNCHANGED <<epoch, cur, lock, wepoch, hasDl, msg, consumed, quars, wpc, spc>>

CancelOther ==              \* T14: nothing to resolve
    /\ tstate \in {"ready", "quarantined"} /\ lock = "none"
    /\ tstate' = "cancelled"
    /\ UNCHANGED <<epoch, cur, lock, wait, wepoch, hasDl, resolved, ckpt, msg,
                   consumed, quars, badProv, wpc, spc>>

Quarantine ==               \* T11d then T13: the wait is dropped, no checkpoint
    /\ tstate = "waiting" /\ lock = "none" /\ quars < MaxQuar
    /\ wait' = [wait EXCEPT ![cur] = "none"]
    /\ hasDl' = [hasDl EXCEPT ![cur] = FALSE]
    /\ tstate' = "quarantined"
    /\ quars' = quars + 1
    /\ UNCHANGED <<epoch, cur, lock, wepoch, resolved, ckpt, msg, consumed,
                   badProv, wpc, spc>>

Resume ==                   \* T19, an administrator's choice
    /\ tstate = "quarantined" /\ lock = "none"
    /\ tstate' = "ready"
    /\ UNCHANGED <<epoch, cur, lock, wait, wepoch, hasDl, resolved, ckpt, msg,
                   consumed, quars, badProv, wpc, spc>>

\* A worker claims the task; its replay reads the checkpoint of cur and moves
\* past it if it holds an outcome. A dropped wait has none, so the task
\* registers it again at the same seq.
ClaimAndReplay ==
    /\ tstate = "ready" /\ lock = "none"
    /\ tstate' = "running"
    /\ epoch' = epoch + 1
    /\ cur' = IF cur \in Seqs /\ ckpt[cur].outcome # "none" THEN cur + 1 ELSE cur
    /\ UNCHANGED <<lock, wait, wepoch, hasDl, resolved, ckpt, msg, consumed, quars,
                   badProv, wpc, spc>>

Complete ==
    /\ tstate = "running" /\ cur \notin Seqs /\ wpc.phase = "idle"
    /\ lock = "none"
    /\ tstate' = "succeeded"
    /\ UNCHANGED <<epoch, cur, lock, wait, wepoch, hasDl, resolved, ckpt, msg,
                   consumed, quars, badProv, wpc, spc>>

\* The task is final, or parked (quarantined, or on a wait without a
\* deadline), and no transaction is in flight: stuttering is allowed, said
\* explicitly so that TLC's deadlock check reports any other dead end.
Settled == /\ wpc.phase = "idle"
           /\ \A m \in Msgs : spc[m].phase \in {"idle", "done"}
           /\ \/ tstate \in {"succeeded", "cancelled", "quarantined"}
              \/ tstate = "waiting" /\ cur \in Seqs /\ ~hasDl[cur]
Finished == Settled /\ UNCHANGED vars

Next ==
    \/ WLock \/ WCheck \/ WCommit
    \/ \E m \in Msgs : SInsert(m) \/ SLock(m) \/ SRead(m) \/ SCommit(m)
    \/ \E s \in Seqs : Timeout(s)
    \/ CancelWaiting \/ CancelOther \/ Quarantine \/ Resume
    \/ ClaimAndReplay \/ Complete \/ Finished

\* Transactions that hold the row lock, or have started, finish; tick keeps
\* running, and a woken task is claimed. Sending, cancelling, quarantining
\* and resuming are choices, so they get no fairness.
Fairness ==
    /\ WF_vars(WCheck) /\ WF_vars(WCommit) /\ WF_vars(ClaimAndReplay)
    /\ \A m \in Msgs : WF_vars(SLock(m)) /\ WF_vars(SRead(m)) /\ WF_vars(SCommit(m))
    /\ \A s \in Seqs : WF_vars(Timeout(s))

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Safety (I2, I3 in docs/spec/invariants.md)                               *)
(***************************************************************************)

\* I3(1): every wait is resolved at most once, by one transaction, whatever
\* happens to it; a dropped registration is not resolved at all.
WaitResolvedOnce == \A s \in Seqs : resolved[s] <= 1

\* I3(2): the outcome is the checkpoint, so every replay of seq s sees it.
ReplaySeesOutcome ==
    \A s \in Seqs : wait[s] \in Outcomes => ckpt[s].outcome = wait[s]

\* I3(4): a message is consumed by at most one wait, and that wait's
\* checkpoint holds it.
MessageConsumedOnce ==
    /\ \A m \in Msgs :
         consumed[m] # 0 => ckpt[consumed[m]].outcome = "value"
                            /\ ckpt[consumed[m]].msg = m
    /\ \A s \in Seqs : ckpt[s].outcome = "value" => consumed[ckpt[s].msg] = s

\* No transaction in flight.
Quiescent == wpc.phase = "idle" /\ \A m \in Msgs : spc[m].phase \in {"idle", "done"}

\* I3(3), the lost wake-up: the task is parked on a wait while a message it
\* could take sits committed in its mailbox and no transaction is left to
\* deliver it.
NoLostWakeup ==
    Quiescent => ~(tstate = "waiting" /\ Available # {})

\* A waiting task has exactly one open wait, its current one; no other state
\* has one (a quarantine drops it).
WaitingHasOpenWait ==
    /\ tstate = "waiting" => cur \in Seqs /\ wait[cur] = "open"
    /\ \A s \in Seqs : wait[s] = "open" => tstate = "waiting" /\ s = cur

\* I2: a holder checkpoint was written by the running attempt; a resolver
\* checkpoint resolves an open registration, of a waiting task, and carries
\* that registration's epoch, which an attempt that has since ended made.
CheckpointProvenance ==
    /\ ~badProv
    /\ \A s \in Seqs :
         /\ ckpt[s].by = "resolver" => /\ ckpt[s].epoch = wepoch[s]
                                       /\ ckpt[s].epoch > 0
                                       /\ tstate = "running" => epoch > ckpt[s].epoch
         /\ ckpt[s].by = "holder" => ckpt[s].epoch <= epoch
         /\ (ckpt[s].outcome = "none") <=> (ckpt[s].by = "none")

(***************************************************************************)
(* Liveness: conditional. A wait with no deadline that no message and no   *)
(* cancellation resolves stays open for ever, and that is allowed.          *)
(***************************************************************************)

\* A wait with a deadline is resolved (tick keeps running).
DeadlineWaitResolves ==
    \A s \in Seqs : (wait[s] = "open" /\ hasDl[s]) ~> wait[s] # "open"

\* A message sent while a wait is open wakes it, or another wake-up did.
SentMessageWakes ==
    \A s \in Seqs :
        (wait[s] = "open" /\ \E m \in Msgs : spc[m].phase \in {"inserted", "locked", "read"})
            ~> wait[s] # "open"

\* A resolved wait stays resolved with the same outcome.
OutcomeIsStable == [][\A s \in Seqs : wait[s] \in Outcomes => wait'[s] = wait[s]]_vars

(***************************************************************************)
(* Reachability witnesses: scripts/check-tla.sh requires TLC to violate     *)
(* each one alone on the correct configuration.                             *)
(***************************************************************************)

NeverWokenByMessage == ~\E s \in Seqs : ckpt[s].by = "resolver" /\ ckpt[s].outcome = "value"
NeverReceivedAtOnce == ~\E s \in Seqs : ckpt[s].by = "holder"
NeverTimedOut == ~\E s \in Seqs : wait[s] = "timeout"
NeverCancelledWaiting == ~\E s \in Seqs : wait[s] = "cancelled"
NeverOpenWithoutDeadline == ~\E s \in Seqs : wait[s] = "open" /\ ~hasDl[s]
NeverSucceededAfterDrop == ~(quars > 0 /\ tstate = "succeeded")

=============================================================================
