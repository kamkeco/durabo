---------------------------- MODULE WaitMailbox -----------------------------
(***************************************************************************)
(* Durable waits on a task's mailbox (E06, provisional), with deadlines and *)
(* cancellation.                                                            *)
(*                                                                          *)
(* Sources: docs/spec/state-machine.md T10, T11 and T14; invariant I3 in    *)
(* docs/spec/invariants.md.                                                 *)
(*                                                                          *)
(*   waiter (receive at seq s, lease-owned)                                 *)
(*     1. lock the task row (FOR NO KEY UPDATE)                             *)
(*     2. in a new statement, look for an unconsumed message                *)
(*     3. found: consume it and checkpoint it, keep running; otherwise      *)
(*        insert an open wait, set the task waiting; COMMIT                 *)
(*                                                                          *)
(*   sender (send to the task's mailbox)                                    *)
(*     1. insert the message                                                *)
(*     2. lock the task row                                                 *)
(*     3. in a new statement, look for an open wait                         *)
(*     4. found: resolve it with the message (checkpoint, consume, wake the *)
(*        task); COMMIT                                                     *)
(*                                                                          *)
(*   tick (a wait's deadline) and cancel resolve an open wait with          *)
(*   `timeout` or `cancelled`, under the same row lock.                     *)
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
    Variant     \* "correct", "waiternolock" or "sendernolock"

ASSUME NumWaits \in Nat \ {0}
ASSUME Variant \in {"correct", "waiternolock", "sendernolock"}

Seqs == 1..NumWaits
NoMsg == "none"
Outcomes == {"value", "timeout", "cancelled"}

VARIABLES
    tstate,     \* the waiting task's state
    cur,        \* seq of the durable operation the task is at
    lock,       \* holder of the task row lock: "none", "waiter" or a message id
    wait,       \* wait[s]: "none", "open", or its outcome
    resolved,   \* ghost: resolved[s] counts the transactions that resolved wait s
    ckpt,       \* ckpt[s]: the checkpoint of seq s
    msg,        \* msg[m]: "unsent", "pending" (inserted, uncommitted), "committed"
    consumed,   \* consumed[m]: seq of the wait that consumed m, 0 if none
    wpc,        \* the waiter's transaction
    spc         \* spc[m]: the transaction sending m

vars == <<tstate, cur, lock, wait, resolved, ckpt, msg, consumed, wpc, spc>>

NoCkpt == [outcome |-> "none", msg |-> NoMsg]

TypeOK ==
    /\ tstate \in {"running", "waiting", "ready", "succeeded", "cancelled"}
    /\ cur \in 1..(NumWaits + 1)
    /\ lock \in {"none", "waiter"} \union Msgs
    /\ wait \in [Seqs -> {"none", "open"} \union Outcomes]
    /\ resolved \in [Seqs -> 0..3]
    /\ ckpt \in [Seqs -> [outcome: {"none"} \union Outcomes, msg: Msgs \union {NoMsg}]]
    /\ msg \in [Msgs -> {"unsent", "pending", "committed"}]
    /\ consumed \in [Msgs -> 0..NumWaits]
    /\ wpc \in [phase: {"idle", "locked", "checked"}, found: Msgs \union {NoMsg}]
    /\ spc \in [Msgs -> [phase: {"idle", "inserted", "locked", "read", "done"},
                         found: 0..NumWaits]]

Init ==
    /\ tstate = "running"
    /\ cur = 1
    /\ lock = "none"
    /\ wait = [s \in Seqs |-> "none"]
    /\ resolved = [s \in Seqs |-> 0]
    /\ ckpt = [s \in Seqs |-> NoCkpt]
    /\ msg = [m \in Msgs |-> "unsent"]
    /\ consumed = [m \in Msgs |-> 0]
    /\ wpc = [phase |-> "idle", found |-> NoMsg]
    /\ spc = [m \in Msgs |-> [phase |-> "idle", found |-> 0]]

\* What a statement starting now sees in the mailbox.
Available == {m \in Msgs : msg[m] = "committed" /\ consumed[m] = 0}

\* Resolving wait s writes its outcome as the checkpoint of s in the same
\* transaction. First write wins, as in put_checkpoint.
Resolve(s, outcome, m) ==
    /\ wait' = [wait EXCEPT ![s] = outcome]
    /\ resolved' = [resolved EXCEPT ![s] = @ + 1]
    /\ ckpt' = [ckpt EXCEPT ![s] = IF @.outcome = "none"
                                   THEN [outcome |-> outcome, msg |-> m] ELSE @]

(***************************************************************************)
(* The waiter                                                               *)
(***************************************************************************)

WLock ==
    /\ Variant # "waiternolock"
    /\ tstate = "running" /\ cur \in Seqs /\ wpc.phase = "idle"
    /\ lock = "none"
    /\ lock' = "waiter"
    /\ wpc' = [wpc EXCEPT !.phase = "locked"]
    /\ UNCHANGED <<tstate, cur, wait, resolved, ckpt, msg, consumed, spc>>

WCheck ==
    /\ \/ Variant # "waiternolock" /\ wpc.phase = "locked"
       \/ Variant = "waiternolock" /\ wpc.phase = "idle"
          /\ tstate = "running" /\ cur \in Seqs
    /\ IF Available = {}
       THEN wpc' = [phase |-> "checked", found |-> NoMsg]
       ELSE \E m \in Available : wpc' = [phase |-> "checked", found |-> m]
    /\ UNCHANGED <<tstate, cur, lock, wait, resolved, ckpt, msg, consumed, spc>>

WCommit ==
    /\ wpc.phase = "checked"
    /\ lock' = IF lock = "waiter" THEN "none" ELSE lock
    /\ wpc' = [phase |-> "idle", found |-> NoMsg]
    /\ IF wpc.found # NoMsg
       THEN /\ Resolve(cur, "value", wpc.found)       \* received at once
            /\ consumed' = [consumed EXCEPT ![wpc.found] = cur]
            /\ cur' = cur + 1
            /\ UNCHANGED <<tstate, msg, spc>>
       ELSE /\ wait' = [wait EXCEPT ![cur] = "open"]   \* T10: suspend
            /\ tstate' = "waiting"
            /\ UNCHANGED <<cur, resolved, ckpt, msg, consumed, spc>>

(***************************************************************************)
(* Senders                                                                  *)
(***************************************************************************)

SInsert(m) ==
    /\ spc[m].phase = "idle"
    /\ msg' = [msg EXCEPT ![m] = "pending"]
    /\ spc' = [spc EXCEPT ![m].phase = "inserted"]
    /\ UNCHANGED <<tstate, cur, lock, wait, resolved, ckpt, consumed, wpc>>

SLock(m) ==
    /\ spc[m].phase = "inserted"
    /\ IF Variant = "sendernolock"
       THEN UNCHANGED lock
       ELSE lock = "none" /\ lock' = m
    /\ spc' = [spc EXCEPT ![m].phase = "locked"]
    /\ UNCHANGED <<tstate, cur, wait, resolved, ckpt, msg, consumed, wpc>>

SRead(m) ==
    /\ spc[m].phase = "locked"
    /\ LET open == {s \in Seqs : wait[s] = "open"} IN
         spc' = [spc EXCEPT ![m] = [phase |-> "read",
                                    found |-> IF open = {} THEN 0
                                              ELSE CHOOSE s \in open : TRUE]]
    /\ UNCHANGED <<tstate, cur, lock, wait, resolved, ckpt, msg, consumed, wpc>>

\* T11. The UPDATE re-checks that the wait is still open, so a sender never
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
       ELSE UNCHANGED <<wait, resolved, ckpt, consumed, tstate>>
    /\ UNCHANGED <<cur, wpc>>

(***************************************************************************)
(* tick, cancel and the next claim                                          *)
(***************************************************************************)

Timeout(s) ==               \* T11 with outcome timeout; SKIP LOCKED
    /\ wait[s] = "open" /\ lock = "none"
    /\ Resolve(s, "timeout", NoMsg)
    /\ tstate' = "ready"
    /\ UNCHANGED <<cur, lock, msg, consumed, wpc, spc>>

Cancel ==                   \* T14 on a waiting task
    /\ tstate = "waiting" /\ lock = "none"
    /\ Resolve(cur, "cancelled", NoMsg)
    /\ tstate' = "cancelled"
    /\ UNCHANGED <<cur, lock, msg, consumed, wpc, spc>>

\* A worker claims the woken task; its replay reads the checkpoint of cur
\* and moves past it.
ClaimAndReplay ==
    /\ tstate = "ready" /\ lock = "none"
    /\ tstate' = "running"
    /\ cur' = cur + 1
    /\ UNCHANGED <<lock, wait, resolved, ckpt, msg, consumed, wpc, spc>>

Complete ==
    /\ tstate = "running" /\ cur \notin Seqs /\ wpc.phase = "idle"
    /\ lock = "none"
    /\ tstate' = "succeeded"
    /\ UNCHANGED <<cur, lock, wait, resolved, ckpt, msg, consumed, wpc, spc>>

Next ==
    \/ WLock \/ WCheck \/ WCommit
    \/ \E m \in Msgs : SInsert(m) \/ SLock(m) \/ SRead(m) \/ SCommit(m)
    \/ \E s \in Seqs : Timeout(s)
    \/ Cancel \/ ClaimAndReplay \/ Complete

\* Transactions that hold the row lock finish, and tick keeps running, so
\* every wait with a deadline is resolved.
Fairness ==
    /\ WF_vars(WCheck) /\ WF_vars(WCommit)
    /\ \A m \in Msgs : WF_vars(SRead(m)) /\ WF_vars(SCommit(m))
    /\ \A s \in Seqs : WF_vars(Timeout(s))

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Invariants (I3 in docs/spec/invariants.md)                               *)
(***************************************************************************)

\* Every wait is resolved by exactly one transaction.
WaitResolvedOnce == \A s \in Seqs : resolved[s] <= 1

\* The outcome is the checkpoint, so every replay of seq s sees it.
ReplaySeesOutcome ==
    \A s \in Seqs : wait[s] \in Outcomes => ckpt[s].outcome = wait[s]

\* A message is consumed by at most one wait, and that wait's checkpoint
\* holds it.
MessageConsumedOnce ==
    /\ \A m \in Msgs :
         consumed[m] # 0 => ckpt[consumed[m]] = [outcome |-> "value", msg |-> m]
    /\ \A s \in Seqs : ckpt[s].outcome = "value" => consumed[ckpt[s].msg] = s

\* No transaction in flight.
Quiescent == wpc.phase = "idle" /\ \A m \in Msgs : spc[m].phase \in {"idle", "done"}

\* The lost wake-up: the task is parked while a message it could take sits
\* committed in its mailbox and no transaction is left to deliver it.
NoLostWakeup ==
    Quiescent => ~(tstate = "waiting" /\ Available # {})

\* A waiting task has exactly one open wait, its current one.
WaitingHasOpenWait ==
    /\ tstate = "waiting" => cur \in Seqs /\ wait[cur] = "open"
    /\ \A s \in Seqs : wait[s] = "open" => tstate = "waiting" /\ s = cur

\* Every wait with a deadline is eventually resolved.
EventuallyResolved == \A s \in Seqs : [](wait[s] = "open" => <>(wait[s] # "open"))

\* A resolved wait stays resolved with the same outcome.
OutcomeIsStable == [][\A s \in Seqs : wait[s] \in Outcomes => wait'[s] = wait[s]]_vars

=============================================================================
