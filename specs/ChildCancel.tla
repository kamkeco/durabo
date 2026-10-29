---------------------------- MODULE ChildCancel -----------------------------
(***************************************************************************)
(* Child results and cancellation cascades (E06, provisional).              *)
(*                                                                          *)
(* Sources: docs/spec/state-machine.md T10, T11, T14-T16; invariants I3 and *)
(* I6 in docs/spec/invariants.md.                                           *)
(*                                                                          *)
(* The tree is fixed: r has children c1 and c2, and c1 has the child g1.    *)
(* A parent spawns its children, then either waits for all of them          *)
(* (wait_tasks, mode all) or finishes without waiting. A leaf either        *)
(* completes or blocks on a wait that nothing will resolve (a receive       *)
(* without a deadline), so only cancellation can end it. Mode `first` and  *)
(* child failures are not modelled.                                         *)
(*                                                                          *)
(*   parent wait (lease-owned): lock own row; in a new statement, read the  *)
(*     children; all terminal: take the results and go on; otherwise        *)
(*     register the wait and suspend; COMMIT.                               *)
(*                                                                          *)
(*   child's terminal transition (complete, or acknowledge cancel): lock    *)
(*     own row, write the outcome, lock the PARENT row, in a new statement  *)
(*     read the parent's wait and the siblings; if the wait is open and     *)
(*     every sibling is terminal, resolve it and wake the parent; COMMIT.   *)
(*                                                                          *)
(*   cancel(r): a producer cancels r (or requests it while r runs).         *)
(*   ownership: the cascade is a tick job: one row per step, it cancels a   *)
(*     task whose parent is final, cancelled or succeeded (or requests      *)
(*     cancellation if it runs), so a parent that finishes without waiting  *)
(*     takes its open children with it, and trees of any depth are          *)
(*     cancelled level by level, never by recursion inside one statement    *)
(*     (pgtask's fault 6 broke at about 570 levels).                        *)
(*                                                                          *)
(* Locks are taken own row first, then the parent's; nobody locks a child   *)
(* while holding its parent, so there is no deadlock.                       *)
(*                                                                          *)
(* Isolation. Under READ COMMITTED (Iso = "rc") each statement reads what   *)
(* was committed when it started, so a read after the lock sees every      *)
(* write the lock waited for. Under REPEATABLE READ (Iso = "rr") a          *)
(* transaction reads through the snapshot of its first statement, taken     *)
(* before its lock wait: the parent's registration takes it when it starts  *)
(* (PStart), a child's terminal transition when it writes its outcome.      *)
(* PostgreSQL then fails a lock or write of a row that a transaction        *)
(* invisible to the snapshot has updated (40001), and the caller retries;   *)
(* ver[t] counts the committed writes of t's row so the model can tell. The *)
(* engine's rule is that a child's terminal transition writes its parent's  *)
(* row, whether or not it resolves the wait, so each side's stale snapshot  *)
(* surfaces as 40001 instead of acting.                                     *)
(*                                                                          *)
(* Variant:                                                                 *)
(*   "correct"      as above;                                               *)
(*   "childnolock"  the child's terminal transition doesn't lock the parent *)
(*                  row: must violate NoLostChildWakeup;                    *)
(*   "nocascade"    cancel doesn't reach descendants: must violate the      *)
(*                  liveness property CascadeTerminates;                    *)
(*   "nowrite"      the child locks the parent row but writes it only when  *)
(*                  it resolves the wait: under REPEATABLE READ, must       *)
(*                  violate NoLostChildWakeup.                              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Variant, Iso
ASSUME Variant \in {"correct", "childnolock", "nocascade", "nowrite"}
ASSUME Iso \in {"rc", "rr"}

Tasks == {"r", "c1", "c2", "g1"}
None == "none"
Par(t) == CASE t = "c1" -> "r" [] t = "c2" -> "r" [] t = "g1" -> "c1" [] OTHER -> None
Kids(t) == {k \in Tasks : Par(k) = t}
Parents == {t \in Tasks : Kids(t) # {}}
Anc(t) == CASE t = "g1" -> {"c1", "r"} [] t \in {"c1", "c2"} -> {"r"} [] OTHER -> {}

Terminal == {"succeeded", "cancelled"}
States == {"absent", "ready", "running", "waitkids", "waitmsg"} \union Terminal

VARIABLES
    state,      \* state[t]; "absent" until spawned
    cancelReq,  \* cancelReq[t]: cancel_requested
    waitst,     \* waitst[p]: p's wait on its children: "none", "open", "value", "cancelled"
    lock,       \* lock[t]: holder of t's row lock, None if free
    pc,         \* pc[t]: t's multi-step transaction in flight
    resolved,   \* ghost: resolved[p] counts the resolutions of p's wait
    badResolve, \* ghost: a wait was resolved with a child still unfinished
    ver         \* ver[t]: committed writes of t's row (counted under "rr" only)

vars == <<state, cancelReq, waitst, lock, pc, resolved, badResolve, ver>>

\* flag: what the transaction read; v0, snap: under "rr", the version of the
\* row it will lock and what its snapshot showed, taken before the lock.
Idle == [phase |-> "idle", out |-> None, flag |-> FALSE, v0 |-> 0, snap |-> FALSE]

TypeOK ==
    /\ state \in [Tasks -> States]
    /\ cancelReq \in [Tasks -> BOOLEAN]
    /\ waitst \in [Tasks -> {"none", "open", "value", "cancelled"}]
    /\ lock \in [Tasks -> Tasks \union {None}]
    /\ pc \in [Tasks -> [phase: {"idle", "pstart", "plocked", "pchecked", "cwritten",
                                 "clocked", "cread"},
                         out: Terminal \union {None}, flag: BOOLEAN,
                         v0: Nat, snap: BOOLEAN]]
    /\ resolved \in [Tasks -> 0..3]
    /\ badResolve \in BOOLEAN
    /\ ver \in [Tasks -> Nat]

Init ==
    /\ state = [t \in Tasks |-> IF t = "r" THEN "ready" ELSE "absent"]
    /\ cancelReq = [t \in Tasks |-> FALSE]
    /\ waitst = [t \in Tasks |-> "none"]
    /\ lock = [t \in Tasks |-> None]
    /\ pc = [t \in Tasks |-> Idle]
    /\ resolved = [t \in Tasks |-> 0]
    /\ badResolve = FALSE
    /\ ver = [t \in Tasks |-> 0]

AllDone(p) == \A k \in Kids(p) : state[k] \in Terminal

\* A transaction commits writes to the rows in S.
W(S) == IF Iso = "rr" THEN ver' = [x \in Tasks |-> IF x \in S THEN ver[x] + 1 ELSE ver[x]]
                      ELSE UNCHANGED ver

\* What a child's transaction learns about its parent's wait and siblings.
ChildView(t) == waitst[Par(t)] = "open" /\ \A k \in Kids(Par(t)) \ {t} : state[k] \in Terminal

\* Ending a task's own wait when the task is cancelled while waiting.
CancelWait(t) ==
    IF waitst[t] = "open"
    THEN /\ waitst' = [waitst EXCEPT ![t] = "cancelled"]
         /\ resolved' = [resolved EXCEPT ![t] = @ + 1]
    ELSE UNCHANGED <<waitst, resolved>>

(***************************************************************************)
(* Claiming, spawning, parking                                              *)
(***************************************************************************)

Claim(t) ==
    /\ state[t] = "ready" /\ lock[t] = None
    /\ state' = [state EXCEPT ![t] = "running"]
    /\ W({t})
    /\ UNCHANGED <<cancelReq, waitst, lock, pc, resolved, badResolve>>

Spawn(t, k) ==              \* lease-owned, under t's row lock; marks t as an owner
    /\ state[t] = "running" /\ lock[t] = None /\ pc[t] = Idle
    /\ k \in Kids(t) /\ state[k] = "absent"
    /\ state' = [state EXCEPT ![k] = "ready"]
    /\ W({t, k})
    /\ UNCHANGED <<cancelReq, waitst, lock, pc, resolved, badResolve>>

Park(t) ==                  \* a leaf waits for a message that never comes
    /\ Kids(t) = {} /\ state[t] = "running" /\ lock[t] = None /\ pc[t] = Idle
    /\ state' = [state EXCEPT ![t] = "waitmsg"]
    /\ W({t})
    /\ UNCHANGED <<cancelReq, waitst, lock, pc, resolved, badResolve>>

(***************************************************************************)
(* A parent waits for its children                                          *)
(***************************************************************************)

MayRegister(p) ==
    /\ p \in Parents /\ state[p] = "running" /\ waitst[p] = "none"
    /\ \A k \in Kids(p) : state[k] # "absent"

\* Under "rr": the transaction's first statement takes its snapshot.
PStart(p) ==
    /\ Iso = "rr" /\ MayRegister(p) /\ pc[p] = Idle
    /\ pc' = [pc EXCEPT ![p] = [Idle EXCEPT !.phase = "pstart", !.v0 = ver[p],
                                            !.snap = AllDone(p)]]
    /\ UNCHANGED <<state, cancelReq, waitst, lock, resolved, badResolve, ver>>

\* The fence locks the parent's own row; under "rr", a row that changed
\* since the snapshot fails with 40001 and the transaction rolls back.
PLock(p) ==
    /\ lock[p] = None
    /\ IF Iso = "rc"
       THEN /\ MayRegister(p) /\ pc[p] = Idle
            /\ lock' = [lock EXCEPT ![p] = p]
            /\ pc' = [pc EXCEPT ![p].phase = "plocked"]
       ELSE /\ pc[p].phase = "pstart"
            /\ IF ver[p] = pc[p].v0
               THEN /\ lock' = [lock EXCEPT ![p] = p]
                    /\ pc' = [pc EXCEPT ![p].phase = "plocked"]
               ELSE /\ pc' = [pc EXCEPT ![p] = Idle]      \* 40001
                    /\ UNCHANGED lock
    /\ UNCHANGED <<state, cancelReq, waitst, resolved, badResolve, ver>>

PCheck(p) ==
    /\ pc[p].phase = "plocked"
    /\ pc' = [pc EXCEPT ![p] = [@ EXCEPT !.phase = "pchecked",
                                 !.flag = IF Iso = "rr" THEN pc[p].snap ELSE AllDone(p)]]
    /\ UNCHANGED <<state, cancelReq, waitst, lock, resolved, badResolve, ver>>

PCommit(p) ==
    /\ pc[p].phase = "pchecked"
    /\ lock' = [lock EXCEPT ![p] = None]
    /\ pc' = [pc EXCEPT ![p] = Idle]
    /\ IF pc[p].flag
       THEN /\ waitst' = [waitst EXCEPT ![p] = "value"]   \* results at once
            /\ resolved' = [resolved EXCEPT ![p] = @ + 1]
            /\ UNCHANGED state
       ELSE /\ waitst' = [waitst EXCEPT ![p] = "open"]    \* T10
            /\ state' = [state EXCEPT ![p] = "waitkids"]
            /\ UNCHANGED resolved
    /\ W({p})
    /\ UNCHANGED <<cancelReq, badResolve>>

(***************************************************************************)
(* Terminal transitions. The root has no parent to notify.                  *)
(***************************************************************************)

\* A running task may finish when it has its children's results, has no
\* children, or has spawned them all and doesn't wait; or acknowledge a
\* requested cancellation.
MayEnd(t, o) ==
    /\ state[t] = "running" /\ pc[t] = Idle /\ lock[t] = None
    /\ IF o = "succeeded"
       THEN \/ Kids(t) = {} \/ waitst[t] = "value"
            \/ waitst[t] = "none" /\ \A k \in Kids(t) : state[k] # "absent"
       ELSE cancelReq[t]

RootEnd(o) ==
    /\ MayEnd("r", o)
    /\ state' = [state EXCEPT !["r"] = o]
    /\ cancelReq' = [cancelReq EXCEPT !["r"] = FALSE]
    /\ W({"r"})
    /\ UNCHANGED <<waitst, lock, pc, resolved, badResolve>>

CStart(t, o) ==             \* lock own row, write the outcome; "rr": the snapshot
    /\ t # "r" /\ MayEnd(t, o)
    /\ lock' = [lock EXCEPT ![t] = t]
    /\ pc' = [pc EXCEPT ![t] = [Idle EXCEPT !.phase = "cwritten", !.out = o,
                                 !.v0 = IF Iso = "rr" THEN ver[Par(t)] ELSE 0,
                                 !.snap = Iso = "rr" /\ ChildView(t)]]
    /\ UNCHANGED <<state, cancelReq, waitst, resolved, badResolve, ver>>

\* Lock the parent row (and, but in "nowrite", write it: see CCommit). Under
\* "rr", a parent row that changed since the snapshot fails with 40001 and
\* the transaction rolls back, its own outcome included.
CLock(t) ==
    /\ pc[t].phase = "cwritten"
    /\ IF Variant = "childnolock"
       THEN /\ pc' = [pc EXCEPT ![t].phase = "clocked"]
            /\ UNCHANGED lock
       ELSE /\ lock[Par(t)] = None
            /\ IF Iso = "rc" \/ ver[Par(t)] = pc[t].v0
               THEN /\ lock' = [lock EXCEPT ![Par(t)] = t]
                    /\ pc' = [pc EXCEPT ![t].phase = "clocked"]
               ELSE /\ lock' = [lock EXCEPT ![t] = None]  \* 40001
                    /\ pc' = [pc EXCEPT ![t] = Idle]
    /\ UNCHANGED <<state, cancelReq, waitst, resolved, badResolve, ver>>

CRead(t) ==                 \* a new statement: the parent's wait and the siblings
    /\ pc[t].phase = "clocked"
    /\ pc' = [pc EXCEPT ![t] = [@ EXCEPT !.phase = "cread",
                 !.flag = IF Iso = "rr" THEN pc[t].snap ELSE ChildView(t)]]
    /\ UNCHANGED <<state, cancelReq, waitst, lock, resolved, badResolve, ver>>

CCommit(t) ==               \* T11a: resolve the parent's wait if this was the last child
    LET p == Par(t)
        wakes == pc[t].flag /\ waitst[p] = "open"
    IN
    /\ pc[t].phase = "cread"
    /\ lock' = [lock EXCEPT ![t] = None,
                            ![p] = IF @ = t THEN None ELSE @]
    /\ pc' = [pc EXCEPT ![t] = Idle]
    /\ cancelReq' = [cancelReq EXCEPT ![t] = FALSE]
    /\ W(IF Variant = "nowrite" /\ ~wakes THEN {t} ELSE {t, p})
    /\ IF wakes
       THEN /\ waitst' = [waitst EXCEPT ![p] = "value"]
            /\ resolved' = [resolved EXCEPT ![p] = @ + 1]
            /\ badResolve' = (badResolve \/
                              ~\A k \in Kids(p) \ {t} : state[k] \in Terminal)
            /\ state' = [state EXCEPT ![t] = pc[t].out, ![p] = "ready"]
       ELSE /\ state' = [state EXCEPT ![t] = pc[t].out]
            /\ UNCHANGED <<waitst, resolved, badResolve>>

(***************************************************************************)
(* Cancellation                                                             *)
(***************************************************************************)

CancelRoot ==               \* T14, T15 on r
    /\ lock["r"] = None /\ state["r"] \notin Terminal
    /\ IF state["r"] = "running"
       THEN /\ ~cancelReq["r"]
            /\ cancelReq' = [cancelReq EXCEPT !["r"] = TRUE]
            /\ UNCHANGED <<state, waitst, resolved>>
       ELSE /\ state' = [state EXCEPT !["r"] = "cancelled"]
            /\ CancelWait("r")
            /\ UNCHANGED cancelReq
    /\ W({"r"})
    /\ UNCHANGED <<lock, pc, badResolve>>

Cascade(t) ==               \* tick: one row per step, below a final parent
    /\ Variant # "nocascade"
    /\ t # "r" /\ state[Par(t)] \in Terminal /\ lock[t] = None
    /\ state[t] \notin Terminal \union {"absent"}
    /\ IF state[t] = "running"
       THEN /\ ~cancelReq[t]
            /\ cancelReq' = [cancelReq EXCEPT ![t] = TRUE]
            /\ UNCHANGED <<state, waitst, resolved>>
       ELSE /\ state' = [state EXCEPT ![t] = "cancelled"]
            /\ CancelWait(t)
            /\ UNCHANGED cancelReq
    /\ W({t})
    /\ UNCHANGED <<lock, pc, badResolve>>

\* A task parked where it may stay for ever: on a message that never comes,
\* or on children that haven't all finished.
Parked(t) == state[t] = "waitmsg" \/ (state[t] = "waitkids" /\ ~AllDone(t))

\* Every task is final, never spawned or parked, and nothing is in flight:
\* stuttering is allowed, said explicitly so that TLC's deadlock check
\* reports any other state without a successor (a parent parked on finished
\* children, say).
Settled == \A t \in Tasks : pc[t] = Idle /\ (state[t] \in Terminal \union {"absent"} \/ Parked(t))
Finished == Settled /\ UNCHANGED vars

Next ==
    \/ \E t \in Tasks :
         \/ Claim(t) \/ Park(t) \/ PStart(t) \/ PLock(t) \/ PCheck(t) \/ PCommit(t)
         \/ CLock(t) \/ CRead(t) \/ CCommit(t) \/ Cascade(t)
         \/ \E k \in Tasks : Spawn(t, k)
         \/ \E o \in Terminal : CStart(t, o)
    \/ \E o \in Terminal : RootEnd(o)
    \/ CancelRoot \/ Finished

\* Workers keep claiming and running, transactions finish, and tick runs.
\* A task whose cancellation was requested ends `cancelled`: its worker
\* acknowledges, or tick's forced cancellation (OI-7, T23, modelled in
\* LeaseFencing as CancelEnforced) ends it one lease after the request even
\* if the worker keeps renewing; either way the ending is a terminal
\* transition that follows the protocol above, which is what the weak
\* fairness of CStart(t, "cancelled") stands for. Completing, parking and
\* finishing without waiting are the program's choice: no fairness.
Fairness ==
    /\ \A t \in Tasks :
         /\ WF_vars(Claim(t)) /\ WF_vars(PStart(t)) /\ WF_vars(PLock(t))
         /\ WF_vars(PCheck(t))
         /\ WF_vars(PCommit(t)) /\ WF_vars(CLock(t)) /\ WF_vars(CRead(t))
         /\ WF_vars(CCommit(t)) /\ WF_vars(Cascade(t))
         /\ WF_vars(CStart(t, "cancelled"))
         /\ \A k \in Tasks : WF_vars(Spawn(t, k))
    /\ WF_vars(RootEnd("cancelled"))

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties                                                               *)
(***************************************************************************)

\* I3: a parent's wait is resolved once.
ParentWokenOnce == \A t \in Tasks : resolved[t] <= 1

\* I3: a wait resolved with results has every child's result.
ChildResultsDelivered == ~badResolve

Quiescent == \A t \in Tasks : pc[t] = Idle

\* I3: no parent stays parked once all its children have finished.
NoLostChildWakeup ==
    Quiescent => \A p \in Parents : ~(state[p] = "waitkids" /\ AllDone(p))

\* A waiting parent has an open wait, and only a waiting parent has one.
WaitConsistent ==
    \A t \in Tasks : (state[t] = "waitkids") <=> (waitst[t] = "open")

\* I6, ownership: every descendant of a final task ends, even one blocked
\* for ever, whether the ancestor was cancelled or finished without waiting.
CascadeTerminates ==
    <>[](\A t \in Tasks :
           (\E a \in Anc(t) : state[a] \in Terminal) =>
               state[t] \in Terminal \union {"absent"})

TerminalIsStable ==
    [][\A t \in Tasks : state[t] \in Terminal => state'[t] = state[t]]_vars

(***************************************************************************)
(* Reachability witnesses: scripts/check-tla.sh requires TLC to violate     *)
(* each one alone on the correct configuration.                             *)
(***************************************************************************)

\* The last child's terminal transition woke its parent (T11a).
NeverWokenByLastChild == ~\E p \in Parents : state[p] = "ready" /\ waitst[p] = "value"
\* The cascade reached the grandchild, which only it can cancel.
NeverGrandchildCancelled == state["g1"] # "cancelled"
\* A parent that finished without waiting took an open child with it.
NeverOrphanCancelled ==
    ~\E p \in Parents : state[p] = "succeeded" /\ \E k \in Kids(p) : state[k] = "cancelled"
NeverRootSucceeded == state["r"] # "succeeded"

=============================================================================
