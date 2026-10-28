---------------------------- MODULE ChildCancel -----------------------------
(***************************************************************************)
(* Child results and cancellation cascades (E06, provisional).              *)
(*                                                                          *)
(* Sources: docs/spec/state-machine.md T10, T11, T14-T16; invariants I3 and *)
(* I6 in docs/spec/invariants.md.                                           *)
(*                                                                          *)
(* The tree is fixed: r has children c1 and c2, and c1 has the child g1.    *)
(* A parent spawns its children, then waits for all of them (wait_tasks).   *)
(* A leaf either completes or blocks on a wait that nothing will resolve    *)
(* (a receive without a deadline), so only cancellation can end it.        *)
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
(*   cancel(r): a producer cancels r (or requests it while r runs). The     *)
(*     cascade is a tick job: one row per step, it cancels a task whose     *)
(*     parent is cancelled (or requests cancellation if it runs), so trees  *)
(*     of any depth are cancelled level by level, never by recursion inside *)
(*     one statement (pgtask's fault 6 broke at about 570 levels).          *)
(*                                                                          *)
(* Locks are taken own row first, then the parent's; nobody locks a child   *)
(* while holding its parent, so there is no deadlock.                       *)
(*                                                                          *)
(* Variant:                                                                 *)
(*   "correct"      as above;                                               *)
(*   "childnolock"  the child's terminal transition doesn't lock the parent *)
(*                  row: must violate NoLostChildWakeup;                    *)
(*   "nocascade"    cancel doesn't reach descendants: must violate the      *)
(*                  liveness property CascadeTerminates.                    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANT Variant
ASSUME Variant \in {"correct", "childnolock", "nocascade"}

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
    badResolve  \* ghost: a wait was resolved with a child still unfinished

vars == <<state, cancelReq, waitst, lock, pc, resolved, badResolve>>

Idle == [phase |-> "idle", out |-> None, flag |-> FALSE]

TypeOK ==
    /\ state \in [Tasks -> States]
    /\ cancelReq \in [Tasks -> BOOLEAN]
    /\ waitst \in [Tasks -> {"none", "open", "value", "cancelled"}]
    /\ lock \in [Tasks -> Tasks \union {None}]
    /\ pc \in [Tasks -> [phase: {"idle", "plocked", "pchecked", "cwritten",
                                 "clocked", "cread"},
                         out: Terminal \union {None}, flag: BOOLEAN]]
    /\ resolved \in [Tasks -> 0..3]
    /\ badResolve \in BOOLEAN

Init ==
    /\ state = [t \in Tasks |-> IF t = "r" THEN "ready" ELSE "absent"]
    /\ cancelReq = [t \in Tasks |-> FALSE]
    /\ waitst = [t \in Tasks |-> "none"]
    /\ lock = [t \in Tasks |-> None]
    /\ pc = [t \in Tasks |-> Idle]
    /\ resolved = [t \in Tasks |-> 0]
    /\ badResolve = FALSE

AllDone(p) == \A k \in Kids(p) : state[k] \in Terminal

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
    /\ UNCHANGED <<cancelReq, waitst, lock, pc, resolved, badResolve>>

Spawn(t, k) ==              \* lease-owned, under t's row lock
    /\ state[t] = "running" /\ lock[t] = None /\ pc[t] = Idle
    /\ k \in Kids(t) /\ state[k] = "absent"
    /\ state' = [state EXCEPT ![k] = "ready"]
    /\ UNCHANGED <<cancelReq, waitst, lock, pc, resolved, badResolve>>

Park(t) ==                  \* a leaf waits for a message that never comes
    /\ Kids(t) = {} /\ state[t] = "running" /\ lock[t] = None /\ pc[t] = Idle
    /\ state' = [state EXCEPT ![t] = "waitmsg"]
    /\ UNCHANGED <<cancelReq, waitst, lock, pc, resolved, badResolve>>

(***************************************************************************)
(* A parent waits for its children                                          *)
(***************************************************************************)

PLock(p) ==
    /\ p \in Parents /\ state[p] = "running" /\ waitst[p] = "none"
    /\ \A k \in Kids(p) : state[k] # "absent"
    /\ pc[p] = Idle /\ lock[p] = None
    /\ lock' = [lock EXCEPT ![p] = p]
    /\ pc' = [pc EXCEPT ![p].phase = "plocked"]
    /\ UNCHANGED <<state, cancelReq, waitst, resolved, badResolve>>

PCheck(p) ==
    /\ pc[p].phase = "plocked"
    /\ pc' = [pc EXCEPT ![p] = [phase |-> "pchecked", out |-> None, flag |-> AllDone(p)]]
    /\ UNCHANGED <<state, cancelReq, waitst, lock, resolved, badResolve>>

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
    /\ UNCHANGED <<cancelReq, badResolve>>

(***************************************************************************)
(* Terminal transitions. The root has no parent to notify.                  *)
(***************************************************************************)

\* A running task may finish when it has its children's results (or has no
\* children), or acknowledge a requested cancellation.
MayEnd(t, o) ==
    /\ state[t] = "running" /\ pc[t] = Idle /\ lock[t] = None
    /\ IF o = "succeeded" THEN Kids(t) = {} \/ waitst[t] = "value"
                          ELSE cancelReq[t]

RootEnd(o) ==
    /\ MayEnd("r", o)
    /\ state' = [state EXCEPT !["r"] = o]
    /\ cancelReq' = [cancelReq EXCEPT !["r"] = FALSE]
    /\ UNCHANGED <<waitst, lock, pc, resolved, badResolve>>

CStart(t, o) ==             \* lock own row, write the outcome
    /\ t # "r" /\ MayEnd(t, o)
    /\ lock' = [lock EXCEPT ![t] = t]
    /\ pc' = [pc EXCEPT ![t] = [phase |-> "cwritten", out |-> o, flag |-> FALSE]]
    /\ UNCHANGED <<state, cancelReq, waitst, resolved, badResolve>>

CLock(t) ==                 \* lock the parent row
    /\ pc[t].phase = "cwritten"
    /\ IF Variant = "childnolock"
       THEN UNCHANGED lock
       ELSE lock[Par(t)] = None /\ lock' = [lock EXCEPT ![Par(t)] = t]
    /\ pc' = [pc EXCEPT ![t].phase = "clocked"]
    /\ UNCHANGED <<state, cancelReq, waitst, resolved, badResolve>>

CRead(t) ==                 \* a new statement: the parent's wait and the siblings
    LET p == Par(t) IN
    /\ pc[t].phase = "clocked"
    /\ pc' = [pc EXCEPT ![t] = [@ EXCEPT !.phase = "cread",
                 !.flag = waitst[p] = "open" /\
                          \A k \in Kids(p) \ {t} : state[k] \in Terminal]]
    /\ UNCHANGED <<state, cancelReq, waitst, lock, resolved, badResolve>>

CCommit(t) ==               \* T11: resolve the parent's wait if this was the last child
    LET p == Par(t) IN
    /\ pc[t].phase = "cread"
    /\ lock' = [lock EXCEPT ![t] = None,
                            ![p] = IF @ = t THEN None ELSE @]
    /\ pc' = [pc EXCEPT ![t] = Idle]
    /\ cancelReq' = [cancelReq EXCEPT ![t] = FALSE]
    /\ IF pc[t].flag /\ waitst[p] = "open"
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
    /\ UNCHANGED <<lock, pc, badResolve>>

Cascade(t) ==               \* tick: one row per step
    /\ Variant # "nocascade"
    /\ t # "r" /\ state[Par(t)] = "cancelled" /\ lock[t] = None
    /\ state[t] \notin Terminal \union {"absent"}
    /\ IF state[t] = "running"
       THEN /\ ~cancelReq[t]
            /\ cancelReq' = [cancelReq EXCEPT ![t] = TRUE]
            /\ UNCHANGED <<state, waitst, resolved>>
       ELSE /\ state' = [state EXCEPT ![t] = "cancelled"]
            /\ CancelWait(t)
            /\ UNCHANGED cancelReq
    /\ UNCHANGED <<lock, pc, badResolve>>

Next ==
    \/ \E t \in Tasks :
         \/ Claim(t) \/ Park(t) \/ PLock(t) \/ PCheck(t) \/ PCommit(t)
         \/ CLock(t) \/ CRead(t) \/ CCommit(t) \/ Cascade(t)
         \/ \E k \in Tasks : Spawn(t, k)
         \/ \E o \in Terminal : CStart(t, o)
    \/ \E o \in Terminal : RootEnd(o)
    \/ CancelRoot

\* Workers keep claiming and running, transactions finish, tick runs, and a
\* worker told to cancel eventually acknowledges (or its lease runs out,
\* which ends the same way). Completing and parking are the program's
\* choice, so they get no fairness.
Fairness ==
    /\ \A t \in Tasks :
         /\ WF_vars(Claim(t)) /\ WF_vars(PLock(t)) /\ WF_vars(PCheck(t))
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

\* I6: every descendant of a cancelled task ends, even one blocked for ever.
CascadeTerminates ==
    <>[](\A t \in Tasks :
           (\E a \in Anc(t) : state[a] = "cancelled") =>
               state[t] \in Terminal \union {"absent"})

TerminalIsStable ==
    [][\A t \in Tasks : state[t] \in Terminal => state'[t] = state[t]]_vars

=============================================================================
