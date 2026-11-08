------------------------------ MODULE FlowRates ------------------------------
(***************************************************************************)
(* E09's rate limits (docs/design/rate-limits.md, designed, not built): one  *)
(* token bucket in GCRA form, a theoretical arrival time `tat` on a finite   *)
(* clock, taken by claims under the bucket row's lock (FOR NO KEY UPDATE     *)
(* SKIP LOCKED) at the claim's time; a task without a token held (T20) and   *)
(* admitted (T21) by the flow job at the bucket's due time, by the claim     *)
(* that spends a token (path 2), and by the job's visit when a held task has *)
(* no due time (path 3, after enqueue's unlocked hold raced the job).        *)
(*                                                                         *)
(* A claim is three steps: it locks the task row (and under REPEATABLE READ *)
(* takes its snapshot), locks and reads the bucket, then decides at the     *)
(* clock's current time and commits; it may die (roll back) between them.   *)
(* Every start is an attempt: a task runs, then ends or comes back ready    *)
(* (a retry, a release or a lost lease) up to MaxAttempts starts.           *)
(*                                                                         *)
(* Broken variants: UnlockedRefill (the bucket read without its lock, so    *)
(* two claims decide from one tat), NoSpend (a retry's start doesn't spend  *)
(* a token), StaleSnapshot (under REPEATABLE READ the bucket is read from   *)
(* the snapshot by a lock that doesn't raise 40001), NoVisit (no path 3: a  *)
(* held task left without a due time waits for ever; liveness).            *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Tasks, Claimers, T, B, MaxTime, MaxAttempts, Iso,
          UnlockedRefill, NoSpend, StaleSnapshot, NoVisit, Live, Enqueues

NONE == 999
\* Claims that die mid-transaction, at most (failure model: crashes are finite).
MaxAborts == 1

VARIABLES now, tat, ver, due, st, att, starts, lk, pc, ctask, cread, cdue, csnap, eread, aborts

vars == <<now, tat, ver, due, st, att, starts, lk, pc, ctask, cread, cdue, csnap, eread, aborts>>

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
CeilDiv(a, b) == (a + b - 1) \div b
\* Tokens at time t of a bucket whose tat is x.
Tokens(x, t) == IF x > t THEN B - CeilDiv(x - t, T) ELSE B
Allowed(x, t) == x <= t + (B - 1) * T
\* The next admission time: when the bucket next holds a token (q = 1), never before t + 1.
NextDue(x, t) == Max(t + 1, IF x > (B - 1) * T THEN x - (B - 1) * T ELSE 0)

Held == {k \in Tasks : st[k] = "held"}
\* A write of the bucket row: a new version, which only REPEATABLE READ's lock compares (READ
\* COMMITTED configurations keep it constant, so the Live clock loop stays finite).
Bump == IF Iso = "RR" THEN ver + 1 ELSE ver
Admitted == {k \in Tasks : st[k] = "admitted"}
Busy == {ctask[c] : c \in {d \in Claimers : pc[d] # "idle"}}

TypeOK ==
  /\ now \in 0..MaxTime
  /\ st \in [Tasks -> {"new", "enqueuing", "ready", "held", "admitted", "running", "done"}]
  /\ att \in [Tasks -> 0..MaxAttempts]
  /\ lk \in Claimers \cup {"none"}
  /\ pc \in [Claimers -> {"idle", "task", "decide"}]

Init ==
  /\ now = 0
  /\ tat = 0
  /\ ver = 0
  /\ due = NONE
  /\ st = [k \in Tasks |-> IF k \in Enqueues THEN "new" ELSE "ready"]
  /\ att = [k \in Tasks |-> 0]
  /\ starts = [t \in 0..MaxTime |-> 0]
  /\ lk = "none"
  /\ pc = [c \in Claimers |-> "idle"]
  /\ ctask = [c \in Claimers |-> CHOOSE k \in Tasks : TRUE]
  /\ cread = [c \in Claimers |-> 0]
  /\ cdue = [c \in Claimers |-> NONE]
  /\ csnap = [c \in Claimers |-> <<0, 0, NONE>>]
  /\ eread = [k \in Tasks |-> NONE]
  /\ aborts = 0

\* The claim locks a ready or admitted head (SKIP LOCKED: not one another claim holds); under
\* REPEATABLE READ the transaction's snapshot is taken here.
Begin(c, k) ==
  /\ pc[c] = "idle"
  /\ st[k] \in {"ready", "admitted"}
  /\ k \notin Busy
  /\ pc' = [pc EXCEPT ![c] = "task"]
  /\ ctask' = [ctask EXCEPT ![c] = k]
  /\ csnap' = [csnap EXCEPT ![c] = <<tat, ver, due>>]
  /\ UNCHANGED <<now, tat, ver, due, st, att, starts, lk, cread, cdue, eread>>

\* The bucket, FOR NO KEY UPDATE SKIP LOCKED. Under READ COMMITTED the lock returns the latest
\* version; under REPEATABLE READ a row changed since the snapshot raises 40001 (the claim rolls
\* back), unless StaleSnapshot, which reads the snapshot's version. Locked by another: the head is
\* left ready. UnlockedRefill reads it without a lock.
LockBucket(c) ==
  /\ pc[c] = "task"
  /\ IF UnlockedRefill
       THEN /\ cread' = [cread EXCEPT ![c] = tat]
            /\ cdue' = [cdue EXCEPT ![c] = due]
            /\ pc' = [pc EXCEPT ![c] = "decide"]
            /\ UNCHANGED lk
     ELSE IF lk # "none"
       THEN /\ pc' = [pc EXCEPT ![c] = "idle"]
            /\ UNCHANGED <<lk, cread, cdue>>
     ELSE IF Iso = "RR" /\ csnap[c][2] # ver /\ ~StaleSnapshot
       THEN /\ pc' = [pc EXCEPT ![c] = "idle"]
            /\ UNCHANGED <<lk, cread, cdue>>
     ELSE /\ lk' = c
          /\ cread' = [cread EXCEPT ![c] = IF Iso = "RR" THEN csnap[c][1] ELSE tat]
          /\ cdue' = [cdue EXCEPT ![c] = IF Iso = "RR" THEN csnap[c][3] ELSE due]
          /\ pc' = [pc EXCEPT ![c] = "decide"]
  /\ UNCHANGED <<now, tat, ver, due, st, att, starts, ctask, csnap, eread>>

\* Admits a set of held tasks of size n (any; the engine takes the oldest).
AdmitN(n, held) ==
  \E S \in SUBSET held :
    /\ Cardinality(S) = Min(n, Cardinality(held))
    /\ st' = [k \in Tasks |-> IF k \in S THEN "admitted" ELSE st[k]]

\* Decides at the current time and commits. A task the bucket didn't admit, while the bucket holds
\* tasks, is parked (no overtaking). Taken: tat moves on by T (the start spends a token), and with
\* tasks held, the room left is admitted (path 2), the due time cleared when none is left. Refused:
\* parked, the due time set if it had none. Either way the bucket row is written.
Decide(c) ==
  LET k == ctask[c]
      x == cread[c]
      ok == (cdue[c] = NONE \/ st[k] = "admitted") /\ Allowed(x, now)
      nt == IF NoSpend /\ att[k] > 0 THEN x ELSE Max(x, now) + T
  IN
  /\ pc[c] = "decide"
  /\ pc' = [pc EXCEPT ![c] = "idle"]
  /\ lk' = IF lk = c THEN "none" ELSE lk
  /\ ver' = Bump
  /\ IF ok
       THEN /\ tat' = nt
            /\ starts' = IF Live THEN starts ELSE [starts EXCEPT ![now] = @ + 1]
            /\ att' = [att EXCEPT ![k] = @ + 1]
            /\ IF cdue[c] = NONE
                 THEN /\ st' = [st EXCEPT ![k] = "running"]
                      /\ UNCHANGED due
                 ELSE \E S \in SUBSET (Held \ {k}) :
                        /\ Cardinality(S) = Min(Max(Tokens(nt, now) - Cardinality(Admitted \ {k}), 0),
                                                Cardinality(Held))
                        /\ st' = [j \in Tasks |-> IF j = k THEN "running"
                                                  ELSE IF j \in S THEN "admitted" ELSE st[j]]
                        /\ due' = IF Held \ S = {} THEN NONE ELSE due
       ELSE /\ st' = [st EXCEPT ![k] = "held"]
            /\ due' = IF due = NONE THEN NextDue(x, now) ELSE due
            /\ UNCHANGED <<tat, starts, att>>
  /\ UNCHANGED <<now, ctask, cread, cdue, csnap, eread>>

\* A claim dies (its transaction rolls back): nothing it did stays.
Abort(c) ==
  /\ pc[c] # "idle"
  /\ aborts < MaxAborts
  /\ aborts' = aborts + 1
  /\ pc' = [pc EXCEPT ![c] = "idle"]
  /\ lk' = IF lk = c THEN "none" ELSE lk
  /\ UNCHANGED <<now, tat, ver, due, st, att, starts, ctask, cread, cdue, csnap, eread>>

\* The attempt ends: done, or ready again (a retry, a release, a lost lease) while attempts are left.
End(k) ==
  /\ st[k] = "running"
  /\ \/ st' = [st EXCEPT ![k] = "done"]
     \/ /\ att[k] < MaxAttempts
        /\ st' = [st EXCEPT ![k] = "ready"]
  /\ UNCHANGED <<now, tat, ver, due, att, starts, lk, pc, ctask, cread, cdue, csnap, eread>>

\* Enqueue (T01): reads due without a lock, then commits the task held if the bucket held tasks.
Enqueue1(k) ==
  /\ st[k] = "new"
  /\ st' = [st EXCEPT ![k] = "enqueuing"]
  /\ eread' = [eread EXCEPT ![k] = due]
  /\ UNCHANGED <<now, tat, ver, due, att, starts, lk, pc, ctask, cread, cdue, csnap>>
Enqueue2(k) ==
  /\ st[k] = "enqueuing"
  /\ st' = [st EXCEPT ![k] = IF eread[k] # NONE THEN "held" ELSE "ready"]
  /\ UNCHANGED <<now, tat, ver, due, att, starts, lk, pc, ctask, cread, cdue, csnap, eread>>

\* The flow job at the due time (path 1), under the bucket's lock, at READ COMMITTED: admits the
\* room, then sets the next due time or clears it.
JobDue ==
  /\ lk = "none"
  /\ due # NONE /\ due <= now
  /\ \E S \in SUBSET Held :
       /\ Cardinality(S) = Min(Max(Tokens(tat, now) - Cardinality(Admitted), 0), Cardinality(Held))
       /\ st' = [k \in Tasks |-> IF k \in S THEN "admitted" ELSE st[k]]
       /\ due' = IF Held \ S = {} THEN NONE ELSE NextDue(tat, now)
  /\ ver' = Bump
  /\ UNCHANGED <<now, tat, att, starts, lk, pc, ctask, cread, cdue, csnap, eread>>

\* The job's visit of limits holding tasks (path 3): a held task with no due time gets one.
JobVisit ==
  /\ ~NoVisit
  /\ lk = "none"
  /\ due = NONE /\ Held # {}
  /\ due' = now
  /\ ver' = Bump
  /\ UNCHANGED <<now, tat, st, att, starts, lk, pc, ctask, cread, cdue, csnap, eread>>

\* The clock. In Live configurations it never stops: at MaxTime the bucket's times move back
\* instead, which is time passing for everything but `starts` (StartsWithinRate isn't checked there).
Tick ==
  /\ IF now < MaxTime
       THEN /\ now' = now + 1
            /\ UNCHANGED <<tat, due>>
       ELSE /\ Live
            /\ tat' = IF tat > 0 THEN tat - 1 ELSE 0
            /\ due' = IF due # NONE /\ due > 0 THEN due - 1 ELSE due
            /\ UNCHANGED now
  /\ UNCHANGED <<ver, st, att, starts, lk, pc, ctask, cread, cdue, csnap, eread>>

\* Finished: every task done, nothing in flight; stutters.
Finished ==
  /\ \A k \in Tasks : st[k] = "done"
  /\ \A c \in Claimers : pc[c] = "idle"
  /\ UNCHANGED vars

\* Out of time (safety configurations only): the clock stopped with work left; stutters.
OutOfTime ==
  /\ ~Live /\ now = MaxTime
  /\ UNCHANGED vars

Next ==
  \/ \E c \in Claimers : Abort(c)
  \/ /\ \/ \E c \in Claimers, k \in Tasks : Begin(c, k)
        \/ \E c \in Claimers : LockBucket(c) \/ Decide(c)
        \/ \E k \in Tasks : End(k) \/ Enqueue1(k) \/ Enqueue2(k)
        \/ JobDue \/ JobVisit \/ Tick \/ Finished \/ OutOfTime
     /\ UNCHANGED aborts

\* Every step but Abort leaves the abort budget alone.
S(A) == A /\ UNCHANGED aborts

Fairness ==
  /\ \A c \in Claimers : WF_vars(S(LockBucket(c))) /\ WF_vars(S(Decide(c)))
  /\ \A c \in Claimers, k \in Tasks : SF_vars(S(Begin(c, k)))
  /\ \A k \in Tasks : WF_vars(S(End(k))) /\ WF_vars(S(Enqueue1(k))) /\ WF_vars(S(Enqueue2(k)))
  /\ WF_vars(S(JobDue)) /\ WF_vars(S(JobVisit)) /\ WF_vars(S(Tick))

Spec == Init /\ [][Next]_vars /\ Fairness

----------------------------------------------------------------------------
\* Properties.

StartsIn(a, b) ==
  LET F[t \in 0..MaxTime] == IF t < a THEN 0 ELSE starts[t] + (IF t = a THEN 0 ELSE F[t - 1])
  IN IF b < a THEN 0 ELSE F[b]

\* Starts per window within the limit: in every window [a, b], at most (b - a)/T + B starts.
StartsWithinRate ==
  \A a \in 0..now : \A b \in a..now : StartsIn(a, b) * T <= (b - a) + B * T

\* Tokens never above the burst, nor below zero.
TokensBounded == Tokens(tat, now) \in 0..B

\* A held task eventually runs (Live configurations, where the clock never stops): the job admits it
\* when the bucket has room, and path 3 gives a due time to a task held without one.
HeldEventuallyRuns == \A k \in Tasks : (st[k] = "held") ~> (st[k] \in {"running", "done"})

\* Reachability witnesses (each must be violated).
NeverHeld == Held = {}
\* A claim about to take a token of a bucket that holds tasks, with room left after its take: its
\* commit admits that room (path 2).
NeverClaimAdmits ==
  ~(\E c \in Claimers :
      /\ pc[c] = "decide" /\ lk = c /\ cdue[c] # NONE
      /\ st[ctask[c]] = "admitted" /\ Allowed(cread[c], now) /\ Held # {}
      /\ Tokens(Max(cread[c], now) + T, now) > Cardinality(Admitted \ {ctask[c]}))
NeverBurst == \A t \in 0..MaxTime : starts[t] < B
NeverRetryStarted == \A k \in Tasks : att[k] < 2
NeverStrandedHeld == ~(Held # {} /\ due = NONE)
NeverRateBound == ~(\E a \in 0..now : \E b \in a..now : b > a /\ StartsIn(a, b) * T = (b - a) + B * T)
NeverStaleAtLock == ~(Iso = "RR" /\ \E c \in Claimers : pc[c] = "task" /\ csnap[c][2] # ver /\ lk = "none")
=============================================================================
