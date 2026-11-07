--------------------------- MODULE FlowRatesJoint ---------------------------
(***************************************************************************)
(* E09's rate limits under two buckets (docs/design/rate-limits.md, section *)
(* 3a; designed, not built): the queue's own bucket "q" and a concurrency   *)
(* key's bucket "k", each a GCRA bucket as in FlowRates. Keyed tasks are     *)
(* under both, the others under "q" only. Lock order: "q", then "k".        *)
(*                                                                         *)
(* Joint admission. A held task is admitted only when every bucket it is   *)
(* under has room (tokens minus the admitted tasks under it), and the       *)
(* admission takes that room in all of them at once, holding all their      *)
(* locks (taken in lock order, SKIP LOCKED: a locked one skips the task).  *)
(* Admitted means admitted by all its buckets, so no bucket parks it for    *)
(* overtaking. A held task waits on one bucket (held_by): the first in lock *)
(* order that refused it; the job at that bucket's due time admits it, or,  *)
(* when that bucket has room and another of its buckets hasn't, moves it to *)
(* the first bucket without room (that bucket's due time set under its     *)
(* lock). The claim that spends tokens admits held tasks whose buckets it   *)
(* holds (path 2); the job's visit gives a due time to a bucket holding     *)
(* tasks without one (path 3). The take checks every bucket and writes all  *)
(* or none, so each bucket keeps FlowRates' bound on its own starts.        *)
(*                                                                         *)
(* "admitted" is a ready task with rate_admitted set; a slot hold, which    *)
(* keeps the marker, isn't modelled (no slots here). Leave: a task of Exits *)
(* leaves ready, held or admitted before its start for a final state (a     *)
(* cancellation, a deadline failure, a quarantine), which clears the marker; *)
(* a room counts only the marked tasks in an admission-bearing state (B2).  *)
(*                                                                         *)
(* Broken variants: OneBucketAdmits (round 1: admission by the holding      *)
(* bucket alone, room counted by held_by, and no overtaking per bucket: a  *)
(* task one bucket admitted is parked on the other; Astra's B1 trace, held  *)
(* tasks circulating with both buckets full and no start; liveness),        *)
(* TrustAdmission (an admitted task starts without its buckets' check, as   *)
(* if admission had reserved the token; a token taken meanwhile breaks the *)
(* bound), KeepMarkerOnExit (round 2: a task that leaves keeps the marker, *)
(* and room counts every marked task, "where rate_admitted": its room is   *)
(* charged for ever, and a held task beside a full bucket is never         *)
(* admitted; Astra's B2; liveness).                                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

\* Watched: the tasks the liveness properties name (all of them, or one of tasks that are
\* symmetric in the configuration, which TLC's liveness checker can afford). MaxAborts: claims
\* that die mid-transaction, at most (crashes are finite).
\* Exits: the tasks that may leave before their start (Leave).
CONSTANTS Tasks, Keyed, Claimers, TQ, TK, BQ, BK, Spent, MaxTime, MaxAttempts, MaxAborts,
          Live, Enqueues, Watched, Exits, OneBucketAdmits, TrustAdmission, KeepMarkerOnExit

NONE == 999
Bkts == {"q", "k"}
T(b) == IF b = "q" THEN TQ ELSE TK
B(b) == IF b = "q" THEN BQ ELSE BK
\* The buckets a task is under; and the first of a nonempty set of buckets in lock order.
Under(j) == IF j \in Keyed THEN {"q", "k"} ELSE {"q"}
First(S) == IF "q" \in S THEN "q" ELSE "k"

VARIABLES now, tat, due, st, hb, att, sq, sk, lk, pc, ctask, cread, cdue, eread, aborts

vars == <<now, tat, due, st, hb, att, sq, sk, lk, pc, ctask, cread, cdue, eread, aborts>>

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
CeilDiv(a, b) == (a + b - 1) \div b
Tokens(b, x, t) == IF x > t THEN B(b) - CeilDiv(x - t, T(b)) ELSE B(b)
Allowed(b, x, t) == x <= t + (B(b) - 1) * T(b)
NextDue(b, x, t) == Max(t + 1, IF x > (B(b) - 1) * T(b) THEN x - (B(b) - 1) * T(b) ELSE 0)

Held == {j \in Tasks : st[j] = "held"}
HeldBy(b) == {j \in Held : hb[j] = b}
\* Gone: final before a start: "left" not admitted, "leftcleared" admitted with the marker cleared,
\* "leftmarked" admitted with it kept (KeepMarkerOnExit).
Gone == {"left", "leftcleared", "leftmarked"}
\* rate_admitted: an admitted task's, and (KeepMarkerOnExit) one that left admitted kept it.
Marked(j) == st[j] \in {"admitted", "leftmarked"}
\* The tasks a room counts: marked and admission-bearing; KeepMarkerOnExit, every marked one.
Counted(j) == Marked(j) /\ (KeepMarkerOnExit \/ st[j] = "admitted")
\* The admitted tasks a bucket's room counts: those under it (joint); round 1, those it admitted.
AdmittedUnder(b) ==
  {j \in Tasks : Counted(j) /\ IF OneBucketAdmits THEN hb[j] = b ELSE b \in Under(j)}
\* The tasks of a set an admission charges to bucket b.
Share(S, b) == {j \in S : IF OneBucketAdmits THEN hb[j] = b ELSE b \in Under(j)}
Busy == {ctask[c] : c \in {d \in Claimers : pc[d] # "idle"}}
Release(c) == [b \in Bkts |-> IF lk[b] = c THEN "none" ELSE lk[b]]
\* A claim back to idle forgets what it read (fewer states, nothing lost).
NoTask == CHOOSE j \in Tasks : TRUE
Forget(c) ==
  /\ ctask' = [ctask EXCEPT ![c] = NoTask]
  /\ cread' = [cread EXCEPT ![c] = [b \in Bkts |-> 0]]
  /\ cdue' = [cdue EXCEPT ![c] = [b \in Bkts |-> NONE]]

TypeOK ==
  /\ now \in 0..MaxTime
  /\ st \in [Tasks -> {"new", "enqueuing", "ready", "held", "admitted", "running", "done",
                      "left", "leftcleared", "leftmarked"}]
  /\ hb \in [Tasks -> Bkts]
  /\ att \in [Tasks -> 0..MaxAttempts]
  /\ lk \in [Bkts -> Claimers \cup {"none"}]
  /\ pc \in [Claimers -> {"idle", "lock", "decide"}]

Init ==
  /\ now = 0
  \* Spent: each bucket starts with its last token just taken (B - 1 tokens).
  /\ tat = [b \in Bkts |-> IF Spent THEN T(b) ELSE 0]
  /\ due = [b \in Bkts |-> NONE]
  /\ st = [j \in Tasks |-> IF j \in Enqueues THEN "new" ELSE "ready"]
  /\ hb = [j \in Tasks |-> "q"]
  /\ att = [j \in Tasks |-> 0]
  /\ sq = [t \in 0..MaxTime |-> 0]
  /\ sk = [t \in 0..MaxTime |-> 0]
  /\ lk = [b \in Bkts |-> "none"]
  /\ pc = [c \in Claimers |-> "idle"]
  /\ ctask = [c \in Claimers |-> CHOOSE j \in Tasks : TRUE]
  /\ cread = [c \in Claimers |-> [b \in Bkts |-> 0]]
  /\ cdue = [c \in Claimers |-> [b \in Bkts |-> NONE]]
  /\ eread = [j \in Tasks |-> [b \in Bkts |-> NONE]]
  /\ aborts = 0

\* The claim locks a ready or admitted head (SKIP LOCKED: not one another claim holds).
Begin(c, j) ==
  /\ pc[c] = "idle"
  /\ st[j] \in {"ready", "admitted"}
  /\ j \notin Busy
  /\ pc' = [pc EXCEPT ![c] = "lock"]
  /\ ctask' = [ctask EXCEPT ![c] = j]
  /\ UNCHANGED <<now, tat, due, st, hb, att, sq, sk, lk, cread, cdue, eread, aborts>>

\* The task's next bucket in lock order, FOR NO KEY UPDATE SKIP LOCKED, at READ COMMITTED (the
\* latest version). Locked by another: every bucket it holds released, the head left ready.
LockNext(c) ==
  LET todo == {b \in Under(ctask[c]) : lk[b] # c}
      b == First(todo)
  IN
  /\ pc[c] = "lock"
  /\ IF lk[b] # "none"
       THEN /\ lk' = Release(c)
            /\ pc' = [pc EXCEPT ![c] = "idle"]
            /\ Forget(c)
       ELSE /\ lk' = [lk EXCEPT ![b] = c]
            /\ cread' = [cread EXCEPT ![c][b] = tat[b]]
            /\ cdue' = [cdue EXCEPT ![c][b] = due[b]]
            /\ pc' = [pc EXCEPT ![c] = IF todo = {b} THEN "decide" ELSE "lock"]
            /\ UNCHANGED ctask
  /\ UNCHANGED <<now, tat, due, st, hb, att, sq, sk, eread, aborts>>

\* Decides at the current time and commits, all or nothing over the task's buckets. A bucket
\* blocks a task it didn't admit while it holds tasks (no overtaking: joint admission exempts an
\* admitted task in every bucket; OneBucketAdmits only in the bucket that admitted it) and refuses
\* without a token (TrustAdmission: not for an admitted task). Taken in every bucket: each tat
\* moves on by T, and with tasks held, path 2 admits, jointly, held tasks whose buckets the claim
\* holds, up to every bucket's room after the take. Stopped: the task is held by the first
\* stopping bucket in lock order, whose due time is set if it had none; no tat changes.
Decide(c) ==
  LET j == ctask[c]
      U == Under(j)
      adm == st[j] = "admitted"
      Blocks(b) == cdue[c][b] # NONE /\ ~(adm /\ (~OneBucketAdmits \/ hb[j] = b))
      Refuses(b) == ~Allowed(b, cread[c][b], now) /\ ~(TrustAdmission /\ adm)
      Stops == {b \in U : Blocks(b) \/ Refuses(b)}
      nt == [b \in Bkts |-> IF b \in U THEN Max(cread[c][b], now) + T(b) ELSE tat[b]]
      Cand == {i \in Held \ {j} : IF OneBucketAdmits THEN hb[i] \in U ELSE Under(i) \subseteq U}
      Fits(S) == \A b \in U :
        Cardinality(Share(S, b)) <= Max(Tokens(b, nt[b], now) - Cardinality(AdmittedUnder(b) \ {j}), 0)
      h == First(Stops)
  IN
  /\ pc[c] = "decide"
  /\ pc' = [pc EXCEPT ![c] = "idle"]
  /\ lk' = Release(c)
  /\ IF Stops = {}
       THEN /\ tat' = nt
            /\ att' = [att EXCEPT ![j] = @ + 1]
            /\ sq' = IF Live THEN sq ELSE [sq EXCEPT ![now] = @ + 1]
            /\ sk' = IF Live \/ j \notin Keyed THEN sk ELSE [sk EXCEPT ![now] = @ + 1]
            /\ IF \A b \in U : cdue[c][b] = NONE
                 THEN /\ st' = [st EXCEPT ![j] = "running"]
                      /\ hb' = [hb EXCEPT ![j] = "q"]
                      /\ UNCHANGED due
                 ELSE \E S \in SUBSET Cand :
                        /\ Fits(S)
                        /\ \A i \in Cand \ S : ~Fits(S \cup {i})
                        /\ st' = [i \in Tasks |-> IF i = j THEN "running"
                                                  ELSE IF i \in S THEN "admitted" ELSE st[i]]
                        \* held_by matters only while held (round 1: and while admitted)
                        /\ hb' = [i \in Tasks |-> IF i = j \/ (i \in S /\ ~OneBucketAdmits) THEN "q"
                                                  ELSE hb[i]]
                        /\ due' = [b \in Bkts |-> IF b \in U /\ HeldBy(b) \ S = {} THEN NONE ELSE due[b]]
       ELSE /\ st' = [st EXCEPT ![j] = "held"]
            /\ hb' = [hb EXCEPT ![j] = h]
            /\ due' = [due EXCEPT ![h] = IF @ = NONE THEN NextDue(h, cread[c][h], now) ELSE @]
            /\ UNCHANGED <<tat, att, sq, sk>>
  /\ Forget(c)
  /\ UNCHANGED <<now, eread, aborts>>

\* A claim dies (its transaction rolls back): nothing it did stays.
Abort(c) ==
  /\ pc[c] # "idle"
  /\ aborts < MaxAborts
  /\ aborts' = aborts + 1
  /\ pc' = [pc EXCEPT ![c] = "idle"]
  /\ lk' = Release(c)
  /\ Forget(c)
  /\ UNCHANGED <<now, tat, due, st, hb, att, sq, sk, eread>>

\* The attempt ends: done, or ready again (a retry, a release, a lost lease) while attempts are left.
End(j) ==
  /\ st[j] = "running"
  /\ \/ st' = [st EXCEPT ![j] = "done"]
     \/ /\ att[j] < MaxAttempts
        /\ st' = [st EXCEPT ![j] = "ready"]
  /\ UNCHANGED <<now, tat, due, hb, att, sq, sk, lk, pc, ctask, cread, cdue, eread, aborts>>

\* A task leaves ready, held or admitted before its start, for a final state: a cancellation, a
\* deadline failure before the start, a quarantine. The writer locks the task row, so not while a
\* claim holds it (it waits). It clears rate_admitted; KeepMarkerOnExit keeps it. A held task's
\* bucket keeps its due time, which the job clears when the bucket holds nothing.
Leave(j) ==
  /\ j \in Exits
  /\ st[j] \in {"ready", "held", "admitted"}
  /\ j \notin Busy
  /\ st' = [st EXCEPT ![j] = IF st[j] # "admitted" THEN "left"
                             ELSE IF KeepMarkerOnExit THEN "leftmarked" ELSE "leftcleared"]
  /\ UNCHANGED <<now, tat, due, hb, att, sq, sk, lk, pc, ctask, cread, cdue, eread, aborts>>

\* Enqueue (T01): reads its buckets' due times without a lock, then commits the task held by the
\* first of them (lock order) that showed one, or ready.
Enqueue1(j) ==
  /\ st[j] = "new"
  /\ st' = [st EXCEPT ![j] = "enqueuing"]
  /\ eread' = [eread EXCEPT ![j] = due]
  /\ UNCHANGED <<now, tat, due, hb, att, sq, sk, lk, pc, ctask, cread, cdue, aborts>>
Enqueue2(j) ==
  LET D == {b \in Under(j) : eread[j][b] # NONE}
  IN
  /\ st[j] = "enqueuing"
  /\ st' = [st EXCEPT ![j] = IF D # {} THEN "held" ELSE "ready"]
  /\ hb' = IF D # {} THEN [hb EXCEPT ![j] = First(D)] ELSE hb
  /\ UNCHANGED <<now, tat, due, att, sq, sk, lk, pc, ctask, cread, cdue, eread, aborts>>

\* The flow job at bucket b's due time (path 1), atomic at READ COMMITTED. Joint: the tasks b holds
\* whose buckets are all unlocked (a locked one is skipped, SKIP LOCKED) are admitted jointly up to
\* every bucket's room (a maximal set; the engine walks them oldest first); one left over while b
\* still has room lacks room in another bucket and moves to the first such (lock order), whose due
\* time is set if it had none. b's due time is the next one, or none when b holds nothing.
\* OneBucketAdmits (round 1): b admits up to its own room, by itself, and moves nothing.
JobDue(b) ==
  /\ lk[b] = "none"
  /\ due[b] # NONE /\ due[b] <= now
  /\ IF OneBucketAdmits
       THEN \E S \in SUBSET HeldBy(b) :
              /\ Cardinality(S) = Min(Max(Tokens(b, tat[b], now) - Cardinality(AdmittedUnder(b)), 0),
                                      Cardinality(HeldBy(b)))
              /\ st' = [i \in Tasks |-> IF i \in S THEN "admitted" ELSE st[i]]
              /\ due' = [due EXCEPT ![b] = IF HeldBy(b) \ S = {} THEN NONE ELSE NextDue(b, tat[b], now)]
              /\ UNCHANGED hb
       ELSE LET C == {i \in HeldBy(b) : \A x \in Under(i) : lk[x] = "none"}
                Room(x) == Tokens(x, tat[x], now) - Cardinality(AdmittedUnder(x))
                Fits(S) == \A x \in Bkts : Cardinality(Share(S, x)) <= Max(Room(x), 0)
            IN \E S \in SUBSET C :
                 /\ Fits(S)
                 /\ \A i \in C \ S : ~Fits(S \cup {i})
                 /\ LET Left(x) == Room(x) - Cardinality(Share(S, x))
                        Moved == IF Left(b) > 0 THEN C \ S ELSE {}
                        Dest(i) == First({x \in Under(i) : Left(x) <= 0})
                        Dests == {Dest(i) : i \in Moved}
                    IN /\ st' = [i \in Tasks |-> IF i \in S THEN "admitted" ELSE st[i]]
                       /\ hb' = [i \in Tasks |-> IF i \in Moved THEN Dest(i)
                                                 ELSE IF i \in S THEN "q" ELSE hb[i]]
                       /\ due' = [x \in Bkts |->
                                    IF x = b
                                      THEN IF HeldBy(b) \ (S \cup Moved) = {} THEN NONE
                                           ELSE NextDue(b, tat[b], now)
                                    ELSE IF x \in Dests /\ due[x] = NONE THEN NextDue(x, tat[x], now)
                                    ELSE due[x]]
  /\ UNCHANGED <<now, tat, att, sq, sk, lk, pc, ctask, cread, cdue, eread, aborts>>

\* The job's visit of limits holding tasks (path 3): a bucket holding tasks with no due time gets one.
JobVisit(b) ==
  /\ lk[b] = "none"
  /\ due[b] = NONE /\ HeldBy(b) # {}
  /\ due' = [due EXCEPT ![b] = now]
  /\ UNCHANGED <<now, tat, st, hb, att, sq, sk, lk, pc, ctask, cread, cdue, eread, aborts>>

\* The clock. In Live configurations it never stops: at MaxTime the buckets' times move back
\* instead (StartsWithinRate isn't checked there).
Tick ==
  /\ IF now < MaxTime
       THEN /\ now' = now + 1
            /\ UNCHANGED <<tat, due>>
       ELSE /\ Live
            /\ tat' = [b \in Bkts |-> IF tat[b] > 0 THEN tat[b] - 1 ELSE 0]
            /\ due' = [b \in Bkts |-> IF due[b] # NONE /\ due[b] > 0 THEN due[b] - 1 ELSE due[b]]
            /\ UNCHANGED now
  /\ UNCHANGED <<st, hb, att, sq, sk, lk, pc, ctask, cread, cdue, eread, aborts>>

Finished ==
  /\ \A j \in Tasks : st[j] \in {"done"} \cup Gone
  /\ \A c \in Claimers : pc[c] = "idle"
  /\ UNCHANGED vars

OutOfTime ==
  /\ ~Live /\ now = MaxTime
  /\ UNCHANGED vars

Next ==
  \/ \E c \in Claimers : Abort(c) \/ LockNext(c) \/ Decide(c)
  \/ \E c \in Claimers, j \in Tasks : Begin(c, j)
  \/ \E j \in Tasks : End(j) \/ Enqueue1(j) \/ Enqueue2(j) \/ Leave(j)
  \/ \E b \in Bkts : JobDue(b) \/ JobVisit(b)
  \/ Tick \/ Finished \/ OutOfTime

\* Fewer fairness conjuncts than actions, for TLC's liveness checker: an attempt's end and an
\* enqueue's steps stay enabled until taken and are finitely many, so one weak fairness covers them;
\* a claimer locks and decides under one; the job's two steps on a bucket are never both enabled.
Fairness ==
  /\ \A c \in Claimers : WF_vars(LockNext(c) \/ Decide(c))
  /\ \A c \in Claimers, j \in Tasks : SF_vars(Begin(c, j))
  /\ WF_vars(\E j \in Tasks : End(j) \/ Enqueue1(j) \/ Enqueue2(j))
  /\ \A b \in Bkts : SF_vars(JobDue(b) \/ JobVisit(b))
  /\ WF_vars(Tick)

Spec == Init /\ [][Next]_vars /\ Fairness

----------------------------------------------------------------------------
\* Properties.

StartsIn(s, a, b) ==
  LET F[t \in 0..MaxTime] == IF t < a THEN 0 ELSE s[t] + (IF t = a THEN 0 ELSE F[t - 1])
  IN IF b < a THEN 0 ELSE F[b]

\* Each bucket's bound on the starts under it: in every window [a, b], at most (b - a)/T + B.
StartsWithinRateQ == \A a \in 0..now : \A b \in a..now : StartsIn(sq, a, b) * TQ <= (b - a) + BQ * TQ
StartsWithinRateK == \A a \in 0..now : \A b \in a..now : StartsIn(sk, a, b) * TK <= (b - a) + BK * TK

TokensBounded == \A b \in Bkts : Tokens(b, tat[b], now) \in 0..B(b)

\* Admission never commits more than a bucket's burst: room is counted against every bucket.
AdmittedWithinBurst == \A b \in Bkts : Cardinality(AdmittedUnder(b)) <= B(b)

\* Liveness (Live configurations, where the clock never stops).
HeldEventuallyRuns == \A j \in Watched : (st[j] = "held") ~> (st[j] \in {"running", "done"} \cup Gone)
\* B2's property: a held task whose every bucket is full is admitted (or runs, or leaves).
FullBucketAdmits ==
  \A j \in Watched :
    (st[j] = "held" /\ \A b \in Under(j) : Tokens(b, tat[b], now) = B(b)) ~> (st[j] # "held")
\* B1's property: a task held under both buckets runs once both have tokens.
HeldUnderBothRuns ==
  \A j \in Keyed \cap Watched :
    (st[j] = "held" /\ \A b \in Bkts : Tokens(b, tat[b], now) >= 1) ~> (st[j] \in {"running", "done"})

\* Reachability witnesses (each must be violated).
NeverBothHold == ~(HeldBy("q") # {} /\ HeldBy("k") # {})
NeverAdmittedUnderBoth == \A j \in Keyed : st[j] # "admitted"
\* A keyed task held by the key's bucket (parked there, or moved there by the queue's job).
NeverHeldByKey == HeldBy("k") = {}
\* A keyless task starts while the key's bucket holds tasks: the key's bucket isn't its limit.
NeverKeylessPasses == ~(\E j \in Tasks \ Keyed : st[j] = "running" /\ HeldBy("k") # {})
\* The job is due on a bucket whose one held task lacks room only in another of its buckets: its
\* step moves the task there (to the binding bucket).
NeverMoveDue ==
  ~(\E i \in Held :
      LET b == hb[i]
          Room(x) == Tokens(x, tat[x], now) - Cardinality(AdmittedUnder(x))
      IN /\ HeldBy(b) = {i} /\ due[b] # NONE /\ due[b] <= now
         /\ \A x \in Bkts : lk[x] = "none"
         /\ Room(b) > 0 /\ \E x \in Under(i) : Room(x) <= 0)
\* An admitted task leaves before its start (B2's exit).
NeverLeftAdmitted == \A j \in Tasks : st[j] # "leftcleared"
NeverRateBoundQ == ~(\E a \in 0..now : \E b \in a..now : b > a /\ StartsIn(sq, a, b) * TQ = (b - a) + BQ * TQ)
NeverRateBoundK == ~(\E a \in 0..now : \E b \in a..now : b > a /\ StartsIn(sk, a, b) * TK = (b - a) + BK * TK)
=============================================================================
