-------------------------- MODULE WakeArmingShards --------------------------
(***************************************************************************)
(* Wake-ups by idle arming (E07) across shards: the SDK listener's         *)
(* per-shard rule (.ael/wake.k, flow.idle_listener). WakeArming            *)
(* checks one shard in depth (isolation levels, lockers, rollbacks, kinds  *)
(* of work); this model checks what one shard can't show: a listener       *)
(* serving several shards, which keeps per shard a key (none, the arm or   *)
(* the cover), a back-off, and two notification flags, and has one task    *)
(* slot.                                                                   *)
(*                                                                         *)
(*   worker   LISTEN on every shard, committed; then, per shard, its       *)
(*            shards' steps interleaved in any order, except that its      *)
(*            listener calls (wake_arm, wake_check, wake_release) run one  *)
(*            at a time:                                                   *)
(*              claim the shard's queues; nothing: take a key, the arm or  *)
(*              else the cover and a probe of the arm (a probe that        *)
(*              succeeds drops the cover and backs off: "retry");          *)
(*              with a key, the SKIP LOCKED test, whose row is then        *)
(*              claimed (the recheck), else the plain read: ready rows     *)
(*              that a claim locks: back off, keeping the key; none:       *)
(*              sleep on the shard;                                        *)
(*              a notification on shard s ends s's sleep or back-off: s    *)
(*              alone is released (a sentinel unlocks, then hands over)    *)
(*              and claimed.                                               *)
(*            Taking a task (one slot) releases every shard, handing over  *)
(*            where it held the arm; once the task is done every shard is  *)
(*            claimed again. A handover is dropped by its sender (PID) and *)
(*            by a session that holds that shard's arm.                    *)
(*   producer one per shard, named by its shard: write a ready row, decide *)
(*            (the shard's arm key, tried shared: notify if that fails,    *)
(*            else keep it to the end), commit.                            *)
(*                                                                         *)
(* PostgreSQL as in WakeArming: READ COMMITTED; a claim (and the test)     *)
(* skips rows another claim locks and sees only committed work; a plain    *)
(* read sees every committed ready row; NOTIFY reaches, at the notifier's  *)
(* commit, every session whose LISTEN committed earlier; COMMIT makes rows *)
(* visible before it releases locks. No lockers, no claim rollbacks, no    *)
(* safety poll: the one-shard model checks those.                          *)
(*                                                                         *)
(* Broken variants (Variant), each caught by TLC:                          *)
(*   "releaseall"   any notification releases every shard, so X covered   *)
(*                  on one shard and armed on the other and Y the reverse  *)
(*                  hand over to each other forever (Quiescence)           *)
(*   "anyarmfilter" a handover is dropped while the session holds any      *)
(*                  shard's arm, not only that shard's: a covered sleeper  *)
(*                  misses its sentinel's departure (NoLostWakeup)         *)
(*   "keepontask"   taking a task releases only that task's shard, so a    *)
(*                  busy worker stays another shard's sentinel             *)
(*                  (ArmedMeansIdle)                                       *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Workers,  \* listener sessions, each serving every shard
    Shards,   \* the shards; each has one producer, named by the shard
    MaxTx,    \* transactions per producer, one ready item each
    NoOne,    \* model value: no session, no shard, no item
    Variant   \* "correct", or a broken variant (see the configs)

ASSUME MaxTx \in Nat \ {0} /\ NoOne \notin Workers \cup Shards
ASSUME Variant \in {"correct", "releaseall", "anyarmfilter", "keepontask"}

Producers == Shards
Items == Shards \X (1..MaxTx)
ShardOf(i) == i[1]

\* A worker's step on one shard:
\*   "claim"    claim the shard's queues            (no key)
\*   "arm"      try the arm                         (no key)
\*   "cover"    take the cover key shared           (no key)
\*   "probe"    probe the arm shared                (the cover)
\*   "test"     the SKIP LOCKED test, then a claim  (a key)
\*   "check"    the plain read                      (a key)
\*   "backoff"  the "locked" back-off               (a key)
\*   "retry"    the "retry" back-off                (no key)
\*   "sleep"    asleep on the shard                 (a key)
\*   "handover" the arm unlocked; the handover next (no key)
Steps == {"claim", "arm", "cover", "probe", "test", "check", "backoff", "retry",
          "sleep", "handover"}

VARIABLES
    wpc,        \* worker w: "init", "idle", "tx" (its claim holds an item),
                \* "release" (it took a task and gives up its keys), "busy"
    st,         \* st[w][s]: w's step on shard s, as above
    listening,  \* w's LISTENs have committed
    wmail,      \* wmail[w][s]: a producer's notification on s, not yet read
    hmail,      \* hmail[w][s]: another worker's handover on s, delivered
                \* while w did not hold s's arm, not yet read
    armHolder,  \* armHolder[s]: the worker holding s's arm, or NoOne
    covered,    \* covered[s]: the workers holding s's cover key shared
    held,       \* the item w's open claim transaction has locked, or NoOne
    took,       \* the shard of w's last task, or NoOne ("keepontask" only)
    shared,     \* producers holding their shard's arm key shared
    work,       \* item -> "absent", "pending" (uncommitted), "ready", "claimed"
    ppc,        \* producer p's next step
    ptx,        \* p's current transaction; its item is <<p, ptx[p]>>
    pnotify,    \* p's open transaction has called pg_notify
    loudBusy    \* history: a producer notified while its shard had no sentinel

vars == <<wpc, st, listening, wmail, hmail, armHolder, covered, held, took,
          shared, work, ppc, ptx, pnotify, loudBusy>>
wvars == <<wpc, st, listening, wmail, hmail, armHolder, covered, held, took>>
pvars == <<shared, ppc, ptx, pnotify, loudBusy>>

TypeOK ==
    /\ wpc \in [Workers -> {"init", "idle", "tx", "release", "busy"}]
    /\ st \in [Workers -> [Shards -> Steps]]
    /\ listening \in [Workers -> BOOLEAN]
    /\ wmail \in [Workers -> [Shards -> BOOLEAN]]
    /\ hmail \in [Workers -> [Shards -> BOOLEAN]]
    /\ armHolder \in [Shards -> Workers \cup {NoOne}]
    /\ covered \in [Shards -> SUBSET Workers]
    /\ held \in [Workers -> Items \cup {NoOne}]
    /\ took \in [Workers -> Shards \cup {NoOne}]
    /\ shared \subseteq Producers
    /\ work \in [Items -> {"absent", "pending", "ready", "claimed"}]
    /\ ppc \in [Producers -> {"idle", "written", "decided", "done"}]
    /\ ptx \in [Producers -> 0..MaxTx]
    /\ pnotify \in [Producers -> BOOLEAN]
    /\ loudBusy \in BOOLEAN

Init ==
    /\ wpc = [w \in Workers |-> "init"]
    /\ st = [w \in Workers |-> [s \in Shards |-> "claim"]]
    /\ listening = [w \in Workers |-> FALSE]
    /\ wmail = [w \in Workers |-> [s \in Shards |-> FALSE]]
    /\ hmail = [w \in Workers |-> [s \in Shards |-> FALSE]]
    /\ armHolder = [s \in Shards |-> NoOne]
    /\ covered = [s \in Shards |-> {}]
    /\ held = [w \in Workers |-> NoOne]
    /\ took = [w \in Workers |-> NoOne]
    /\ shared = {}
    /\ work = [i \in Items |-> "absent"]
    /\ ppc = [p \in Producers |-> "idle"]
    /\ ptx = [p \in Producers |-> 0]
    /\ pnotify = [p \in Producers |-> FALSE]
    /\ loudBusy = FALSE

\* Committed ready items of shard s, locked or not: what a plain read finds.
Ready(s) == {i \in Items : ShardOf(i) = s /\ work[i] = "ready"}
\* What a claim on s can take: ready, and no open claim locks it.
Claimable(s) == {i \in Ready(s) : \A v \in Workers : held[v] # i}
HasMail(w, s) == wmail[w][s] \/ hmail[w][s]
HasKey(w, s) == armHolder[s] = w \/ w \in covered[s]
SetSt(w, s, x) == st' = [st EXCEPT ![w][s] = x]
SetPC(w, x) == wpc' = [wpc EXCEPT ![w] = x]
\* Per-shard steps run while the worker has a free slot and no claim open.
OnShard(w, s, steps) == wpc[w] = "idle" /\ st[w][s] \in steps
\* The listener is one session, so its calls run one at a time: a call on
\* shard s (wake_arm, wake_check, wake_release) starts only while no other
\* shard of w is inside one. (wake_arm on several channels takes them in
\* turn, as consecutive calls; claims run on the pool, at any time.)
InCall == {"cover", "probe", "test", "check", "handover"}
CallFree(w, s) == \A t \in Shards \ {s} : st[w][t] \notin InCall

(* ---------------- worker w ---------------- *)

\* LISTEN on every shard's channel, in autocommit: in effect once this step
\* is over. Then every shard is claimed.
Listen(w) ==
    /\ wpc[w] = "init"
    /\ listening' = [listening EXCEPT ![w] = TRUE]
    /\ SetPC(w, "idle")
    /\ UNCHANGED <<st, wmail, hmail, armHolder, covered, held, took, work>>
    /\ UNCHANGED pvars

\* A claim statement on shard s's queues, or the recheck (the SKIP LOCKED
\* test, then the claim of what it found, in statements after the key): it
\* locks an item of s committed before it started that no other claim
\* locks. Nothing, without a key: take one. Nothing, with a key: check.
Claim(w, s) ==
    /\ OnShard(w, s, {"claim", "test"})
    /\ IF Claimable(s) # {}
       THEN /\ \E i \in Claimable(s) : held' = [held EXCEPT ![w] = i]
            /\ SetPC(w, "tx") /\ UNCHANGED st
       ELSE /\ SetSt(w, s, IF st[w][s] = "claim" THEN "arm" ELSE "check")
            /\ UNCHANGED <<held, wpc>>
    /\ UNCHANGED <<listening, wmail, hmail, armHolder, covered, took, work>>
    /\ UNCHANGED pvars

\* The claim commits: the task is w's, and w gives up its keys.
CommitClaim(w) ==
    /\ wpc[w] = "tx"
    /\ work' = [work EXCEPT ![held[w]] = "claimed"]
    \* (Only "keepontask" needs to remember the task's shard.)
    /\ took' = IF Variant = "keepontask" THEN [took EXCEPT ![w] = ShardOf(held[w])] ELSE took
    /\ held' = [held EXCEPT ![w] = NoOne]
    /\ SetPC(w, "release")
    /\ UNCHANGED <<st, listening, wmail, hmail, armHolder, covered>> /\ UNCHANGED pvars

\* The shards w releases when it takes a task: every one ("keepontask":
\* the task's own).
Releases(w, s) == Variant # "keepontask" \/ s = took[w]

\* wake_release of one shard, before the task runs: a sentinel unlocks the
\* arm, then hands over; a covered worker unlocks the cover.
Release(w, s) ==
    /\ wpc[w] = "release" /\ HasKey(w, s) /\ Releases(w, s)
    /\ IF armHolder[s] = w
       THEN /\ armHolder' = [armHolder EXCEPT ![s] = NoOne] /\ UNCHANGED covered
            /\ SetSt(w, s, "handover")
       ELSE /\ covered' = [covered EXCEPT ![s] = @ \ {w}] /\ UNCHANGED armHolder
            /\ SetSt(w, s, "claim")
    /\ UNCHANGED <<wpc, listening, wmail, hmail, held, took, work>> /\ UNCHANGED pvars

\* Every shard released and handed over: the task runs. Afterwards every
\* released shard is claimed again.
GoBusy(w) ==
    /\ wpc[w] = "release"
    /\ \A s \in Shards : Releases(w, s) => ~HasKey(w, s) /\ st[w][s] # "handover"
    /\ SetPC(w, "busy")
    /\ st' = [st EXCEPT ![w] = [s \in Shards |-> IF Releases(w, s) THEN "claim" ELSE st[w][s]]]
    /\ UNCHANGED <<listening, wmail, hmail, armHolder, covered, held, took, work>>
    /\ UNCHANGED pvars

Finish(w) ==
    /\ wpc[w] = "busy"
    /\ SetPC(w, "idle")
    /\ UNCHANGED <<st, listening, wmail, hmail, armHolder, covered, held, took, work>>
    /\ UNCHANGED pvars

\* pg_try_advisory_lock on s's arm: fails while producers of s hold it
\* shared or another worker holds it. Taking it clears s's handover flag.
Arm(w, s) ==
    /\ OnShard(w, s, {"arm"}) /\ CallFree(w, s)
    /\ IF armHolder[s] = NoOne /\ s \notin shared
       THEN /\ armHolder' = [armHolder EXCEPT ![s] = w]
            /\ hmail' = [hmail EXCEPT ![w][s] = FALSE]
            /\ SetSt(w, s, "test")
       ELSE /\ UNCHANGED <<armHolder, hmail>>
            /\ SetSt(w, s, "cover")
    /\ UNCHANGED <<wpc, listening, wmail, covered, held, took, work>> /\ UNCHANGED pvars

\* The cover key, shared, before the probe. (It fails only during a
\* sentinel's momentary exclusive try, folded into HandOver.)
Cover(w, s) ==
    /\ OnShard(w, s, {"cover"})
    /\ covered' = [covered EXCEPT ![s] = @ \cup {w}]
    /\ SetSt(w, s, "probe")
    /\ UNCHANGED <<wpc, listening, wmail, hmail, armHolder, held, took, work>>
    /\ UNCHANGED pvars

\* The arm probed shared and unlocked at once. It fails while a sentinel
\* holds it: covered, test. Otherwise only producers hold it: drop the
\* cover, back off ("retry").
Probe(w, s) ==
    /\ OnShard(w, s, {"probe"})
    /\ IF armHolder[s] # NoOne
       THEN UNCHANGED covered /\ SetSt(w, s, "test")
       ELSE covered' = [covered EXCEPT ![s] = @ \ {w}] /\ SetSt(w, s, "retry")
    /\ UNCHANGED <<wpc, listening, wmail, hmail, armHolder, held, took, work>>
    /\ UNCHANGED pvars

\* The plain read, after a test that found nothing: committed ready rows of
\* s, locked or not. Some (a claim locks them): back off, keeping the key.
\* None: sleep on s.
Check(w, s) ==
    /\ OnShard(w, s, {"check"})
    /\ SetSt(w, s, IF Ready(s) # {} THEN "backoff" ELSE "sleep")
    /\ UNCHANGED <<wpc, listening, wmail, hmail, armHolder, covered, held, took, work>>
    /\ UNCHANGED pvars

\* A back-off's timer fires with nothing to read on s: "locked" tests again
\* with its key ("wake_check"); "retry" claims, then arms.
Retry(w, s) ==
    /\ OnShard(w, s, {"backoff", "retry"}) /\ ~HasMail(w, s)
    /\ st[w][s] = "backoff" => CallFree(w, s)
    /\ SetSt(w, s, IF st[w][s] = "backoff" THEN "test" ELSE "claim")
    /\ UNCHANGED <<wpc, listening, wmail, hmail, armHolder, covered, held, took, work>>
    /\ UNCHANGED pvars

\* A notification on s ends s's sleep or back-off: clear s's flags, release
\* s alone (a sentinel unlocks, then hands over; a covered worker unlocks
\* the cover), and claim s. The other shards keep their keys.
\* ("releaseall" releases and claims every shard.)
Wake(w, s) ==
    /\ OnShard(w, s, {"sleep", "backoff", "retry"}) /\ HasMail(w, s) /\ CallFree(w, s)
    /\ IF Variant = "releaseall"
       THEN /\ wmail' = [wmail EXCEPT ![w] = [t \in Shards |-> FALSE]]
            /\ hmail' = [hmail EXCEPT ![w] = [t \in Shards |-> FALSE]]
            /\ armHolder' = [t \in Shards |-> IF armHolder[t] = w THEN NoOne ELSE armHolder[t]]
            /\ covered' = [t \in Shards |-> covered[t] \ {w}]
            /\ st' = [st EXCEPT ![w] = [t \in Shards |->
                                          IF armHolder[t] = w THEN "handover" ELSE "claim"]]
       ELSE /\ wmail' = [wmail EXCEPT ![w][s] = FALSE]
            /\ hmail' = [hmail EXCEPT ![w][s] = FALSE]
            /\ armHolder' = [armHolder EXCEPT ![s] = IF @ = w THEN NoOne ELSE @]
            /\ covered' = [covered EXCEPT ![s] = @ \ {w}]
            /\ SetSt(w, s, IF armHolder[s] = w THEN "handover" ELSE "claim")
    /\ UNCHANGED <<wpc, listening, held, took, work>> /\ UNCHANGED pvars

\* Who keeps a handover on s: not its sender (the PID filter), and not a
\* session holding s's arm ("anyarmfilter": any shard's arm).
Keeps(v, w, s) ==
    /\ v # w /\ listening[v]
    /\ IF Variant = "anyarmfilter" THEN \A t \in Shards : armHolder[t] # v
                                   ELSE armHolder[s] # v

\* The sentinel has unlocked s's arm. It tries s's cover key exclusively
\* (unlocking it at once); that fails while covered workers hold it, and
\* then it sends NOTIFY with payload 'handover' on s. Then it claims s (or,
\* taking a task, goes on releasing).
HandOver(w, s) ==
    /\ wpc[w] \in {"idle", "release"} /\ st[w][s] = "handover"
    /\ hmail' = [v \in Workers |-> [t \in Shards |->
                   hmail[v][t] \/ (t = s /\ covered[s] # {} /\ Keeps(v, w, s))]]
    /\ SetSt(w, s, "claim")
    /\ UNCHANGED <<wpc, listening, wmail, armHolder, covered, held, took, work>>
    /\ UNCHANGED pvars

WorkerStep(w) == Listen(w) \/ CommitClaim(w) \/ GoBusy(w) \/ Finish(w)
ShardStep(w, s) ==
    \/ Claim(w, s) \/ Arm(w, s) \/ Cover(w, s) \/ Probe(w, s) \/ Check(w, s)
    \/ Retry(w, s) \/ Wake(w, s) \/ Release(w, s) \/ HandOver(w, s)

(* ---------------- producer p, of shard p ---------------- *)

\* BEGIN and the write that makes the item ready, not yet visible.
Write(p) ==
    /\ ppc[p] = "idle" /\ ptx[p] < MaxTx
    /\ ptx' = [ptx EXCEPT ![p] = @ + 1]
    /\ work' = [work EXCEPT ![<<p, ptx[p] + 1>>] = "pending"]
    /\ ppc' = [ppc EXCEPT ![p] = "written"]
    /\ UNCHANGED <<shared, pnotify, loudBusy>> /\ UNCHANGED wvars

\* pg_try_advisory_xact_lock_shared on p's shard's arm key, anywhere between
\* the write and the commit: it fails only while a sentinel holds the arm,
\* and then pg_notify; otherwise the shared lock is kept to the end.
Decide(p) ==
    /\ ppc[p] = "written"
    /\ IF armHolder[p] # NoOne
       THEN pnotify' = [pnotify EXCEPT ![p] = TRUE] /\ UNCHANGED shared
       ELSE shared' = shared \cup {p} /\ UNCHANGED pnotify
    /\ loudBusy' = (loudBusy \/ (pnotify'[p] /\ armHolder[p] = NoOne))
    /\ ppc' = [ppc EXCEPT ![p] = "decided"]
    /\ UNCHANGED <<ptx, work>> /\ UNCHANGED wvars

\* COMMIT: the item becomes visible, the notification reaches every session
\* whose LISTEN has committed, then the shared lock is released.
Commit(p) ==
    /\ ppc[p] = "decided"
    /\ work' = [work EXCEPT ![<<p, ptx[p]>>] = "ready"]
    /\ wmail' = IF pnotify[p]
                THEN [w \in Workers |-> [wmail[w] EXCEPT ![p] = @ \/ listening[w]]]
                ELSE wmail
    /\ shared' = shared \ {p}
    /\ pnotify' = [pnotify EXCEPT ![p] = FALSE]
    /\ ppc' = [ppc EXCEPT ![p] = IF ptx[p] < MaxTx THEN "idle" ELSE "done"]
    /\ UNCHANGED <<ptx, loudBusy>>
    /\ UNCHANGED <<wpc, st, listening, hmail, armHolder, covered, held, took>>

Producer(p) == Write(p) \/ Decide(p) \/ Commit(p)

\* The final states: every producer done, every worker asleep on every
\* shard with nothing to read. They may stutter; any other state without a
\* successor is a stall.
Quiet ==
    /\ \A p \in Producers : ppc[p] = "done"
    /\ \A w \in Workers : wpc[w] = "idle" /\ \A s \in Shards : st[w][s] = "sleep" /\ ~HasMail(w, s)
    /\ UNCHANGED vars

Next ==
    \/ \E w \in Workers : WorkerStep(w)
    \/ \E w \in Workers, s \in Shards : ShardStep(w, s)
    \/ \E p \in Producers : Producer(p)
    \/ Quiet

\* Fair per worker, per worker and shard (the SDK serves every shard's
\* flags and back-offs in turn), and per producer.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A w \in Workers : WF_vars(WorkerStep(w))
    /\ \A w \in Workers, s \in Shards : WF_vars(ShardStep(w, s))
    /\ \A p \in Producers : WF_vars(Producer(p))

(* ---------------- requirements, per shard ---------------- *)

\* w is asleep on s with nothing to read there, and free to claim.
Asleep(w, s) == wpc[w] = "idle" /\ st[w][s] = "sleep" /\ ~HasMail(w, s)

\* Steps on a shard after which the worker claims or tests it again before
\* it sleeps on it, or (handing over) wakes the shard's covered workers.
Active == Steps \ {"sleep"}

\* v will claim s's work, or wake those who can: v is starting; or free and
\* in an active step on s, or asleep on s with something to read; or it
\* hands s over (its arm unlocked, or still held while its claim commits
\* or it releases its shards).
Helps(v, s) ==
    \/ wpc[v] = "init"
    \/ wpc[v] = "idle" /\ (st[v][s] \in Active \/ HasMail(v, s))
    \/ wpc[v] = "release" /\ st[v][s] = "handover"
    \/ armHolder[s] = v /\ wpc[v] \in {"tx", "release"}

\* R1 per shard: while s has claimable work, a worker asleep on s with
\* nothing to read is allowed only while another worker is about to claim
\* s or to wake those who can. (Every worker can claim every item.)
NoLostWakeup ==
    \A s \in Shards : Claimable(s) # {} =>
        \A w \in Workers : Asleep(w, s) => \E v \in Workers : Helps(v, s)

\* Every committed item is eventually claimed.
ReadyIsClaimed == \A i \in Items : work[i] = "ready" ~> work[i] = "claimed"

\* Every sleeper and every worker backing off on a locked row holds a key
\* on that shard.
SleeperHoldsKey ==
    \A w \in Workers, s \in Shards : st[w][s] \in {"sleep", "backoff"} => HasKey(w, s)

\* No handover reaches the sentinel of its shard.
HandoverSkipsSentinel == \A s \in Shards : armHolder[s] # NoOne => ~hmail[armHolder[s]][s]

\* R2 per shard: no producer notifies while its shard has no sentinel.
BusyMeansSilent == ~loudBusy

\* R4 per shard: a sentinel is free and idle on its shard (testing,
\* checking, backing off or asleep), or its claim is committing and it is
\* about to release; never busy with a task.
ArmedMeansIdle ==
    \A s \in Shards : armHolder[s] # NoOne =>
        /\ wpc[armHolder[s]] \in {"idle", "tx", "release"}
        /\ st[armHolder[s]][s] \in {"test", "check", "backoff", "sleep"}

\* Nothing is left to do: no producer will write again, and nothing is ready.
Idle == (\A p \in Producers : ppc[p] = "done") /\ \A s \in Shards : Ready(s) = {}

\* A step that sends a NOTIFY: a producer's commit after pg_notify, or a
\* handover to covered workers.
Sends ==
    \/ \E p \in Producers : Commit(p) /\ pnotify[p]
    \/ \E w \in Workers, s \in Shards : HandOver(w, s) /\ covered[s] # {}

\* Once nothing is left to do, notifications eventually stop: no handover
\* on one shard answers another on the other forever.
Quiescence == <>[][Idle => ~Sends]_vars

(* ---------------- reachability witnesses ---------------- *)

\* A worker asleep as one shard's sentinel and covered on the other.
NeverCrossKeys ==
    ~\E w \in Workers, s, t \in Shards :
        armHolder[s] = w /\ w \in covered[t] /\ Asleep(w, s) /\ Asleep(w, t)

\* A worker that took a task hands a shard over to its covered workers.
NeverReleaseHandover ==
    ~\E w \in Workers, s \in Shards : wpc[w] = "release" /\ st[w][s] = "handover" /\ covered[s] # {}

\* A worker gets a handover on one shard while it is the other's sentinel
\* (the one "anyarmfilter" drops).
NeverHandoverWhileArmedElsewhere ==
    ~\E w \in Workers, s, t \in Shards : s # t /\ hmail[w][s] /\ armHolder[t] = w

=============================================================================
