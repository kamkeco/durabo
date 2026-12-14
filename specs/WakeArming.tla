----------------------------- MODULE WakeArming -----------------------------
(***************************************************************************)
(* Wake-ups by idle arming (E07): producers NOTIFY a shard only while one  *)
(* of its workers is armed. Protocol in SQL terms:                         *)
(* .ael/wake.k, invariant.armed_recheck.                                   *)
(*                                                                         *)
(* One shard. The arm is an advisory lock: an armed worker (the sentinel)  *)
(* holds it exclusively at session level; a producer try-locks it shared,  *)
(* keeps the shared lock to its end when the try succeeds, and calls       *)
(* pg_notify when it fails. Locks are current state, outside MVCC.         *)
(*                                                                         *)
(*   worker   LISTEN, committed; claim until nothing; take a key: the arm, *)
(*            or else the cover key shared and then a shared probe of the  *)
(*            arm, which fails while another worker is armed (covered);    *)
(*            if the probe succeeds, only producers hold the arm: drop the *)
(*            cover, back off and claim again. With a key: recheck (claim  *)
(*            again); work: release the key (a sentinel unlocks, then      *)
(*            hands over), process; nothing: check committed state without *)
(*            locking; nothing there either: sleep; ready rows that open   *)
(*            transactions lock: back off, keeping the key, and recheck.   *)
(*            Claims, rechecks and checks see only what this worker can    *)
(*            claim (Split: two kinds of work). On a producer's            *)
(*            notification: a sentinel unlocks first and hands over, a     *)
(*            covered sleeper drops its cover; then claim. Handing over:   *)
(*            try the cover key exclusively; it fails while covered        *)
(*            sleepers hold it, and then a NOTIFY with payload 'handover'  *)
(*            wakes them. The SDK drops a notification its own session     *)
(*            sent (the sender's PID), and a handover while it holds the   *)
(*            arm; a covered sleeper wakes on either kind.                 *)
(*   producer BEGIN (a REPEATABLE READ or SERIALIZABLE snapshot is taken   *)
(*            here, and may predate the arm); write the ready row; decide  *)
(*            anywhere before COMMIT; COMMIT or ROLLBACK.                  *)
(*   locker   an ordinary transaction that changes a ready row (a          *)
(*            cancellation, an admin change): its UPDATE locks the row to  *)
(*            its end. COMMIT leaves the item unclaimable; ROLLBACK leaves *)
(*            it claimable again, and notifies nobody.                     *)
(*                                                                         *)
(* PostgreSQL as modelled:                                                 *)
(*  - a claim (FOR NO KEY UPDATE SKIP LOCKED) sees only work committed     *)
(*    before its snapshot and skips rows other transactions lock; it locks *)
(*    the row it takes until its own transaction commits or rolls back     *)
(*    (MaxAborts bounds the rollbacks). A READ COMMITTED claim takes its   *)
(*    snapshot when its statement starts, so a claim statement is one      *)
(*    step, and a recheck is a step after the arm;                         *)
(*  - a plain read sees the committed version of every row, locked or not; *)
(*  - NOTIFY is delivered at the notifier's commit, and only to sessions   *)
(*    whose LISTEN committed earlier, the sender's own included;           *)
(*  - COMMIT makes the rows visible before it releases the locks: one      *)
(*    step;                                                                *)
(*  - the safety poll is left out, so no lost wake-up hides behind it.     *)
(*                                                                         *)
(* Broken variants (Variant), each caught by TLC, with the property:       *)
(*   "snapshotread" the arm kept in a row, which the producer reads        *)
(*                  through its snapshot, taking the shared lock anyway:   *)
(*                  stale under REPEATABLE READ (NoLostWakeup)             *)
(*   "norecheck"    the worker sleeps as soon as it is armed, without      *)
(*                  claiming again (NoLostWakeup)                          *)
(*   "earlyarm"     the worker's LISTEN commits at any later point, after  *)
(*                  its arm and recheck if so (NoLostWakeup)               *)
(*   "nolock"       the producer looks at the arm and keeps nothing, so a  *)
(*                  worker can arm between its decision and its commit     *)
(*                  (NoLostWakeup)                                         *)
(*   "producerexclusive" producers try the arm key exclusively, collide    *)
(*                  with each other and notify (BusyMeansSilent)           *)
(*   "producerwaits" producers wait for the shared lock                    *)
(*                  (pg_advisory_xact_lock_shared) while a worker is armed *)
(*                  (NoCrossWait)                                          *)
(*   "workerwaits"  workers wait for the arm (pg_advisory_lock) while      *)
(*                  producers hold it shared (NoCrossWait)                 *)
(*   "keeparmed"    a woken sentinel keeps the arm while it claims and     *)
(*                  works, and unlocks after its task (ArmedMeansIdle)     *)
(*   "recheckhandover" the sentinel hands over only when its recheck      *)
(*                  found work, not after a notification (NoLostWakeup)    *)
(*   "coverlate"    a worker probes the arm first and takes the cover key  *)
(*                  after, so a sentinel may check before it (NoLostWakeup)*)
(*   "skiplocked"   the protocol before the check: the worker sleeps when  *)
(*                  its SKIP LOCKED recheck returns nothing, so the        *)
(*                  rollback of a lock it skipped leaves work behind it    *)
(*                  (NoLostWakeup, on the reviewer's schedule)             *)
(*   "nocoverrecheck" a covered worker sleeps without a recheck, missing   *)
(*                  work the sentinel can't claim (NoLostWakeup, Split)    *)
(*   "ownhandover"  the protocol before the filters: a session acts on its *)
(*                  own handover as on a producer's notification, so two   *)
(*                  workers hand over forever with nothing to do           *)
(*                  (Quiescence)                                           *)
(*   "pidonly"      the PID filter alone: a handover still wakes a         *)
(*                  sentinel, so with three workers the one that armed     *)
(*                  while another handed over hands over in its turn,      *)
(*                  forever (Quiescence)                                   *)
(*   "laterelease"  as "claimfirst", but the handler starts as the claim   *)
(*                  commits, before the release has run (ArmedMeansIdle)   *)
(*                                                                         *)
(* The wake-up's order, also correct (Variant): "correct" releases the     *)
(* woken worker's key (a sentinel unlocks, then hands over), then claims;  *)
(*   "claimfirst"   the woken worker claims first, keeping its key, and    *)
(*                  releases once the claim has answered, whatever it      *)
(*                  took; a task's handler starts after the release        *)
(*   "parallel"     it sends the release and the claim at once, on the     *)
(*                  listener and on the pool, so their steps interleave in *)
(*                  any order; the handler starts once both have answered  *)
(* After a claim that took nothing, both release, then arm (wake_arm's     *)
(* recheck is the next claim).                                             *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Workers,    \* listener sessions serving the shard
    Producers,  \* producer sessions, one transaction at a time
    MaxTx,      \* transactions per producer, one ready item each
    Lockers,    \* sessions with one transaction each that changes a ready row
    MaxAborts,  \* claim transactions that may roll back, in all
    Split,      \* two kinds of work, served by different workers (CanClaim)
    NoOne,      \* model value: no session, no item
    Iso,        \* producers' isolation: "rc", "rr" or "ser"
    Variant     \* "correct", or a broken variant (see the configs)

ASSUME MaxTx \in Nat \ {0} /\ MaxAborts \in Nat /\ NoOne \notin Workers \cup Lockers
ASSUME Split \in BOOLEAN
ASSUME Iso \in {"rc", "rr", "ser"}
ASSUME Variant \in {"correct", "snapshotread", "norecheck", "earlyarm", "nolock",
                    "producerexclusive", "producerwaits", "workerwaits",
                    "keeparmed", "recheckhandover", "coverlate", "skiplocked",
                    "nocoverrecheck", "ownhandover", "pidonly", "laterelease",
                    "claimfirst", "parallel"}

Items == Producers \X (1..MaxTx)

VARIABLES
    wpc,        \* worker w's next step
    listening,  \* w's LISTEN has committed
    wmail,      \* a producer's notification was delivered to w, not yet read
    hmail,      \* another worker's handover was delivered to w while w did
                \* not hold the arm, not yet read
    armHolder,  \* the worker holding the arm exclusively, or NoOne
    covered,    \* workers holding the cover key shared
    held,       \* the item w's open claim transaction has locked, or NoOne
    aborts,     \* claim transactions rolled back so far
    waited,     \* history: workers that backed off on a locked row, and have
                \* neither woken nor claimed anything since
    lpc,        \* locker l: "idle", "locked", then "committed" or "rolledback"
    ltarget,    \* the item l's transaction changes, or NoOne
    shared,     \* producers holding the arm shared, until they end
    work,       \* item -> "absent", "pending" (uncommitted), "ready",
                \*         "claimed", "gone" (a locker committed) or "aborted"
    ppc,        \* producer p's next step
    ptx,        \* p's current transaction; its item is <<p, ptx[p]>>
    pnotify,    \* p's open transaction has called pg_notify
    psnap,      \* the arm state p's REPEATABLE READ snapshot shows
    loudBusy    \* history: a producer notified while no worker was armed

vars == <<wpc, listening, wmail, hmail, armHolder, covered, held, aborts, waited,
          lpc, ltarget, shared, work, ppc, ptx, pnotify, psnap, loudBusy>>
wvars == <<wpc, listening, wmail, hmail, armHolder, covered, held, aborts, waited>>
mail == <<wmail, hmail>>
lvars == <<lpc, ltarget>>
pvars == <<shared, ppc, ptx, pnotify, psnap, loudBusy>>

TypeOK ==
    /\ wpc \in [Workers -> {"init", "claim", "tx", "busy", "arm", "cover",
                            "probe", "recheck", "check", "backoff", "handover",
                            "disarm", "sleep", "blocked", "pclaim", "ptx",
                            "pclaimed", "pempty", "uclaim", "utx", "lbusy"}]
    /\ covered \subseteq Workers
    /\ listening \in [Workers -> BOOLEAN]
    /\ wmail \in [Workers -> BOOLEAN]
    /\ hmail \in [Workers -> BOOLEAN]
    /\ armHolder \in Workers \cup {NoOne}
    /\ held \in [Workers -> Items \cup {NoOne}]
    /\ aborts \in 0..MaxAborts
    /\ waited \subseteq Workers
    /\ lpc \in [Lockers -> {"idle", "locked", "committed", "rolledback"}]
    /\ ltarget \in [Lockers -> Items \cup {NoOne}]
    /\ shared \subseteq Producers
    /\ work \in [Items -> {"absent", "pending", "ready", "claimed", "gone",
                           "aborted"}]
    /\ ppc \in [Producers -> {"idle", "begun", "written", "blocked", "decided",
                              "done"}]
    /\ ptx \in [Producers -> 0..MaxTx]
    /\ pnotify \in [Producers -> BOOLEAN]
    /\ psnap \in [Producers -> BOOLEAN]
    /\ loudBusy \in BOOLEAN

Init ==
    /\ wpc = [w \in Workers |-> "init"]
    /\ listening = [w \in Workers |-> FALSE]
    /\ wmail = [w \in Workers |-> FALSE]
    /\ hmail = [w \in Workers |-> FALSE]
    /\ armHolder = NoOne
    /\ covered = {}
    /\ held = [w \in Workers |-> NoOne]
    /\ aborts = 0
    /\ waited = {}
    /\ lpc = [l \in Lockers |-> "idle"]
    /\ ltarget = [l \in Lockers |-> NoOne]
    /\ shared = {}
    /\ work = [i \in Items |-> "absent"]
    /\ ppc = [p \in Producers |-> "idle"]
    /\ ptx = [p \in Producers |-> 0]
    /\ pnotify = [p \in Producers |-> FALSE]
    /\ psnap = [p \in Producers |-> FALSE]
    /\ loudBusy = FALSE

\* Committed ready: what a plain read finds, whether or not the row is locked.
Ready == {i \in Items : work[i] = "ready"}
\* Rows that open transactions lock, other than their producers' (nobody else
\* sees a row before its producer commits): a claim's, or a locker's.
Locked(i) == \/ \E w \in Workers : held[w] = i
             \/ \E l \in Lockers : lpc[l] = "locked" /\ ltarget[l] = i
\* What a claim can take.
Claimable == {i \in Ready : ~Locked(i)}
\* Which items w's claims can take: all of them; or, with Split, the shard
\* holds two kinds of work (two queues hashed to one shard, or old and new
\* handler versions during a deploy), and one worker serves the items of the
\* producers' odd transactions, the others those of the even ones.
First == CHOOSE w \in Workers : TRUE
CanClaim(w, i) == ~Split \/ ((w = First) = (i[2] % 2 = 1))
ClaimableBy(w) == {i \in Claimable : CanClaim(w, i)}
ReadyFor(w) == {i \in Ready : CanClaim(w, i)}
SetPC(w, s) == wpc' = [wpc EXCEPT ![w] = s]
\* w has a notification to act on.
HasMail(w) == wmail[w] \/ hmail[w]
\* A woken worker claims before its release, or beside it.
ClaimFirst == Variant \in {"claimfirst", "parallel", "laterelease"}

(* ---------------- worker w ---------------- *)

\* LISTEN in autocommit: in effect once this step is over. (In "earlyarm" it
\* takes effect at ListenCommit, which may fall after the arm.)
Listen(w) ==
    /\ wpc[w] = "init"
    /\ listening' = [listening EXCEPT ![w] = Variant # "earlyarm"]
    /\ SetPC(w, "claim")
    /\ UNCHANGED <<mail, armHolder, covered, held, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

ListenCommit(w) ==
    /\ Variant = "earlyarm"
    /\ wpc[w] # "init" /\ ~listening[w]
    /\ listening' = [listening EXCEPT ![w] = TRUE]
    /\ UNCHANGED <<wpc, mail, armHolder, covered, held, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* One claim statement, FOR NO KEY UPDATE SKIP LOCKED: it locks one item
\* committed before its snapshot that no other transaction locks, for its own
\* transaction to commit or roll back; or it returns nothing. Nothing,
\* without a key: try to arm. Nothing, with a key (the recheck, a statement
\* that starts after the key was taken): check. ("skiplocked" sleeps.)
Claim(w) ==
    /\ wpc[w] \in {"claim", "recheck"}
    /\ IF ClaimableBy(w) # {}
       THEN \E i \in ClaimableBy(w) : held' = [held EXCEPT ![w] = i] /\ SetPC(w, "tx")
       ELSE /\ held' = held
            /\ SetPC(w, CASE wpc[w] = "claim" -> "arm"
                          [] Variant = "skiplocked" -> "sleep"
                          [] OTHER -> "check")
    /\ UNCHANGED <<listening, mail, armHolder, covered, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* The claim's transaction commits: the item is the worker's. After a
\* recheck the worker releases its key before it processes the item: a
\* sentinel unlocks the arm, then hands over; a covered worker unlocks the
\* cover. ("keeparmed" keeps the arm through its task.)
CommitClaim(w) ==
    /\ wpc[w] = "tx"
    /\ work' = [work EXCEPT ![held[w]] = "claimed"]
    /\ held' = [held EXCEPT ![w] = NoOne]
    /\ waited' = waited \ {w}
    /\ covered' = covered \ {w}
    /\ IF armHolder = w /\ Variant # "keeparmed"
       THEN armHolder' = NoOne /\ SetPC(w, "handover")
       ELSE armHolder' = armHolder /\ SetPC(w, "busy")
    /\ UNCHANGED <<listening, mail, aborts>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* Or it rolls back (an error, a lost connection): the item is as it was,
\* claimable again, and nobody is notified. The worker claims again
\* (rechecks, if it holds a key).
AbortClaim(w) ==
    /\ wpc[w] = "tx" /\ aborts < MaxAborts
    /\ held' = [held EXCEPT ![w] = NoOne]
    /\ aborts' = aborts + 1
    /\ SetPC(w, IF armHolder = w \/ w \in covered THEN "recheck" ELSE "claim")
    /\ UNCHANGED <<listening, mail, armHolder, covered, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* (Only "keeparmed" holds the arm here, and unlocks it now.)
Finish(w) ==
    /\ wpc[w] = "busy"
    /\ SetPC(w, "claim")
    /\ armHolder' = IF armHolder = w THEN NoOne ELSE armHolder
    /\ UNCHANGED <<listening, mail, covered, held, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* pg_try_advisory_lock on the arm key: exclusive, never waits. It fails
\* while producers hold the key shared or another worker holds the arm.
Arm(w) ==
    /\ wpc[w] \in {"arm", "blocked"}
    /\ IF armHolder = NoOne /\ shared = {}
       THEN /\ armHolder' = w
            /\ SetPC(w, IF Variant = "norecheck" THEN "sleep" ELSE "recheck")
            \* the SDK forgets the shard's handovers: the arm is its own now
            /\ hmail' = [hmail EXCEPT ![w] = FALSE]
       ELSE /\ armHolder' = armHolder /\ hmail' = hmail
            /\ SetPC(w, IF Variant = "workerwaits" THEN "blocked" ELSE "cover")
    /\ UNCHANGED <<listening, wmail, covered, held, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* After a failed arm, first pg_try_advisory_lock_shared on the cover key,
\* kept while sleeping covered. (It fails only during a sentinel's
\* momentary check, folded into HandOver; the worker would back off.)
\* "coverlate" probes the arm here instead, and takes the cover in Probe.
Cover(w) ==
    /\ wpc[w] = "cover"
    /\ IF Variant = "coverlate"
       THEN covered' = covered /\ SetPC(w, IF armHolder # NoOne THEN "probe" ELSE "claim")
       ELSE covered' = covered \cup {w} /\ SetPC(w, "probe")
    /\ UNCHANGED <<listening, mail, armHolder, held, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* Then pg_try_advisory_lock_shared on the arm key, unlocked at once when it
\* succeeds. (The model folds that momentary hold into this step: it can
\* only make another worker's arm fail, which then backs off like this one.)
\* It fails while another worker holds the arm: covered, recheck (the
\* sentinel's recheck sees only what the sentinel can claim; "nocoverrecheck"
\* sleeps at once). Otherwise only producers hold the key: drop the cover,
\* back off, claim again.
Probe(w) ==
    /\ wpc[w] = "probe"
    /\ CASE Variant = "coverlate" -> covered' = covered \cup {w} /\ SetPC(w, "recheck")
         [] armHolder # NoOne ->
              covered' = covered
              /\ SetPC(w, IF Variant = "nocoverrecheck" THEN "sleep" ELSE "recheck")
         [] OTHER -> covered' = covered \ {w} /\ SetPC(w, "claim")
    /\ UNCHANGED <<listening, mail, armHolder, held, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* The check, after a recheck that returned nothing: a plain read of
\* committed state, in a statement of its own, finds the rows whose committed
\* version is ready, locked or not, among those w can claim. None: sleep.
\* Some (open transactions lock them, or did at the recheck): back off,
\* keeping the key.
Check(w) ==
    /\ wpc[w] = "check"
    /\ IF ReadyFor(w) # {}
       THEN SetPC(w, "backoff") /\ waited' = waited \cup {w}
       ELSE SetPC(w, "sleep") /\ waited' = waited
    /\ UNCHANGED <<listening, mail, armHolder, covered, held, aborts, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* The back-off's timer (10 ms, doubling up to 1 s) fires: recheck, with
\* the key still held. A notification ends the back-off first (Wake).
Retry(w) ==
    /\ wpc[w] = "backoff" /\ ~HasMail(w)
    /\ SetPC(w, "recheck")
    /\ UNCHANGED <<listening, mail, armHolder, covered, held, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* The sentinel has unlocked the arm key. It tries the cover key exclusively
\* (unlocking it at once); that fails while covered sleepers hold it, and
\* then it sends NOTIFY with payload 'handover', so they wake and one of them
\* arms. PostgreSQL delivers it to every listening session, the sender's own
\* included. The SDK drops one its own session sent (the notification's
\* sender PID: libpq be_pid, node-postgres processId, psycopg Notify.pid),
\* and a handover while it holds the arm, since the arm is taken again,
\* which is all a handover asks for. After a recheck that found work the
\* sentinel goes on to its task; after a notification, to its claim.
\* ("ownhandover" has neither filter and takes a handover for work;
\* "pidonly" filters the PID only.)
Sending(from) == covered # {} /\ ~(Variant = "recheckhandover" /\ from = "disarm")

HandOver(w, from, to) ==
    /\ wpc[w] = from
    /\ LET gets == {v \in Workers : Sending(from) /\ listening[v]}
       IN CASE Variant = "ownhandover" ->
                 /\ wmail' = [v \in Workers |-> wmail[v] \/ v \in gets]
                 /\ hmail' = hmail
            [] Variant = "pidonly" ->
                 /\ wmail' = [v \in Workers |-> wmail[v] \/ (v \in gets /\ v # w)]
                 /\ hmail' = hmail
            [] OTHER ->
                 /\ wmail' = wmail
                 /\ hmail' = [v \in Workers |->
                                hmail[v] \/ (v \in gets /\ v # w /\ armHolder # v)]
    /\ SetPC(w, to)
    /\ UNCHANGED <<listening, armHolder, covered, held, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* Woken by a notification, asleep or backing off: a sentinel unlocks first,
\* then hands over; a covered sleeper drops its cover; then claim.
\* ("keeparmed" keeps the arm, so its next claim is a recheck. The claim-first
\* orders keep the key and claim: WokenClaim.)
Wake(w) ==
    /\ wpc[w] \in {"sleep", "backoff"} /\ HasMail(w)
    /\ wmail' = [wmail EXCEPT ![w] = FALSE]
    /\ hmail' = [hmail EXCEPT ![w] = FALSE]
    /\ waited' = waited \ {w}
    /\ CASE ClaimFirst ->
              armHolder' = armHolder /\ covered' = covered /\ SetPC(w, "pclaim")
         [] armHolder = w /\ Variant = "keeparmed" ->
              armHolder' = armHolder /\ covered' = covered /\ SetPC(w, "recheck")
         [] armHolder = w ->
              armHolder' = NoOne /\ covered' = covered /\ SetPC(w, "disarm")
         [] OTHER ->
              armHolder' = armHolder /\ covered' = covered \ {w} /\ SetPC(w, "claim")
    /\ UNCHANGED <<listening, held, aborts, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* The claim-first orders. The woken worker's claim statement, its key still
\* held and its release still to come ("pclaim"), or, in "parallel", its arm
\* already unlocked and its handover not yet sent ("uclaim"). An item: its
\* transaction is open ("ptx", "utx"). Nothing: release, then arm ("pempty";
\* "disarm" once unlocked).
WokenClaim(w) ==
    /\ wpc[w] \in {"pclaim", "uclaim"}
    /\ IF ClaimableBy(w) # {}
       THEN \E i \in ClaimableBy(w) :
              held' = [held EXCEPT ![w] = i]
              /\ SetPC(w, IF wpc[w] = "pclaim" THEN "ptx" ELSE "utx")
       ELSE held' = held /\ SetPC(w, IF wpc[w] = "pclaim" THEN "pempty" ELSE "disarm")
    /\ UNCHANGED <<listening, mail, armHolder, covered, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* The woken claim commits: the item is the worker's, and its handler starts
\* once the release has run: "pclaimed" waits for it, "utx" only for its
\* handover ("handover"). "laterelease" starts the handler at once ("lbusy").
WokenCommit(w) ==
    /\ wpc[w] \in {"ptx", "utx"}
    /\ work' = [work EXCEPT ![held[w]] = "claimed"]
    /\ held' = [held EXCEPT ![w] = NoOne]
    /\ waited' = waited \ {w}
    /\ SetPC(w, CASE wpc[w] = "utx" -> "handover"
                  [] Variant = "laterelease" -> "lbusy"
                  [] OTHER -> "pclaimed")
    /\ UNCHANGED <<listening, mail, armHolder, covered, aborts>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* Or it rolls back: claim again; the release is where it was.
WokenAbort(w) ==
    /\ wpc[w] \in {"ptx", "utx"} /\ aborts < MaxAborts
    /\ held' = [held EXCEPT ![w] = NoOne]
    /\ aborts' = aborts + 1
    /\ SetPC(w, IF wpc[w] = "ptx" THEN "pclaim" ELSE "uclaim")
    /\ UNCHANGED <<listening, mail, armHolder, covered, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* The woken worker's wake_release runs: a sentinel unlocks the arm, and its
\* handover follows (HandOver); a covered worker unlocks the cover. It runs
\* once the claim has answered ("claimfirst"), at any point of the claim
\* ("parallel"), or once the handler has started ("laterelease"); after a
\* claim that took nothing in every order.
ReleaseFrom ==
    CASE Variant = "parallel" -> {"pclaim", "ptx", "pclaimed", "pempty"}
      [] Variant = "laterelease" -> {"pempty", "lbusy"}
      [] OTHER -> {"pclaimed", "pempty"}
Unlocked == [pclaim |-> "uclaim", ptx |-> "utx", pclaimed |-> "handover",
             pempty |-> "disarm", lbusy |-> "handover"]
Uncovered == [pclaim |-> "claim", ptx |-> "tx", pclaimed |-> "busy",
              pempty |-> "arm", lbusy |-> "busy"]

Release(w) ==
    /\ ClaimFirst /\ wpc[w] \in ReleaseFrom
    /\ IF armHolder = w
       THEN armHolder' = NoOne /\ covered' = covered /\ SetPC(w, Unlocked[wpc[w]])
       ELSE armHolder' = armHolder /\ covered' = covered \ {w}
            /\ SetPC(w, Uncovered[wpc[w]])
    /\ UNCHANGED <<listening, mail, held, aborts, waited, work>>
    /\ UNCHANGED lvars /\ UNCHANGED pvars

\* The handovers, from where to where: after a task's claim; after a
\* notification (in the claim-first orders, after a claim that took nothing,
\* and then to the arm); and "parallel"'s, with the woken claim still to
\* answer.
HandOvers == {<<"handover", "busy">>, <<"disarm", IF ClaimFirst THEN "arm" ELSE "claim">>,
              <<"uclaim", "claim">>, <<"utx", "tx">>}

Worker(w) ==
    \/ Listen(w) \/ ListenCommit(w) \/ Claim(w) \/ CommitClaim(w)
    \/ AbortClaim(w) \/ Finish(w) \/ Arm(w) \/ Cover(w) \/ Probe(w) \/ Check(w)
    \/ Retry(w) \/ Wake(w)
    \/ WokenClaim(w) \/ WokenCommit(w) \/ WokenAbort(w) \/ Release(w)
    \/ \E h \in HandOvers : HandOver(w, h[1], h[2])

(* ---------------- locker l ---------------- *)

\* Its UPDATE locks a committed ready row (it would wait while another
\* transaction locks it) and keeps the lock to the end of its transaction.
Lock(l) ==
    /\ lpc[l] = "idle"
    /\ \E i \in Claimable : ltarget' = [ltarget EXCEPT ![l] = i]
    /\ lpc' = [lpc EXCEPT ![l] = "locked"]
    /\ UNCHANGED work /\ UNCHANGED wvars /\ UNCHANGED pvars

\* COMMIT: the item is no longer claimable (cancelled, or any other state).
LockCommit(l) ==
    /\ lpc[l] = "locked"
    /\ work' = [work EXCEPT ![ltarget[l]] = "gone"]
    /\ lpc' = [lpc EXCEPT ![l] = "committed"]
    /\ UNCHANGED ltarget /\ UNCHANGED wvars /\ UNCHANGED pvars

\* ROLLBACK: the row is ready again as committed before, and nothing
\* notifies anyone. (A commit that leaves the row ready, such as a priority
\* change, fires no wake trigger either: it is the same case.)
LockAbort(l) ==
    /\ lpc[l] = "locked"
    /\ lpc' = [lpc EXCEPT ![l] = "rolledback"]
    /\ UNCHANGED <<ltarget, work>> /\ UNCHANGED wvars /\ UNCHANGED pvars

LockEnd(l) == LockCommit(l) \/ LockAbort(l)
Locker(l) == Lock(l) \/ LockEnd(l)

(* ---------------- producer p ---------------- *)

\* BEGIN. A REPEATABLE READ or SERIALIZABLE transaction takes its snapshot at
\* its first statement, here, and keeps it; psnap[p] is the arm state that
\* snapshot shows. READ COMMITTED takes a new snapshot for every statement.
Begin(p) ==
    /\ ppc[p] = "idle" /\ ptx[p] < MaxTx
    /\ ptx' = [ptx EXCEPT ![p] = @ + 1]
    /\ psnap' = [psnap EXCEPT ![p] = Iso # "rc" /\ armHolder # NoOne]
    /\ ppc' = [ppc EXCEPT ![p] = "begun"]
    /\ UNCHANGED <<shared, work, pnotify, loudBusy>> /\ UNCHANGED wvars /\ UNCHANGED lvars

\* The write that makes the item ready, not yet visible to others. Any
\* number of other steps may fall between BEGIN and here, and between here
\* and COMMIT: a long application transaction.
Write(p) ==
    /\ ppc[p] = "begun"
    /\ work' = [work EXCEPT ![<<p, ptx[p]>>] = "pending"]
    /\ ppc' = [ppc EXCEPT ![p] = "written"]
    /\ UNCHANGED <<shared, ptx, pnotify, psnap, loudBusy>> /\ UNCHANGED wvars
    /\ UNCHANGED lvars

\* pg_try_advisory_xact_lock_shared fails only while a worker holds the key
\* exclusively: then pg_notify. Otherwise the shared lock is kept to the end.
\* The step falls anywhere between the write and the commit, so it covers
\* the immediate trigger and the deferred constraint trigger alike.
Decide(p) ==
    /\ ppc[p] \in {"written", "blocked"}
    /\ Variant = "producerwaits" => armHolder = NoOne
    /\ CASE Variant = "snapshotread" ->
              \* the arm row: READ COMMITTED reads it as now committed, the
              \* others as of their snapshot
              /\ pnotify' = [pnotify EXCEPT ![p] =
                               IF Iso = "rc" THEN armHolder # NoOne ELSE psnap[p]]
              /\ shared' = shared \cup {p}
         [] Variant = "nolock" ->
              \* a momentary look at the arm: nothing kept to the commit
              /\ pnotify' = [pnotify EXCEPT ![p] = armHolder # NoOne]
              /\ shared' = shared
         [] Variant = "producerexclusive" ->
              \* pg_try_advisory_xact_lock fails while anyone else holds it
              IF armHolder = NoOne /\ shared = {}
              THEN pnotify' = pnotify /\ shared' = shared \cup {p}
              ELSE pnotify' = [pnotify EXCEPT ![p] = TRUE] /\ shared' = shared
         [] OTHER ->
              IF armHolder # NoOne
              THEN pnotify' = [pnotify EXCEPT ![p] = TRUE] /\ shared' = shared
              ELSE pnotify' = pnotify /\ shared' = shared \cup {p}
    /\ loudBusy' = (loudBusy \/ (pnotify'[p] /\ armHolder = NoOne))
    /\ ppc' = [ppc EXCEPT ![p] = "decided"]
    /\ UNCHANGED <<ptx, work, psnap>> /\ UNCHANGED wvars /\ UNCHANGED lvars

\* "producerwaits": the producer waits for the shared lock while a worker
\* holds the arm; Decide then takes it once the arm is released.
Block(p) ==
    /\ Variant = "producerwaits"
    /\ ppc[p] = "written" /\ armHolder # NoOne
    /\ ppc' = [ppc EXCEPT ![p] = "blocked"]
    /\ UNCHANGED <<shared, ptx, work, pnotify, psnap, loudBusy>> /\ UNCHANGED wvars
    /\ UNCHANGED lvars

EndTx(p) == ppc' = [ppc EXCEPT ![p] = IF ptx[p] < MaxTx THEN "idle" ELSE "done"]

\* COMMIT: the item becomes visible, the notification reaches every session
\* whose LISTEN has committed, then the shared lock is released.
Commit(p) ==
    /\ ppc[p] = "decided"
    /\ work' = [work EXCEPT ![<<p, ptx[p]>>] = "ready"]
    /\ wmail' = IF pnotify[p] THEN [w \in Workers |-> wmail[w] \/ listening[w]]
                              ELSE wmail
    /\ shared' = shared \ {p}
    /\ pnotify' = [pnotify EXCEPT ![p] = FALSE]
    /\ EndTx(p)
    /\ UNCHANGED <<ptx, psnap, loudBusy, wpc, listening, hmail, armHolder, covered,
                   held, aborts, waited>>
    /\ UNCHANGED lvars

\* ROLLBACK, by the application or a SERIALIZABLE failure at COMMIT: no item,
\* no notification, no lock.
Abort(p) ==
    /\ ppc[p] \in {"begun", "written", "blocked", "decided"}
    /\ work' = [work EXCEPT ![<<p, ptx[p]>>] = "aborted"]
    /\ shared' = shared \ {p}
    /\ pnotify' = [pnotify EXCEPT ![p] = FALSE]
    /\ EndTx(p)
    /\ UNCHANGED <<ptx, psnap, loudBusy>> /\ UNCHANGED wvars /\ UNCHANGED lvars

Producer(p) == Begin(p) \/ Write(p) \/ Decide(p) \/ Block(p) \/ Commit(p) \/ Abort(p)

\* The final states: every producer done, no locker inside its transaction,
\* every worker asleep with nothing to read. They may stutter; any other
\* state without a successor is a stall.
Quiet ==
    /\ \A p \in Producers : ppc[p] = "done"
    /\ \A l \in Lockers : lpc[l] # "locked"
    /\ \A w \in Workers : wpc[w] = "sleep" /\ ~HasMail(w)
    /\ UNCHANGED vars

Next ==
    \/ \E w \in Workers : Worker(w)
    \/ \E p \in Producers : Producer(p)
    \/ \E l \in Lockers : Locker(l)
    \/ Quiet

\* A locker that has locked a row ends its transaction (PostgreSQL ends a
\* dead session's); nothing makes it start one.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A w \in Workers : WF_vars(Worker(w))
    /\ \A p \in Producers : WF_vars(Producer(p))
    /\ \A l \in Lockers : WF_vars(LockEnd(l))

\* The variant "skiplocked" is checked on the reviewer's schedule only: work
\* arrives through a notification to an armed worker, which reads it before
\* the rollback. (A config's CONSTRAINT: TLC explores no state beyond one
\* where a producer decided without notifying.)
ReviewerSchedule == \A p \in Producers : ppc[p] = "decided" => pnotify[p]

(* ---------------- requirements ---------------- *)

\* A worker in one of these steps claims again before it sleeps, or (handing
\* over) wakes the covered sleepers.
Active == {"init", "claim", "arm", "cover", "probe", "recheck", "check",
           "backoff", "handover", "disarm", "pclaim", "uclaim", "pempty"}

\* v will claim i, or wake those who can: v can claim i and is in an active
\* step or asleep with a notification to read; or v gives up the arm, so the
\* covered sleepers wake (it is handing over, its recheck holds an item, it
\* has a notification to read, or, woken, it claims before its release).
Helps(v, i) ==
    \/ CanClaim(v, i) /\ (wpc[v] \in Active \/ (wpc[v] = "sleep" /\ HasMail(v)))
    \/ wpc[v] \in {"handover", "disarm", "uclaim", "utx"}
    \/ armHolder = v /\ (\/ wpc[v] \in {"tx", "pclaim", "ptx", "pclaimed", "pempty"}
                         \/ wpc[v] \in {"sleep", "backoff"} /\ HasMail(v))

\* Every sleeper holds a key, the arm or the cover, and so does a worker
\* backing off.
SleeperHoldsKey ==
    \A w \in Workers : wpc[w] \in {"sleep", "backoff"} => armHolder = w \/ w \in covered

\* R1, no lost wake-up, as a state property: while an item is claimable, a
\* worker that could claim it, asleep with no notification to read, is
\* allowed only while another worker is about to claim it or to wake those
\* who can (one busy with a task doesn't count: idle capacity would sleep
\* beside waiting work). A row that a transaction locks counts once the lock
\* is gone: a rollback frees it and notifies nobody.
NoLostWakeup ==
    \A i \in Claimable : \A w \in Workers :
        CanClaim(w, i) /\ wpc[w] = "sleep" /\ ~HasMail(w) => \E v \in Workers : Helps(v, i)

\* R1 as liveness: every committed item is eventually claimed, or changed by
\* a locker's commit.
ReadyIsClaimed == \A i \in Items : work[i] = "ready" ~> work[i] \in {"claimed", "gone"}

\* R2, a busy system sends nothing: no producer notifies while no worker is
\* armed.
BusyMeansSilent == ~loudBusy

\* R3, nobody waits on the other side: no producer waits for a lock while a
\* worker holds the arm, and no worker waits for one while producers hold
\* it. Every lock call of the protocol is a try, so the "blocked" steps are
\* never reached; the variants that wait reach them.
NoCrossWait ==
    /\ \A p \in Producers : ppc[p] = "blocked" => armHolder = NoOne
    /\ \A w \in Workers : wpc[w] = "blocked" => shared = {}

\* R4, bounded notifications: the arm is held only while its worker runs no
\* handler (rechecking, checking, backing off, asleep, or claiming before
\* its release, in the claim-first orders), and a notified sentinel unlocks
\* at its next sleep or back-off, or once its claim has answered, a few steps
\* on, so an armed period's notifications come from the producer
\* transactions that decide before then, at most one each (PostgreSQL
\* coalesces a transaction's NOTIFYs per channel), plus at most one handover.
ArmedMeansIdle ==
    armHolder # NoOne => wpc[armHolder] \in {"recheck", "tx", "check", "backoff", "sleep",
                                             "pclaim", "ptx", "pclaimed", "pempty"}

\* A handover never reaches a sentinel: it would wake it, and its own
\* handover would wake the next one ("pidonly").
HandoverSkipsSentinel == armHolder # NoOne => ~hmail[armHolder]

\* Nothing is left to do: no producer will write again, and no row is ready,
\* locked or not, so nothing can become claimable again.
Idle == (\A p \in Producers : ppc[p] = "done") /\ Ready = {}

\* A step that sends a NOTIFY: a producer's commit after pg_notify, or a
\* handover.
Sends ==
    \/ \E p \in Producers : Commit(p) /\ pnotify[p]
    \/ \E w \in Workers, h \in HandOvers : HandOver(w, h[1], h[2]) /\ Sending(h[1])

\* Quiescence: once nothing is left to do, notifications eventually stop;
\* no handover answers another forever. (Idle, once true, stays true, so this
\* is [](Idle => <>[][~Sends]_vars), in the form TLC checks.)
Quiescence == <>[][Idle => ~Sends]_vars

(* ---------------- reachability witnesses ---------------- *)
(* scripts/check-tla.sh checks each alone on a correct config and expects  *)
(* it violated: the model reaches the situation it names.                  *)

\* A worker asleep on the arm.
NeverArmedSleep == ~\E w \in Workers : wpc[w] = "sleep" /\ armHolder = w

\* A sentinel woken by a producer's notification.
NeverWoken == \A w \in Workers : wpc[w] # "disarm"

\* A busy period: a producer decided, without notifying, while a worker works.
NeverBusySilent ==
    ~\E p \in Producers : ppc[p] = "decided" /\ ~pnotify[p] /\ \E w \in Workers : wpc[w] = "busy"

\* A worker's arm refused because producers hold the key: it will back off.
NeverArmRefused ==
    ~\E w \in Workers : wpc[w] = "cover" /\ shared # {} /\ armHolder = NoOne

\* A producer whose snapshot predates the arm notified anyway.
NeverNotifiedPastSnapshot ==
    ~\E p \in Producers : ppc[p] = "decided" /\ pnotify[p] /\ ~psnap[p] /\ Iso # "rc"

\* A covered sleeper.
NeverCovered == ~\E w \in Workers : wpc[w] = "sleep" /\ w \in covered

\* A sentinel about to hand over to covered sleepers.
NeverHandedOver == ~\E w \in Workers : wpc[w] \in {"handover", "disarm"} /\ covered # {}

\* A worker that backed off on a locked row, then slept when the lock's
\* transaction had committed: the check found nothing.
NeverSleepAfterLockCommit ==
    ~\E w \in waited, l \in Lockers : wpc[w] = "sleep" /\ lpc[l] = "committed"

\* A worker that backed off on a locked row claims it once the lock's
\* transaction has rolled back.
NeverClaimAfterRollback ==
    ~\E w \in waited, l \in Lockers : lpc[l] = "rolledback" /\ held[w] = ltarget[l]

\* A sentinel about to hand over to covered sleepers after another worker
\* has armed: that one drops the handover, the covered sleepers take it.
NeverHandOverToArmed ==
    ~\E w \in Workers : wpc[w] \in {"handover", "disarm"} /\ covered # {}
                        /\ armHolder # NoOne

\* A covered worker's recheck takes an item the sentinel can't claim.
NeverCoveredRecheckFound ==
    ~\E w \in covered : wpc[w] = "tx" /\ armHolder # NoOne /\ ~CanClaim(armHolder, held[w])

\* A covered worker backing off on a locked row.
NeverCoveredBackoff == ~\E w \in covered : wpc[w] = "backoff"

\* A woken sentinel has claimed its task and still holds the arm: its
\* release comes after the claim ("claimfirst", "parallel").
NeverClaimedArmed == ~\E w \in Workers : wpc[w] = "pclaimed" /\ armHolder = w

\* A woken sentinel's release has unlocked the arm before its claim answered
\* ("parallel").
NeverReleasedFirst == \A w \in Workers : wpc[w] \notin {"uclaim", "utx"}

=============================================================================
