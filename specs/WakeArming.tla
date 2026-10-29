----------------------------- MODULE WakeArming -----------------------------
(***************************************************************************)
(* Wake-ups by idle arming (E07): producers NOTIFY a shard only while one  *)
(* of its workers is armed. Protocol in SQL terms:                         *)
(* docs/design/wake-arming.md.                                             *)
(*                                                                         *)
(* One shard. The arm is an advisory lock: an armed worker (the sentinel)  *)
(* holds it exclusively at session level; a producer try-locks it shared,  *)
(* keeps the shared lock to its end when the try succeeds, and calls       *)
(* pg_notify when it fails. Locks are current state, outside MVCC.         *)
(*                                                                         *)
(*   worker   LISTEN, committed; claim until nothing; try to arm. Armed:   *)
(*            recheck (claim again); nothing: sleep; work: unlock, hand    *)
(*            over, process. Not armed: take the cover key shared, then    *)
(*            probe the arm shared; it fails while another worker is       *)
(*            armed: sleep covered; otherwise drop the cover, back off and *)
(*            claim again. On a notification: a sentinel unlocks first and *)
(*            hands over, a covered sleeper drops its cover; then claim.   *)
(*            Handing over: try the cover key exclusively; it fails while  *)
(*            covered sleepers hold it, and then NOTIFY wakes them.        *)
(*   producer BEGIN (a REPEATABLE READ or SERIALIZABLE snapshot is taken   *)
(*            here, and may predate the arm); write the ready row; decide  *)
(*            anywhere before COMMIT; COMMIT or ROLLBACK.                  *)
(*                                                                         *)
(* PostgreSQL as modelled:                                                 *)
(*  - a claim sees only work committed before its snapshot; a READ         *)
(*    COMMITTED claim takes its snapshot when its statement starts, so a   *)
(*    claim is one step, and a recheck is a step after the arm;            *)
(*  - NOTIFY is delivered at the notifier's commit, and only to sessions   *)
(*    whose LISTEN committed earlier;                                      *)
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
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Workers,    \* listener sessions serving the shard
    Producers,  \* producer sessions, one transaction at a time
    MaxTx,      \* transactions per producer, one ready item each
    NoOne,      \* model value: nobody holds the arm
    Iso,        \* producers' isolation: "rc", "rr" or "ser"
    Variant     \* "correct", or a broken variant (see the configs)

ASSUME MaxTx \in Nat \ {0} /\ NoOne \notin Workers
ASSUME Iso \in {"rc", "rr", "ser"}
ASSUME Variant \in {"correct", "snapshotread", "norecheck", "earlyarm", "nolock",
                    "producerexclusive", "producerwaits", "workerwaits",
                    "keeparmed", "recheckhandover", "coverlate"}

Items == Producers \X (1..MaxTx)

VARIABLES
    wpc,        \* worker w's next step
    listening,  \* w's LISTEN has committed
    inbox,      \* a notification was delivered to w and not yet consumed
    armHolder,  \* the worker holding the arm exclusively, or NoOne
    covered,    \* workers holding the cover key shared
    shared,     \* producers holding the arm shared, until they end
    work,       \* item -> "absent", "pending" (uncommitted), "ready",
                \*         "claimed" or "aborted"
    ppc,        \* producer p's next step
    ptx,        \* p's current transaction; its item is <<p, ptx[p]>>
    pnotify,    \* p's open transaction has called pg_notify
    psnap,      \* the arm state p's REPEATABLE READ snapshot shows
    loudBusy    \* history: a producer notified while no worker was armed

vars == <<wpc, listening, inbox, armHolder, covered, shared, work, ppc, ptx,
          pnotify, psnap, loudBusy>>
wvars == <<wpc, listening, inbox, armHolder, covered>>
pvars == <<shared, ppc, ptx, pnotify, psnap, loudBusy>>

TypeOK ==
    /\ wpc \in [Workers -> {"init", "claim", "busy", "arm", "cover", "probe",
                            "recheck", "handover", "disarm", "sleep",
                            "blocked"}]
    /\ covered \subseteq Workers
    /\ listening \in [Workers -> BOOLEAN]
    /\ inbox \in [Workers -> BOOLEAN]
    /\ armHolder \in Workers \cup {NoOne}
    /\ shared \subseteq Producers
    /\ work \in [Items -> {"absent", "pending", "ready", "claimed", "aborted"}]
    /\ ppc \in [Producers -> {"idle", "begun", "written", "blocked", "decided",
                              "done"}]
    /\ ptx \in [Producers -> 0..MaxTx]
    /\ pnotify \in [Producers -> BOOLEAN]
    /\ psnap \in [Producers -> BOOLEAN]
    /\ loudBusy \in BOOLEAN

Init ==
    /\ wpc = [w \in Workers |-> "init"]
    /\ listening = [w \in Workers |-> FALSE]
    /\ inbox = [w \in Workers |-> FALSE]
    /\ armHolder = NoOne
    /\ covered = {}
    /\ shared = {}
    /\ work = [i \in Items |-> "absent"]
    /\ ppc = [p \in Producers |-> "idle"]
    /\ ptx = [p \in Producers |-> 0]
    /\ pnotify = [p \in Producers |-> FALSE]
    /\ psnap = [p \in Producers |-> FALSE]
    /\ loudBusy = FALSE

Ready == {i \in Items : work[i] = "ready"}
SetPC(w, s) == wpc' = [wpc EXCEPT ![w] = s]

(* ---------------- worker w ---------------- *)

\* LISTEN in autocommit: in effect once this step is over. (In "earlyarm" it
\* takes effect at ListenCommit, which may fall after the arm.)
Listen(w) ==
    /\ wpc[w] = "init"
    /\ listening' = [listening EXCEPT ![w] = Variant # "earlyarm"]
    /\ SetPC(w, "claim")
    /\ UNCHANGED <<inbox, armHolder, covered, work>> /\ UNCHANGED pvars

ListenCommit(w) ==
    /\ Variant = "earlyarm"
    /\ wpc[w] # "init" /\ ~listening[w]
    /\ listening' = [listening EXCEPT ![w] = TRUE]
    /\ UNCHANGED <<wpc, inbox, armHolder, covered, work>> /\ UNCHANGED pvars

\* One claim statement (FOR UPDATE SKIP LOCKED): one item committed before
\* its snapshot, or nothing. (Only "keeparmed" claims while holding the arm,
\* and sleeps again on it when the claim finds nothing.)
Claim(w) ==
    /\ wpc[w] = "claim"
    /\ IF Ready # {}
       THEN \E i \in Ready : work' = [work EXCEPT ![i] = "claimed"] /\ SetPC(w, "busy")
       ELSE work' = work /\ SetPC(w, IF armHolder = w THEN "sleep" ELSE "arm")
    /\ UNCHANGED <<listening, inbox, armHolder, covered>> /\ UNCHANGED pvars

\* (Only "keeparmed" holds the arm here, and unlocks it now.)
Finish(w) ==
    /\ wpc[w] = "busy"
    /\ SetPC(w, "claim")
    /\ armHolder' = IF armHolder = w THEN NoOne ELSE armHolder
    /\ UNCHANGED <<listening, inbox, covered, work>> /\ UNCHANGED pvars

\* pg_try_advisory_lock on the arm key: exclusive, never waits. It fails
\* while producers hold the key shared or another worker holds the arm.
Arm(w) ==
    /\ wpc[w] \in {"arm", "blocked"}
    /\ IF armHolder = NoOne /\ shared = {}
       THEN armHolder' = w /\ SetPC(w, IF Variant = "norecheck" THEN "sleep" ELSE "recheck")
       ELSE armHolder' = armHolder
            /\ SetPC(w, IF Variant = "workerwaits" THEN "blocked" ELSE "cover")
    /\ UNCHANGED <<listening, inbox, covered, work>> /\ UNCHANGED pvars

\* After a failed arm, first pg_try_advisory_lock_shared on the cover key,
\* kept while sleeping covered. (It fails only during a sentinel's
\* momentary check, folded into HandOver; the worker would back off.)
\* "coverlate" probes the arm here instead, and takes the cover in Probe.
Cover(w) ==
    /\ wpc[w] = "cover"
    /\ IF Variant = "coverlate"
       THEN covered' = covered /\ SetPC(w, IF armHolder # NoOne THEN "probe" ELSE "claim")
       ELSE covered' = covered \cup {w} /\ SetPC(w, "probe")
    /\ UNCHANGED <<listening, inbox, armHolder, work>> /\ UNCHANGED pvars

\* Then pg_try_advisory_lock_shared on the arm key, unlocked at once when it
\* succeeds. (The model folds that momentary hold into this step: it can
\* only make another worker's arm fail, which then backs off like this one.)
\* It fails while another worker holds the arm: sleep covered. Otherwise
\* only producers hold the key: drop the cover, back off, claim again.
Probe(w) ==
    /\ wpc[w] = "probe"
    /\ CASE Variant = "coverlate" -> covered' = covered \cup {w} /\ SetPC(w, "sleep")
         [] armHolder # NoOne -> covered' = covered /\ SetPC(w, "sleep")
         [] OTHER -> covered' = covered \ {w} /\ SetPC(w, "claim")
    /\ UNCHANGED <<listening, inbox, armHolder, work>> /\ UNCHANGED pvars

\* A claim whose snapshot is taken after the arm returned. Work found:
\* unlock, then process it.
Recheck(w) ==
    /\ wpc[w] = "recheck"
    /\ IF Ready # {}
       THEN \E i \in Ready :
              /\ work' = [work EXCEPT ![i] = "claimed"]
              /\ armHolder' = NoOne
              /\ SetPC(w, "handover")
       ELSE work' = work /\ armHolder' = armHolder /\ SetPC(w, "sleep")
    /\ UNCHANGED <<listening, inbox, covered>> /\ UNCHANGED pvars

\* The sentinel has unlocked the arm key. It tries the cover key exclusively
\* (unlocking it at once); that fails while covered sleepers hold it, and
\* then one NOTIFY reaches every listening session (itself included), so
\* they wake and one of them arms. After a recheck that found work the
\* sentinel goes on to its task; after a notification, to its claim.
HandOver(w, from, to) ==
    /\ wpc[w] = from
    /\ inbox' = IF covered # {} /\ ~(Variant = "recheckhandover" /\ from = "disarm")
                THEN [v \in Workers |-> inbox[v] \/ listening[v]]
                ELSE inbox
    /\ SetPC(w, to)
    /\ UNCHANGED <<listening, armHolder, covered, work>> /\ UNCHANGED pvars

\* Woken by a notification: a sentinel unlocks first, then hands over; a
\* covered sleeper drops its cover and claims.
Wake(w) ==
    /\ wpc[w] = "sleep" /\ inbox[w]
    /\ inbox' = [inbox EXCEPT ![w] = FALSE]
    /\ CASE armHolder = w /\ Variant = "keeparmed" ->
              armHolder' = armHolder /\ covered' = covered /\ SetPC(w, "claim")
         [] armHolder = w ->
              armHolder' = NoOne /\ covered' = covered /\ SetPC(w, "disarm")
         [] OTHER ->
              armHolder' = armHolder /\ covered' = covered \ {w} /\ SetPC(w, "claim")
    /\ UNCHANGED <<listening, work>> /\ UNCHANGED pvars

Worker(w) ==
    \/ Listen(w) \/ ListenCommit(w) \/ Claim(w) \/ Finish(w) \/ Arm(w) \/ Cover(w)
    \/ Probe(w)
    \/ Recheck(w) \/ HandOver(w, "handover", "busy") \/ Wake(w)
    \/ HandOver(w, "disarm", "claim")

(* ---------------- producer p ---------------- *)

\* BEGIN. A REPEATABLE READ or SERIALIZABLE transaction takes its snapshot at
\* its first statement, here, and keeps it; psnap[p] is the arm state that
\* snapshot shows. READ COMMITTED takes a new snapshot for every statement.
Begin(p) ==
    /\ ppc[p] = "idle" /\ ptx[p] < MaxTx
    /\ ptx' = [ptx EXCEPT ![p] = @ + 1]
    /\ psnap' = [psnap EXCEPT ![p] = Iso # "rc" /\ armHolder # NoOne]
    /\ ppc' = [ppc EXCEPT ![p] = "begun"]
    /\ UNCHANGED <<shared, work, pnotify, loudBusy>> /\ UNCHANGED wvars

\* The write that makes the item ready, not yet visible to others. Any
\* number of other steps may fall between BEGIN and here, and between here
\* and COMMIT: a long application transaction.
Write(p) ==
    /\ ppc[p] = "begun"
    /\ work' = [work EXCEPT ![<<p, ptx[p]>>] = "pending"]
    /\ ppc' = [ppc EXCEPT ![p] = "written"]
    /\ UNCHANGED <<shared, ptx, pnotify, psnap, loudBusy>> /\ UNCHANGED wvars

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
    /\ UNCHANGED <<ptx, work, psnap>> /\ UNCHANGED wvars

\* "producerwaits": the producer waits for the shared lock while a worker
\* holds the arm; Decide then takes it once the arm is released.
Block(p) ==
    /\ Variant = "producerwaits"
    /\ ppc[p] = "written" /\ armHolder # NoOne
    /\ ppc' = [ppc EXCEPT ![p] = "blocked"]
    /\ UNCHANGED <<shared, ptx, work, pnotify, psnap, loudBusy>> /\ UNCHANGED wvars

EndTx(p) == ppc' = [ppc EXCEPT ![p] = IF ptx[p] < MaxTx THEN "idle" ELSE "done"]

\* COMMIT: the item becomes visible, the notification reaches every session
\* whose LISTEN has committed, then the shared lock is released.
Commit(p) ==
    /\ ppc[p] = "decided"
    /\ work' = [work EXCEPT ![<<p, ptx[p]>>] = "ready"]
    /\ inbox' = IF pnotify[p] THEN [w \in Workers |-> inbox[w] \/ listening[w]]
                              ELSE inbox
    /\ shared' = shared \ {p}
    /\ pnotify' = [pnotify EXCEPT ![p] = FALSE]
    /\ EndTx(p)
    /\ UNCHANGED <<ptx, psnap, loudBusy, wpc, listening, armHolder, covered>>

\* ROLLBACK, by the application or a SERIALIZABLE failure at COMMIT: no item,
\* no notification, no lock.
Abort(p) ==
    /\ ppc[p] \in {"begun", "written", "blocked", "decided"}
    /\ work' = [work EXCEPT ![<<p, ptx[p]>>] = "aborted"]
    /\ shared' = shared \ {p}
    /\ pnotify' = [pnotify EXCEPT ![p] = FALSE]
    /\ EndTx(p)
    /\ UNCHANGED <<ptx, psnap, loudBusy>> /\ UNCHANGED wvars

Producer(p) == Begin(p) \/ Write(p) \/ Decide(p) \/ Block(p) \/ Commit(p) \/ Abort(p)

\* The final states: every producer done, every worker asleep with nothing
\* to read. They may stutter; any other state without a successor is a stall.
Quiet ==
    /\ \A p \in Producers : ppc[p] = "done"
    /\ \A w \in Workers : wpc[w] = "sleep" /\ ~inbox[w]
    /\ UNCHANGED vars

Next == (\E w \in Workers : Worker(w)) \/ (\E p \in Producers : Producer(p)) \/ Quiet

Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A w \in Workers : WF_vars(Worker(w))
    /\ \A p \in Producers : WF_vars(Producer(p))

(* ---------------- requirements ---------------- *)

\* A worker in one of these steps claims again before it sleeps, or (handing
\* over) wakes the covered sleepers.
Active == {"init", "claim", "arm", "cover", "probe", "recheck", "handover",
           "disarm"}

\* Every sleeper holds a key: the arm, or the cover.
SleeperHoldsKey == \A w \in Workers : wpc[w] = "sleep" => armHolder = w \/ w \in covered

\* R1, no lost wake-up, as a state property: while claimable work is
\* committed, a worker asleep with no notification to read is allowed only
\* while another worker is about to claim (one busy with a task doesn't
\* count: idle capacity would sleep beside waiting work).
NoLostWakeup ==
    Ready # {} =>
        \A w \in Workers : wpc[w] = "sleep" /\ ~inbox[w] =>
            \E v \in Workers : wpc[v] \in Active

\* R1 as liveness: every committed item is eventually claimed.
ReadyIsClaimed == \A i \in Items : work[i] = "ready" ~> work[i] = "claimed"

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

\* R4, bounded notifications: the arm is held only while its worker is idle
\* (rechecking or asleep), and a notified sentinel unlocks in its next step,
\* so an armed period's notifications come from the producer transactions
\* that decide before that step, at most one each (PostgreSQL coalesces a
\* transaction's NOTIFYs per channel), plus at most one handover.
ArmedMeansIdle == armHolder # NoOne => wpc[armHolder] \in {"recheck", "sleep"}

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

=============================================================================
