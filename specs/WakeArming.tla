----------------------------- MODULE WakeArming -----------------------------
(***************************************************************************)
(* Wake-ups by idle arming (E07): producers NOTIFY a shard only while one  *)
(* of its workers is armed. Protocol in SQL terms:                         *)
(* docs/design/wake-arming.md.                                             *)
(*                                                                         *)
(* One shard. The arm is an advisory lock: an armed worker holds it        *)
(* exclusively at session level; a producer try-locks it shared, keeps the *)
(* shared lock to its commit when the try succeeds, and calls pg_notify    *)
(* when it fails. Locks are current state, outside MVCC.                   *)
(*                                                                         *)
(*   worker   LISTEN, committed; claim until nothing; arm; recheck (claim  *)
(*            again); sleep; on a notification unlock first, then claim    *)
(*   producer write the ready row; decide (try the shared lock, or notify) *)
(*            anywhere before COMMIT; COMMIT or ROLLBACK                   *)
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
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Workers,    \* listener sessions serving the shard
    Producers,  \* producer sessions, one transaction at a time
    MaxTx,      \* transactions per producer, one ready item each
    NoOne       \* model value: nobody holds the arm

ASSUME MaxTx \in Nat \ {0} /\ NoOne \notin Workers

Items == Producers \X (1..MaxTx)

VARIABLES
    wpc,        \* worker w's next step
    listening,  \* w's LISTEN has committed
    inbox,      \* a notification was delivered to w and not yet consumed
    armHolder,  \* the worker holding the arm exclusively, or NoOne
    shared,     \* producers holding the arm shared, until they end
    work,       \* item -> "absent", "pending" (uncommitted), "ready",
                \*         "claimed" or "aborted"
    ppc,        \* producer p's next step
    ptx,        \* p's current transaction; its item is <<p, ptx[p]>>
    pnotify,    \* p's open transaction has called pg_notify
    loudBusy    \* history: a producer notified while no worker was armed

vars == <<wpc, listening, inbox, armHolder, shared, work, ppc, ptx, pnotify,
          loudBusy>>
wvars == <<wpc, listening, inbox, armHolder>>
pvars == <<shared, ppc, ptx, pnotify, loudBusy>>

TypeOK ==
    /\ wpc \in [Workers -> {"init", "claim", "busy", "arm", "recheck", "sleep"}]
    /\ listening \in [Workers -> BOOLEAN]
    /\ inbox \in [Workers -> BOOLEAN]
    /\ armHolder \in Workers \cup {NoOne}
    /\ shared \subseteq Producers
    /\ work \in [Items -> {"absent", "pending", "ready", "claimed", "aborted"}]
    /\ ppc \in [Producers -> {"idle", "written", "decided", "done"}]
    /\ ptx \in [Producers -> 0..MaxTx]
    /\ pnotify \in [Producers -> BOOLEAN]
    /\ loudBusy \in BOOLEAN

Init ==
    /\ wpc = [w \in Workers |-> "init"]
    /\ listening = [w \in Workers |-> FALSE]
    /\ inbox = [w \in Workers |-> FALSE]
    /\ armHolder = NoOne
    /\ shared = {}
    /\ work = [i \in Items |-> "absent"]
    /\ ppc = [p \in Producers |-> "idle"]
    /\ ptx = [p \in Producers |-> 0]
    /\ pnotify = [p \in Producers |-> FALSE]
    /\ loudBusy = FALSE

Ready == {i \in Items : work[i] = "ready"}
SetPC(w, s) == wpc' = [wpc EXCEPT ![w] = s]

(* ---------------- worker w ---------------- *)

\* LISTEN in autocommit: in effect once this step is over.
Listen(w) ==
    /\ wpc[w] = "init"
    /\ listening' = [listening EXCEPT ![w] = TRUE]
    /\ SetPC(w, "claim")
    /\ UNCHANGED <<inbox, armHolder, work>> /\ UNCHANGED pvars

\* One claim statement (FOR UPDATE SKIP LOCKED): one item committed before
\* its snapshot, or nothing.
Claim(w) ==
    /\ wpc[w] = "claim"
    /\ IF Ready # {}
       THEN \E i \in Ready : work' = [work EXCEPT ![i] = "claimed"] /\ SetPC(w, "busy")
       ELSE work' = work /\ SetPC(w, "arm")
    /\ UNCHANGED <<listening, inbox, armHolder>> /\ UNCHANGED pvars

Finish(w) ==
    /\ wpc[w] = "busy"
    /\ SetPC(w, "claim")
    /\ UNCHANGED <<listening, inbox, armHolder, work>> /\ UNCHANGED pvars

\* pg_try_advisory_lock: exclusive, never waits. It fails while producers
\* hold the key shared: back off, then claim again.
Arm(w) ==
    /\ wpc[w] = "arm"
    /\ IF armHolder = NoOne /\ shared = {}
       THEN armHolder' = w /\ SetPC(w, "recheck")
       ELSE armHolder' = armHolder /\ SetPC(w, "claim")
    /\ UNCHANGED <<listening, inbox, work>> /\ UNCHANGED pvars

\* A claim whose snapshot is taken after the arm returned. Work found:
\* unlock, then process it.
Recheck(w) ==
    /\ wpc[w] = "recheck"
    /\ IF Ready # {}
       THEN \E i \in Ready :
              /\ work' = [work EXCEPT ![i] = "claimed"]
              /\ armHolder' = NoOne
              /\ SetPC(w, "busy")
       ELSE work' = work /\ armHolder' = armHolder /\ SetPC(w, "sleep")
    /\ UNCHANGED <<listening, inbox>> /\ UNCHANGED pvars

\* Woken by a notification: unlock first, then claim.
Wake(w) ==
    /\ wpc[w] = "sleep" /\ inbox[w]
    /\ inbox' = [inbox EXCEPT ![w] = FALSE]
    /\ armHolder' = IF armHolder = w THEN NoOne ELSE armHolder
    /\ SetPC(w, "claim")
    /\ UNCHANGED <<listening, work>> /\ UNCHANGED pvars

Worker(w) == Listen(w) \/ Claim(w) \/ Finish(w) \/ Arm(w) \/ Recheck(w) \/ Wake(w)

(* ---------------- producer p ---------------- *)

\* BEGIN and the write that makes an item ready, not yet visible to others.
Write(p) ==
    /\ ppc[p] = "idle" /\ ptx[p] < MaxTx
    /\ ptx' = [ptx EXCEPT ![p] = @ + 1]
    /\ work' = [work EXCEPT ![<<p, ptx[p] + 1>>] = "pending"]
    /\ ppc' = [ppc EXCEPT ![p] = "written"]
    /\ UNCHANGED <<shared, pnotify, loudBusy>> /\ UNCHANGED wvars

\* pg_try_advisory_xact_lock_shared fails only while a worker holds the key
\* exclusively: then pg_notify. Otherwise the shared lock is kept to the end.
\* The step falls anywhere between the write and the commit, so it covers
\* the immediate trigger and the deferred constraint trigger alike.
Decide(p) ==
    /\ ppc[p] = "written"
    /\ IF armHolder # NoOne
       THEN pnotify' = [pnotify EXCEPT ![p] = TRUE] /\ shared' = shared
       ELSE pnotify' = pnotify /\ shared' = shared \cup {p}
    /\ loudBusy' = (loudBusy \/ (pnotify'[p] /\ armHolder = NoOne))
    /\ ppc' = [ppc EXCEPT ![p] = "decided"]
    /\ UNCHANGED <<ptx, work>> /\ UNCHANGED wvars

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
    /\ UNCHANGED <<ptx, loudBusy, wpc, listening, armHolder>>

\* ROLLBACK: no item, no notification, no lock.
Abort(p) ==
    /\ ppc[p] \in {"written", "decided"}
    /\ work' = [work EXCEPT ![<<p, ptx[p]>>] = "aborted"]
    /\ shared' = shared \ {p}
    /\ pnotify' = [pnotify EXCEPT ![p] = FALSE]
    /\ EndTx(p)
    /\ UNCHANGED <<ptx, loudBusy>> /\ UNCHANGED wvars

Producer(p) == Write(p) \/ Decide(p) \/ Commit(p) \/ Abort(p)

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

\* R1, no lost wake-up, as a state property: while claimable work is
\* committed, some worker is awake or has a notification to read.
NoLostWakeup == Ready # {} => \E w \in Workers : wpc[w] # "sleep" \/ inbox[w]

\* R1 as liveness: every committed item is eventually claimed.
ReadyIsClaimed == \A i \in Items : work[i] = "ready" ~> work[i] = "claimed"

\* R2, a busy system sends nothing: no producer notifies while no worker is
\* armed.
BusyMeansSilent == ~loudBusy

=============================================================================
