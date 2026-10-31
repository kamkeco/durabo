---------------------------- MODULE VersionDrain ----------------------------
(***************************************************************************)
(* Draining a handler version (E11, docs/design/versioning.md section 2.6, *)
(* a design not built yet). An administrator's drain commits; enqueues of  *)
(* the drained version may be in flight under READ COMMITTED or REPEATABLE *)
(* READ, and may PREPARE TRANSACTION. drain_status runs the barrier        *)
(* ripresa.xact_barrier (E11 and E17's sealing share it) and then counts:  *)
(*   - the mark is the drain's own xid, recorded by the drain's transaction;*)
(*   - snapshots: no other backend's xmin at or before the mark;           *)
(*   - horizon: a new xid, assigned by a call whose transaction had none   *)
(*     when that step passed (pg_current_xact_id());                       *)
(*   - xids: no backend's xid older than the horizon (pg_stat_activity,    *)
(*     read first), then no prepared transaction's (pg_prepared_xacts);    *)
(*   - then a count from a fresh snapshot.                                 *)
(* Its "empty" report must be final although no enqueue takes a lock.      *)
(*                                                                         *)
(* What the model takes from PostgreSQL 15 to 18 (procarray.c, varsup.c,   *)
(* twophase.c), each action one atomic step:                               *)
(*   - xids come from a counter, nextXid (GetNewTransactionId under        *)
(*     XidGenLock, which publishes each xid in its backend's PGPROC before *)
(*     the next is assigned);                                              *)
(*   - a snapshot's xmax is latestCompletedXid + 1, not nextXid, and its   *)
(*     xmin the oldest running xid below that xmax, or else the xmax;      *)
(*   - a backend keeps the xmin of its oldest live snapshot: under READ    *)
(*     COMMITTED the enqueue call's own (one client statement, probe P1),  *)
(*     under REPEATABLE READ the transaction's, until it ends or prepares; *)
(*   - a producer's xid shows in its backend (bxid: pg_stat_activity's     *)
(*     backend_xid) from its insert until it commits, or until PREPARE,    *)
(*     which first adds the prepared transaction (MarkAsPrepared: the      *)
(*     gxact valid, the dummy PGPROC holding the xid: pg_prepared_xacts),  *)
(*     and then clears the backend's xid and xmin together                 *)
(*     (ProcArrayClearTransaction).                                        *)
(*                                                                         *)
(* Variant: "correct"; "NoSettle" (empty once the drain committed and the  *)
(* count is 0); "XminOnly" (settled once no backend's xmin is at or before *)
(* the mark); "XidAtMark" (settled once, besides that, no running xid,     *)
(* prepared ones included, is older than the mark: E17 P2's form);         *)
(* "SnapshotXmax" (the horizon is pg_snapshot_xmax(pg_current_snapshot()), *)
(* latestCompletedXid + 1: GPT-6 Astra's review of round 1, B1);           *)
(* "PreparedFirst" (the xid step reads pg_prepared_xacts before            *)
(* pg_stat_activity); "OwnXid" (the horizon is an xid the reporting call's *)
(* transaction already held before its snapshot step passed).             *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS RC, RR, CanPrepare, Variant

Producers == RC \cup RR
None == 0  \* xids start at 1

VARIABLES
  nextXid,   \* the next xid GetNewTransactionId assigns
  drain,     \* "none", "open" (its transaction runs as drainXid), "committed"
  drainXid,
  pc,        \* each producer's place in its one enqueue transaction
  xmin,      \* each producer backend's xmin, None while it holds no snapshot
  sawDrain,  \* REPEATABLE READ: whether the transaction's snapshot sees the drain
  xid,       \* each producer's xid, None until its insert
  bxid,      \* the xid its backend shows (pg_stat_activity's backend_xid)
  prepared,  \* xids of prepared transactions (pg_prepared_xacts)
  task,      \* its task of the drained version: "none", "uncommitted", "live", "finished"
  missed,    \* ghost: producers that inserted after the drain committed
  mark,      \* the drain's own xid, recorded with the drain
  ownXid,    \* "OwnXid" only: the xid the reporting call's transaction holds
  horizon,
  firstRead, \* the xid step's first read found nothing older than the horizon
  settled, empty,
  xmaxCase   \* ghost: the horizon was taken while a producer that missed the drain
             \* sat open with an xid at or above the snapshot's xmax (Astra's case)

vars == <<nextXid, drain, drainXid, pc, xmin, sawDrain, xid, bxid, prepared, task, missed,
          mark, ownXid, horizon, firstRead, settled, empty, xmaxCase>>
status == <<mark, ownXid, horizon, firstRead, settled, empty, xmaxCase>>

Min(S) == CHOOSE m \in S : \A s \in S : m <= s
Max(S) == CHOOSE m \in S : \A s \in S : m >= s

\* The xids in progress: producers' in their backends, prepared transactions',
\* the drain's while it is open, and in "OwnXid" the reporting call's until it
\* records its horizon and commits.
Running ==
  {bxid[p] : p \in {q \in Producers : bxid[q] # None}} \cup prepared
    \cup (IF drain = "open" THEN {drainXid} ELSE {})
    \cup (IF ownXid # None /\ horizon = None THEN {ownXid} ELSE {})

LatestCompleted ==
  LET done == (1..(nextXid - 1)) \ Running IN IF done = {} THEN 0 ELSE Max(done)
SnapXmax == LatestCompleted + 1
SnapXmin ==
  LET r == {x \in Running : x < SnapXmax} IN IF r = {} THEN SnapXmax ELSE Min(r)

TypeOK ==
  /\ nextXid \in Nat \ {0}
  /\ drain \in {"none", "open", "committed"}
  /\ drainXid \in Nat
  /\ pc \in [Producers -> {"idle", "begun", "incall", "checked", "inserted", "open",
                           "preparing", "prepared", "done", "refused"}]
  /\ xmin \in [Producers -> Nat]
  /\ sawDrain \in [Producers -> BOOLEAN]
  /\ xid \in [Producers -> Nat]
  /\ bxid \in [Producers -> Nat]
  /\ prepared \subseteq 1..nextXid
  /\ task \in [Producers -> {"none", "uncommitted", "live", "finished"}]
  /\ missed \subseteq Producers
  /\ mark \in Nat /\ ownXid \in Nat /\ horizon \in Nat
  /\ firstRead \in BOOLEAN /\ settled \in BOOLEAN /\ empty \in BOOLEAN
  /\ xmaxCase \in BOOLEAN

Init ==
  /\ nextXid = 1
  /\ drain = "none" /\ drainXid = None
  /\ pc = [p \in Producers |-> "idle"]
  /\ xmin = [p \in Producers |-> None]
  /\ sawDrain = [p \in Producers |-> FALSE]
  /\ xid = [p \in Producers |-> None]
  /\ bxid = [p \in Producers |-> None]
  /\ prepared = {}
  /\ task = [p \in Producers |-> "none"]
  /\ missed = {}
  /\ mark = None /\ ownXid = None /\ horizon = None
  /\ firstRead = FALSE /\ settled = FALSE /\ empty = FALSE
  /\ xmaxCase = FALSE

---------------------------------------------------------------------------
(* The administrator's drain: one transaction with an xid of its own, which*)
(* it records as the drain's mark (pg_current_xact_id()).                  *)

DrainBegin ==
  /\ drain = "none"
  /\ drain' = "open" /\ drainXid' = nextXid /\ nextXid' = nextXid + 1
  /\ UNCHANGED <<pc, xmin, sawDrain, xid, bxid, prepared, task, missed, status>>

DrainCommit ==
  /\ drain = "open"
  /\ drain' = "committed" /\ mark' = drainXid
  /\ UNCHANGED <<nextXid, drainXid, pc, xmin, sawDrain, xid, bxid, prepared, task, missed,
                 ownXid, horizon, firstRead, settled, empty, xmaxCase>>

---------------------------------------------------------------------------
(* A producer: one transaction making one enqueue call.                   *)

\* BEGIN, and under REPEATABLE READ the first statement's snapshot, which
\* every later statement reads and which keeps the backend's xmin.
Begin(p) ==
  /\ pc[p] = "idle"
  /\ pc' = [pc EXCEPT ![p] = "begun"]
  /\ IF p \in RR
       THEN /\ xmin' = [xmin EXCEPT ![p] = SnapXmin]
            /\ sawDrain' = [sawDrain EXCEPT ![p] = (drain = "committed")]
       ELSE UNCHANGED <<xmin, sawDrain>>
  /\ UNCHANGED <<nextXid, drain, drainXid, xid, bxid, prepared, task, missed, status>>

\* The call starts: under READ COMMITTED its statement's snapshot keeps the
\* backend's xmin for the whole call (probe P1).
CallStart(p) ==
  /\ pc[p] = "begun"
  /\ pc' = [pc EXCEPT ![p] = "incall"]
  /\ IF p \in RC THEN xmin' = [xmin EXCEPT ![p] = SnapXmin] ELSE UNCHANGED xmin
  /\ UNCHANGED <<nextXid, drain, drainXid, sawDrain, xid, bxid, prepared, task, missed, status>>

\* The drain check, an inner statement of the call: READ COMMITTED reads with
\* a fresh snapshot, REPEATABLE READ with the transaction's. RP004 rolls the
\* transaction back.
Check(p) ==
  /\ pc[p] = "incall"
  /\ LET sees == IF p \in RC THEN drain = "committed" ELSE sawDrain[p]
     IN IF sees
          THEN /\ pc' = [pc EXCEPT ![p] = "refused"]
               /\ xmin' = [xmin EXCEPT ![p] = None]
          ELSE /\ pc' = [pc EXCEPT ![p] = "checked"]
               /\ UNCHANGED xmin
  /\ UNCHANGED <<nextXid, drain, drainXid, sawDrain, xid, bxid, prepared, task, missed, status>>

\* The insert: the transaction's first write assigns its xid, published in
\* its backend's PGPROC before the next xid is assigned.
Insert(p) ==
  /\ pc[p] = "checked"
  /\ pc' = [pc EXCEPT ![p] = "inserted"]
  /\ xid' = [xid EXCEPT ![p] = nextXid]
  /\ bxid' = [bxid EXCEPT ![p] = nextXid]
  /\ nextXid' = nextXid + 1
  /\ task' = [task EXCEPT ![p] = "uncommitted"]
  /\ missed' = IF drain = "committed" THEN missed \cup {p} ELSE missed
  /\ UNCHANGED <<drain, drainXid, xmin, sawDrain, prepared, status>>

\* The call ends and the transaction stays open: READ COMMITTED holds no
\* snapshot between statements, REPEATABLE READ keeps the transaction's.
CallEnd(p) ==
  /\ pc[p] = "inserted"
  /\ pc' = [pc EXCEPT ![p] = "open"]
  /\ IF p \in RC THEN xmin' = [xmin EXCEPT ![p] = None] ELSE UNCHANGED xmin
  /\ UNCHANGED <<nextXid, drain, drainXid, sawDrain, xid, bxid, prepared, task, missed, status>>

\* PREPARE TRANSACTION, in PostgreSQL's order: MarkAsPrepared makes the
\* gxact valid and adds the dummy PGPROC holding the xid ...
PrepareAdd(p) ==
  /\ CanPrepare /\ pc[p] = "open"
  /\ pc' = [pc EXCEPT ![p] = "preparing"]
  /\ prepared' = prepared \cup {xid[p]}
  /\ UNCHANGED <<nextXid, drain, drainXid, xmin, sawDrain, xid, bxid, task, missed, status>>

\* ... and then ProcArrayClearTransaction clears the backend's xid and xmin.
PrepareClear(p) ==
  /\ pc[p] = "preparing"
  /\ pc' = [pc EXCEPT ![p] = "prepared"]
  /\ bxid' = [bxid EXCEPT ![p] = None]
  /\ xmin' = [xmin EXCEPT ![p] = None]
  /\ UNCHANGED <<nextXid, drain, drainXid, sawDrain, xid, prepared, task, missed, status>>

\* COMMIT, or COMMIT PREPARED: the task is live.
Commit(p) ==
  /\ pc[p] \in {"open", "prepared"}
  /\ pc' = [pc EXCEPT ![p] = "done"]
  /\ IF pc[p] = "open"
       THEN /\ bxid' = [bxid EXCEPT ![p] = None] /\ UNCHANGED prepared
       ELSE /\ prepared' = prepared \ {xid[p]} /\ UNCHANGED bxid
  /\ xmin' = [xmin EXCEPT ![p] = None]
  /\ task' = [task EXCEPT ![p] = "live"]
  /\ UNCHANGED <<nextXid, drain, drainXid, sawDrain, xid, missed, status>>

\* A worker of the old version finishes it.
Finish(p) ==
  /\ task[p] = "live"
  /\ task' = [task EXCEPT ![p] = "finished"]
  /\ UNCHANGED <<nextXid, drain, drainXid, pc, xmin, sawDrain, xid, bxid, prepared, missed, status>>

---------------------------------------------------------------------------
(* drain_status and its barrier. The reporting call's own backend isn't a  *)
(* producer: both of the barrier's reads leave it out (pid <>              *)
(* pg_backend_pid()), and it holds no xid when it starts.                  *)

NoXminAtOrBefore(m) == \A p \in Producers : xmin[p] = None \/ xmin[p] > m
NoXidBefore(m) == \A x \in Running : x >= m
BackendsClear(h) == \A p \in Producers : bxid[p] = None \/ bxid[p] >= h
PreparedClear(h) == \A x \in prepared : x >= h

\* "OwnXid" only: the reporting call's transaction takes an xid before its
\* snapshot step passes (it wrote, or locked a row, first).
TakeOwnXid ==
  /\ Variant = "OwnXid"
  /\ drain = "committed" /\ ownXid = None /\ horizon = None
  /\ ownXid' = nextXid /\ nextXid' = nextXid + 1
  /\ UNCHANGED <<drain, drainXid, pc, xmin, sawDrain, xid, bxid, prepared, task, missed,
                 mark, horizon, firstRead, settled, empty, xmaxCase>>

\* The snapshot step passes, and the call takes the horizon. Correct: a new
\* xid (pg_current_xact_id() in a transaction that had none), recorded and
\* committed with it, so it is never a producer's.
Horizon ==
  /\ Variant \in {"correct", "SnapshotXmax", "PreparedFirst", "OwnXid"}
  /\ mark # None /\ horizon = None /\ NoXminAtOrBefore(mark)
  /\ CASE Variant = "SnapshotXmax" ->
            horizon' = SnapXmax /\ UNCHANGED <<nextXid, ownXid>>
       [] Variant = "OwnXid" ->
            ownXid # None /\ horizon' = ownXid /\ UNCHANGED <<nextXid, ownXid>>
       [] OTHER ->
            horizon' = nextXid /\ nextXid' = nextXid + 1 /\ UNCHANGED ownXid
  /\ xmaxCase' = \E p \in missed : pc[p] = "open" /\ xid[p] >= SnapXmax
  /\ UNCHANGED <<drain, drainXid, pc, xmin, sawDrain, xid, bxid, prepared, task, missed,
                 mark, firstRead, settled, empty>>

FirstClear(h) == IF Variant = "PreparedFirst" THEN PreparedClear(h) ELSE BackendsClear(h)
SecondClear(h) == IF Variant = "PreparedFirst" THEN BackendsClear(h) ELSE PreparedClear(h)

\* The xid step's two reads, with anything between them: pg_stat_activity
\* (after pg_stat_clear_snapshot()), then pg_prepared_xacts.
XidsFirst ==
  /\ horizon # None /\ ~settled /\ ~firstRead /\ FirstClear(horizon)
  /\ firstRead' = TRUE
  /\ UNCHANGED <<nextXid, drain, drainXid, pc, xmin, sawDrain, xid, bxid, prepared, task, missed,
                 mark, ownXid, horizon, settled, empty, xmaxCase>>

\* The second read settles, or the call ends and the next starts over.
XidsSecond ==
  /\ firstRead /\ ~settled
  /\ IF SecondClear(horizon)
       THEN settled' = TRUE /\ UNCHANGED firstRead
       ELSE firstRead' = FALSE /\ UNCHANGED settled
  /\ UNCHANGED <<nextXid, drain, drainXid, pc, xmin, sawDrain, xid, bxid, prepared, task, missed,
                 mark, ownXid, horizon, empty, xmaxCase>>

\* The broken forms of round 1's review, each settling on its own condition.
SettleBroken ==
  /\ Variant \in {"NoSettle", "XminOnly", "XidAtMark"}
  /\ ~settled
  /\ CASE Variant = "XminOnly"  -> mark # None /\ NoXminAtOrBefore(mark)
       [] Variant = "XidAtMark" -> mark # None /\ NoXminAtOrBefore(mark) /\ NoXidBefore(mark)
       [] Variant = "NoSettle"  -> drain = "committed"
  /\ settled' = TRUE
  /\ UNCHANGED <<nextXid, drain, drainXid, pc, xmin, sawDrain, xid, bxid, prepared, task, missed,
                 mark, ownXid, horizon, firstRead, empty, xmaxCase>>

\* The report: settled, and a later statement's fresh snapshot finds no live
\* task of the version.
ReportEmpty ==
  /\ settled /\ ~empty
  /\ \A p \in Producers : task[p] # "live"
  /\ empty' = TRUE
  /\ UNCHANGED <<nextXid, drain, drainXid, pc, xmin, sawDrain, xid, bxid, prepared, task, missed,
                 mark, ownXid, horizon, firstRead, settled, xmaxCase>>

---------------------------------------------------------------------------

\* The end: every producer done or refused, its task finished, the report made.
Terminated ==
  /\ drain = "committed" /\ empty
  /\ \A p \in Producers : pc[p] \in {"done", "refused"} /\ task[p] # "live"

Next ==
  \/ DrainBegin \/ DrainCommit
  \/ \E p \in Producers :
       \/ Begin(p) \/ CallStart(p) \/ Check(p) \/ Insert(p) \/ CallEnd(p)
       \/ PrepareAdd(p) \/ PrepareClear(p) \/ Commit(p) \/ Finish(p)
  \/ TakeOwnXid \/ Horizon \/ XidsFirst \/ XidsSecond \/ SettleBroken \/ ReportEmpty
  \/ (Terminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* Once the report said empty, the drained version has no live task, and no
\* uncommitted one that could become live later.
EmptyIsFinal == empty => \A p \in Producers : task[p] \in {"none", "finished"}

\* The horizon is above every xid of a producer that missed the drain.
HorizonAboveMissed ==
  horizon # None /\ Variant = "correct" => \A p \in missed : xid[p] < horizon

\* Witnesses: the correct configuration must reach each of these.
NeverEmpty == ~empty
NeverRefused == \A p \in Producers : pc[p] # "refused"
NeverMissedThenEmpty == ~(empty /\ missed # {})
NeverMissedRR == missed \cap RR = {}
NeverMissedPrepared == \A p \in missed : pc[p] # "prepared"
\* GPT-6 Astra's case: an idle producer that missed the drain, its xid at or
\* above the snapshot's xmax when the horizon is taken. The correct protocol
\* reaches it and still holds EmptyIsFinal.
NeverXmaxCase == ~xmaxCase
=============================================================================
