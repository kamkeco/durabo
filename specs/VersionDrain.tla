---------------------------- MODULE VersionDrain ----------------------------
(***************************************************************************)
(* Draining a handler version (E11, docs/design/versioning.md section 2.6, *)
(* a design not built yet). An administrator's drain commits; enqueues of  *)
(* the drained version may be in flight under READ COMMITTED or REPEATABLE *)
(* READ, and may PREPARE TRANSACTION. drain_status runs the barrier        *)
(* ripresa.xact_barrier (E11 and E17's sealing share it) and then counts:  *)
(*   - the mark is the drain's own xid, recorded by the drain's transaction;*)
(*   - snapshots: pg_stat_activity finds no other backend's xmin at or     *)
(*     before the mark, reading the backends one at a time;                *)
(*   - horizon: a new xid, assigned by a call whose transaction had none   *)
(*     when that step passed (pg_current_xact_id());                       *)
(*   - xids: no backend's xid older than the horizon (pg_stat_activity,    *)
(*     read first), then no prepared transaction's (pg_prepared_xacts);    *)
(*   - then a count from a fresh snapshot.                                 *)
(* Its "empty" report must be final although no enqueue takes a lock.      *)
(*                                                                         *)
(* Round 3 (GPT-6 Astra's B5): pg_stat_activity reads one backend at a     *)
(* time (pgstat_read_current_status, ProcNumberGetTransactionIds for each),*)
(* and a REPEATABLE READ transaction can import a running transaction's    *)
(* snapshot (SET TRANSACTION SNAPSHOT) into a backend the scan has passed, *)
(* the exporter ending before the scan reaches it. So a REPEATABLE READ or *)
(* SERIALIZABLE enqueue reads the drain signal: a sequence every drain     *)
(* advances before it commits, under drain_ack's row lock, read with       *)
(* pg_sequence_last_value after the enqueue's xid is assigned and compared *)
(* with drain_ack, the value committed drains wrote, as the snapshot sees  *)
(* it; 40001 when they differ. READ COMMITTED enqueues don't read it.      *)
(*                                                                         *)
(* What the model takes from PostgreSQL 15 to 18 (procarray.c, varsup.c,   *)
(* twophase.c, backend_status.c, snapmgr.c), each action one atomic step:  *)
(*   - xids come from a counter, nextXid (GetNewTransactionId under        *)
(*     XidGenLock, which publishes each xid in its backend's PGPROC before *)
(*     the next is assigned);                                              *)
(*   - a snapshot's xmax is latestCompletedXid + 1, not nextXid, and its   *)
(*     xmin the oldest running xid below that xmax, or else the xmax;      *)
(*   - a backend keeps the xmin of its oldest live snapshot: under READ    *)
(*     COMMITTED the enqueue call's own (one client statement, probe P1),  *)
(*     under REPEATABLE READ the transaction's, until it ends or prepares; *)
(*   - an imported snapshot takes the exporter's xmin while the exporter   *)
(*     runs (ProcArrayInstallImportedXmin); only REPEATABLE READ and       *)
(*     SERIALIZABLE transactions can import (ImportSnapshot);              *)
(*   - a producer's xid shows in its backend (bxid: pg_stat_activity's     *)
(*     backend_xid) from its assignment until it commits, or until PREPARE,*)
(*     which first adds the prepared transaction (MarkAsPrepared: the      *)
(*     gxact valid, the dummy PGPROC holding the xid: pg_prepared_xacts),  *)
(*     and then clears the backend's xid and xmin together                 *)
(*     (ProcArrayClearTransaction);                                        *)
(*   - a sequence's last value is shared at once, outside MVCC (nextval    *)
(*     with CACHE 1 writes the sequence's buffer).                         *)
(*                                                                         *)
(* Variant: "correct"; "NoSettle" (empty once the drain committed and the  *)
(* count is 0); "XminOnly" (settled once the snapshot step passes);        *)
(* "XidAtMark" (settled once, besides that, no running xid, prepared ones  *)
(* included, is older than the mark: E17 P2's form); "SnapshotXmax" (the   *)
(* horizon is pg_snapshot_xmax(pg_current_snapshot()), latestCompletedXid  *)
(* + 1: Astra's review of round 1, B1); "PreparedFirst" (the xid step      *)
(* reads pg_prepared_xacts before pg_stat_activity); "OwnXid" (the horizon *)
(* is an xid the reporting call's transaction already held before its      *)
(* snapshot step passed); "NoSignal" (REPEATABLE READ enqueues don't read  *)
(* the signal: Astra's review of round 2, B5); "RCScan" (the snapshot step *)
(* reads the READ COMMITTED producers' backends only, which shows that the *)
(* signal and the xid step alone cover REPEATABLE READ); "SignalBeforeXid" *)
(* (as "RCScan", the signal read before the xid is assigned); "Redrain"    *)
(* (correct, with an undrain and a second drain); "NoFence" (the same, the *)
(* call's horizon and settled_at written by the key and a null horizon,    *)
(* not fenced to the generation it read, and its report not fenced either: *)
(* Astra's review of round 2, B4).                                         *)
(*                                                                         *)
(* Round 3 (Astra's B4): a drain's generation is its row, named by its     *)
(* mark. drain_status reads the row once, without a lock, and every write  *)
(* it makes and every report it gives is for that mark: a compare-and-set  *)
(* on it, and a call whose generation is gone raises 40001 and writes      *)
(* nothing. undrain_version deletes the row; a re-drain makes a new one.   *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS RC, RR, CanPrepare, Variant

Producers == RC \cup RR
None == 0  \* xids start at 1

MaxDrains == IF Variant \in {"Redrain", "NoFence"} THEN 2 ELSE 1
Fenced == Variant # "NoFence"

ScanTargets == IF Variant \in {"RCScan", "SignalBeforeXid"} THEN RC ELSE Producers
SignalRead == CASE Variant = "NoSignal" -> "none"
              [] Variant = "SignalBeforeXid" -> "before"
              [] OTHER -> "after"

VARIABLES
  nextXid,   \* the next xid GetNewTransactionId assigns
  drain,     \* the current generation: "none", "open" (its transaction runs as drainXid), "committed"
  drainXid,
  gens,      \* drains begun so far
  sig,       \* the drain signal's last value (pg_sequence_last_value)
  ack,       \* drain_ack's committed value: the last committed drain's signal
  mark,      \* the drain row's mark, its own xid: None while there is no row
  rowHorizon,\* the horizon recorded in the row, None if none
  rowSettled,\* settled_at recorded in the row
  pc,        \* each producer's place in its one enqueue transaction
  xmin,      \* each producer backend's xmin, None while it holds no snapshot
  sawDrain,  \* REPEATABLE READ: whether the transaction's snapshot sees the drain
  ackSnap,   \* REPEATABLE READ: drain_ack as the transaction's snapshot sees it
  xid,       \* each producer's xid, None until assigned
  bxid,      \* the xid its backend shows (pg_stat_activity's backend_xid)
  prepared,  \* xids of prepared transactions (pg_prepared_xacts)
  task,      \* its task of the drained version: "none", "uncommitted", "live", "finished"
  missed,    \* ghost: producers that inserted after the current drain committed
  imported,  \* ghost: REPEATABLE READ producers whose snapshot was imported
  sigRefused,\* ghost: producers the signal refused (40001)
  sMark,     \* drain_status: the generation (mark) the call in progress read, None if no call
  sHorizon,  \* its horizon, read from the row or taken by it
  sSettled,  \* the row it read was settled, or it settled it
  ownXid,    \* "OwnXid" only: the xid the reporting call's transaction holds
  scanned,   \* the snapshot step's backends read so far, each found clear
  firstRead, \* the xid step's first read found nothing older than the horizon
  emptyFor,  \* the generation the last empty report was given for, None if none
  fenced,    \* ghost: a call discarded its result because its generation was gone
  xmaxCase   \* ghost: the horizon was taken while a producer that missed the drain
             \* sat open with an xid at or above the snapshot's xmax (round 1's case)

vars == <<nextXid, drain, drainXid, gens, sig, ack, mark, rowHorizon, rowSettled, pc, xmin,
          sawDrain, ackSnap, xid, bxid, prepared, task, missed, imported, sigRefused, sMark,
          sHorizon, sSettled, ownXid, scanned, firstRead, emptyFor, fenced, xmaxCase>>
dvars == <<drain, drainXid, gens, sig, ack, mark, rowHorizon, rowSettled>>
pvars == <<pc, xmin, sawDrain, ackSnap, xid, bxid, prepared, task, missed, imported, sigRefused>>
status == <<sMark, sHorizon, sSettled, ownXid, scanned, firstRead, emptyFor, fenced, xmaxCase>>

\* The current generation has had its empty report.
Empty == emptyFor # None /\ emptyFor = mark

Min(S) == CHOOSE m \in S : \A s \in S : m <= s
Max(S) == CHOOSE m \in S : \A s \in S : m >= s

\* The xids in progress: producers' in their backends, prepared transactions',
\* the drain's while it is open, and in "OwnXid" the reporting call's until it
\* records its horizon and commits.
Running ==
  {bxid[p] : p \in {q \in Producers : bxid[q] # None}} \cup prepared
    \cup (IF drain = "open" THEN {drainXid} ELSE {})
    \cup (IF ownXid # None /\ sHorizon = None THEN {ownXid} ELSE {})

LatestCompleted ==
  LET done == (1..(nextXid - 1)) \ Running IN IF done = {} THEN 0 ELSE Max(done)
SnapXmax == LatestCompleted + 1
SnapXmin ==
  LET r == {x \in Running : x < SnapXmax} IN IF r = {} THEN SnapXmax ELSE Min(r)

TypeOK ==
  /\ nextXid \in Nat \ {0}
  /\ drain \in {"none", "open", "committed"}
  /\ drainXid \in Nat /\ gens \in 0..MaxDrains /\ sig \in Nat /\ ack \in Nat
  /\ mark \in Nat /\ rowHorizon \in Nat /\ rowSettled \in BOOLEAN
  /\ pc \in [Producers -> {"idle", "begun", "incall", "checked", "sigok", "xid", "signalled",
                           "inserted", "open", "preparing", "prepared", "done", "refused"}]
  /\ xmin \in [Producers -> Nat]
  /\ sawDrain \in [Producers -> BOOLEAN]
  /\ ackSnap \in [Producers -> Nat]
  /\ xid \in [Producers -> Nat]
  /\ bxid \in [Producers -> Nat]
  /\ prepared \subseteq 1..nextXid
  /\ task \in [Producers -> {"none", "uncommitted", "live", "finished"}]
  /\ missed \subseteq Producers /\ imported \subseteq RR /\ sigRefused \subseteq RR
  /\ sMark \in Nat /\ sHorizon \in Nat /\ sSettled \in BOOLEAN /\ ownXid \in Nat
  /\ scanned \subseteq Producers /\ firstRead \in BOOLEAN /\ emptyFor \in Nat
  /\ fenced \in BOOLEAN /\ xmaxCase \in BOOLEAN

Init ==
  /\ nextXid = 1
  /\ drain = "none" /\ drainXid = None /\ gens = 0 /\ sig = 0 /\ ack = 0
  /\ mark = None /\ rowHorizon = None /\ rowSettled = FALSE
  /\ pc = [p \in Producers |-> "idle"]
  /\ xmin = [p \in Producers |-> None]
  /\ sawDrain = [p \in Producers |-> FALSE]
  /\ ackSnap = [p \in Producers |-> 0]
  /\ xid = [p \in Producers |-> None]
  /\ bxid = [p \in Producers |-> None]
  /\ prepared = {}
  /\ task = [p \in Producers |-> "none"]
  /\ missed = {} /\ imported = {} /\ sigRefused = {}
  /\ sMark = None /\ sHorizon = None /\ sSettled = FALSE /\ ownXid = None
  /\ scanned = {} /\ firstRead = FALSE /\ emptyFor = None /\ fenced = FALSE
  /\ xmaxCase = FALSE

---------------------------------------------------------------------------
(* The administrator's drain: one transaction with an xid of its own, which*)
(* it records as the drain's mark (pg_current_xact_id()). It locks         *)
(* drain_ack's row first, so one drain at a time advances the signal, and  *)
(* writes the signal's value to drain_ack before it commits. Its row is a  *)
(* new generation, with no horizon and no settled_at.                      *)

DrainBegin ==
  /\ drain = "none" /\ gens < MaxDrains
  /\ drain' = "open" /\ drainXid' = nextXid /\ nextXid' = nextXid + 1 /\ gens' = gens + 1
  /\ UNCHANGED <<sig, ack, mark, rowHorizon, rowSettled, pvars, status>>

\* nextval('ripresa.drain_signal').
DrainSignal ==
  /\ drain = "open" /\ sig = ack
  /\ sig' = sig + 1
  /\ UNCHANGED <<nextXid, drain, drainXid, gens, ack, mark, rowHorizon, rowSettled, pvars, status>>

DrainCommit ==
  /\ drain = "open" /\ sig = ack + 1
  /\ drain' = "committed" /\ mark' = drainXid /\ ack' = sig
  /\ rowHorizon' = None /\ rowSettled' = FALSE
  /\ UNCHANGED <<nextXid, drainXid, gens, sig, pvars, status>>

\* "Redrain" and "NoFence": undrain_version deletes the row, in a transaction
\* of its own, so that a second drain can follow.
Undrain ==
  /\ drain = "committed" /\ gens < MaxDrains
  /\ drain' = "none" /\ mark' = None /\ rowHorizon' = None /\ rowSettled' = FALSE
  /\ nextXid' = nextXid + 1
  /\ missed' = {}
  /\ UNCHANGED <<drainXid, gens, sig, ack, pc, xmin, sawDrain, ackSnap, xid, bxid, prepared,
                 task, imported, sigRefused, status>>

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
            /\ ackSnap' = [ackSnap EXCEPT ![p] = ack]
       ELSE UNCHANGED <<xmin, sawDrain, ackSnap>>
  /\ UNCHANGED <<nextXid, dvars, xid, bxid, prepared, task, missed, imported, sigRefused,
                 status>>

\* SET TRANSACTION SNAPSHOT: a REPEATABLE READ transaction begins with the
\* snapshot another one exported, while that one still runs, and its backend
\* takes that snapshot's xmin.
Import(p, q) ==
  /\ p \in RR /\ q \in RR /\ p # q
  /\ pc[p] = "idle" /\ xmin[q] # None
  /\ pc' = [pc EXCEPT ![p] = "begun"]
  /\ xmin' = [xmin EXCEPT ![p] = xmin[q]]
  /\ sawDrain' = [sawDrain EXCEPT ![p] = sawDrain[q]]
  /\ ackSnap' = [ackSnap EXCEPT ![p] = ackSnap[q]]
  /\ imported' = imported \cup {p}
  /\ UNCHANGED <<nextXid, dvars, xid, bxid, prepared, task, missed, sigRefused, status>>

\* A REPEATABLE READ transaction that only reads (an exporter) and ends.
ReadOnlyEnd(p) ==
  /\ p \in RR /\ pc[p] = "begun"
  /\ pc' = [pc EXCEPT ![p] = "done"]
  /\ xmin' = [xmin EXCEPT ![p] = None]
  /\ UNCHANGED <<nextXid, dvars, sawDrain, ackSnap, xid, bxid, prepared, task, missed,
                 imported, sigRefused, status>>

\* The call starts: under READ COMMITTED its statement's snapshot keeps the
\* backend's xmin for the whole call (probe P1).
CallStart(p) ==
  /\ pc[p] = "begun"
  /\ pc' = [pc EXCEPT ![p] = "incall"]
  /\ IF p \in RC THEN xmin' = [xmin EXCEPT ![p] = SnapXmin] ELSE UNCHANGED xmin
  /\ UNCHANGED <<nextXid, dvars, sawDrain, ackSnap, xid, bxid, prepared, task, missed,
                 imported, sigRefused, status>>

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
  /\ UNCHANGED <<nextXid, dvars, sawDrain, ackSnap, xid, bxid, prepared, task, missed,
                 imported, sigRefused, status>>

\* REPEATABLE READ only: the xid is assigned (pg_current_xact_id()), before
\* the signal is read, or after it in "SignalBeforeXid".
AssignXid(p) ==
  /\ p \in RR
  /\ \/ SignalRead \in {"after", "none"} /\ pc[p] = "checked"
     \/ SignalRead = "before" /\ pc[p] = "sigok"
  /\ pc' = [pc EXCEPT ![p] = IF SignalRead = "after" THEN "xid" ELSE "signalled"]
  /\ xid' = [xid EXCEPT ![p] = nextXid]
  /\ bxid' = [bxid EXCEPT ![p] = nextXid]
  /\ nextXid' = nextXid + 1
  /\ UNCHANGED <<dvars, xmin, sawDrain, ackSnap, prepared, task, missed, imported, sigRefused,
                 status>>

\* REPEATABLE READ only: the signal read outside MVCC, compared with
\* drain_ack as the snapshot sees it. 40001 when they differ rolls the
\* transaction back.
ReadSignal(p) ==
  /\ p \in RR
  /\ \/ SignalRead = "after" /\ pc[p] = "xid"
     \/ SignalRead = "before" /\ pc[p] = "checked"
  /\ IF sig # ackSnap[p]
       THEN /\ pc' = [pc EXCEPT ![p] = "refused"]
            /\ xmin' = [xmin EXCEPT ![p] = None]
            /\ bxid' = [bxid EXCEPT ![p] = None]
            /\ sigRefused' = sigRefused \cup {p}
       ELSE /\ pc' = [pc EXCEPT ![p] = IF SignalRead = "after" THEN "signalled" ELSE "sigok"]
            /\ UNCHANGED <<xmin, bxid, sigRefused>>
  /\ UNCHANGED <<nextXid, dvars, sawDrain, ackSnap, xid, prepared, task, missed, imported,
                 status>>

\* The insert. READ COMMITTED: the transaction's first write assigns its xid,
\* published in its backend's PGPROC before the next xid is assigned.
\* REPEATABLE READ: the xid is already assigned.
Insert(p) ==
  /\ \/ /\ p \in RC /\ pc[p] = "checked"
        /\ xid' = [xid EXCEPT ![p] = nextXid]
        /\ bxid' = [bxid EXCEPT ![p] = nextXid]
        /\ nextXid' = nextXid + 1
     \/ /\ p \in RR /\ pc[p] = "signalled"
        /\ UNCHANGED <<xid, bxid, nextXid>>
  /\ pc' = [pc EXCEPT ![p] = "inserted"]
  /\ task' = [task EXCEPT ![p] = "uncommitted"]
  /\ missed' = IF drain = "committed" THEN missed \cup {p} ELSE missed
  /\ UNCHANGED <<dvars, xmin, sawDrain, ackSnap, prepared, imported, sigRefused, status>>

\* The call ends and the transaction stays open: READ COMMITTED holds no
\* snapshot between statements, REPEATABLE READ keeps the transaction's.
CallEnd(p) ==
  /\ pc[p] = "inserted"
  /\ pc' = [pc EXCEPT ![p] = "open"]
  /\ IF p \in RC THEN xmin' = [xmin EXCEPT ![p] = None] ELSE UNCHANGED xmin
  /\ UNCHANGED <<nextXid, dvars, sawDrain, ackSnap, xid, bxid, prepared, task, missed,
                 imported, sigRefused, status>>

\* PREPARE TRANSACTION, in PostgreSQL's order: MarkAsPrepared makes the
\* gxact valid and adds the dummy PGPROC holding the xid ...
PrepareAdd(p) ==
  /\ CanPrepare /\ pc[p] = "open"
  /\ pc' = [pc EXCEPT ![p] = "preparing"]
  /\ prepared' = prepared \cup {xid[p]}
  /\ UNCHANGED <<nextXid, dvars, xmin, sawDrain, ackSnap, xid, bxid, task, missed, imported,
                 sigRefused, status>>

\* ... and then ProcArrayClearTransaction clears the backend's xid and xmin.
PrepareClear(p) ==
  /\ pc[p] = "preparing"
  /\ pc' = [pc EXCEPT ![p] = "prepared"]
  /\ bxid' = [bxid EXCEPT ![p] = None]
  /\ xmin' = [xmin EXCEPT ![p] = None]
  /\ UNCHANGED <<nextXid, dvars, sawDrain, ackSnap, xid, prepared, task, missed, imported,
                 sigRefused, status>>

\* COMMIT, or COMMIT PREPARED: the task is live.
Commit(p) ==
  /\ pc[p] \in {"open", "prepared"}
  /\ pc' = [pc EXCEPT ![p] = "done"]
  /\ IF pc[p] = "open"
       THEN /\ bxid' = [bxid EXCEPT ![p] = None] /\ UNCHANGED prepared
       ELSE /\ prepared' = prepared \ {xid[p]} /\ UNCHANGED bxid
  /\ xmin' = [xmin EXCEPT ![p] = None]
  /\ task' = [task EXCEPT ![p] = "live"]
  /\ UNCHANGED <<nextXid, dvars, sawDrain, ackSnap, xid, missed, imported, sigRefused, status>>

\* A worker of the old version finishes it.
Finish(p) ==
  /\ task[p] = "live"
  /\ task' = [task EXCEPT ![p] = "finished"]
  /\ UNCHANGED <<nextXid, dvars, pc, xmin, sawDrain, ackSnap, xid, bxid, prepared, missed,
                 imported, sigRefused, status>>

---------------------------------------------------------------------------
(* drain_status and its barrier. The reporting call's own backend isn't a  *)
(* producer: the barrier's reads leave it out (pid <> pg_backend_pid()),   *)
(* and it holds no xid when it starts. A call reads the drain's row once,  *)
(* without a lock, and works for that generation (sMark) until it ends.    *)

NoXidBefore(m) == \A x \in Running : x >= m
BackendsClear(h) == \A p \in Producers : bxid[p] = None \/ bxid[p] >= h
PreparedClear(h) == \A x \in prepared : x >= h

\* What a call ends with: nothing of its own kept.
EndCall ==
  /\ sMark' = None /\ sHorizon' = None /\ sSettled' = FALSE /\ scanned' = {}
  /\ firstRead' = FALSE /\ ownXid' = None

StatusRead ==
  /\ sMark = None /\ mark # None
  /\ sMark' = mark /\ sHorizon' = rowHorizon /\ sSettled' = rowSettled
  /\ scanned' = {} /\ firstRead' = FALSE
  /\ UNCHANGED <<nextXid, dvars, pvars, ownXid, emptyFor, fenced, xmaxCase>>

\* The snapshot step, one backend at a time: pg_stat_activity reads each
\* backend's xmin under ProcArrayLock for that backend alone, in any order.
\* A backend with an xmin at or before the mark ends the call (settling).
ScanVisit(p) ==
  /\ Variant # "NoSettle"
  /\ sMark # None /\ sHorizon = None /\ ~sSettled
  /\ p \in ScanTargets \ scanned
  /\ IF xmin[p] = None \/ xmin[p] > sMark
       THEN scanned' = scanned \cup {p} /\ UNCHANGED <<sMark, sHorizon, sSettled, firstRead, ownXid>>
       ELSE EndCall
  /\ UNCHANGED <<nextXid, dvars, pvars, emptyFor, fenced, xmaxCase>>

ScanDone == ScanTargets \subseteq scanned

\* "OwnXid" only: the reporting call's transaction takes an xid before its
\* snapshot step passes (it wrote, or locked a row, first).
TakeOwnXid ==
  /\ Variant = "OwnXid"
  /\ sMark # None /\ ownXid = None /\ sHorizon = None /\ ~sSettled
  /\ ownXid' = nextXid /\ nextXid' = nextXid + 1
  /\ UNCHANGED <<dvars, pvars, sMark, sHorizon, sSettled, scanned, firstRead, emptyFor, fenced,
                 xmaxCase>>

\* The snapshot step passed, and the call takes the horizon. Correct: a new
\* xid (pg_current_xact_id() in a transaction that had none).
Horizon ==
  /\ Variant \notin {"NoSettle", "XminOnly", "XidAtMark"}
  /\ sMark # None /\ sHorizon = None /\ ~sSettled /\ ScanDone
  /\ CASE Variant = "SnapshotXmax" ->
            sHorizon' = SnapXmax /\ UNCHANGED <<nextXid, ownXid>>
       [] Variant = "OwnXid" ->
            ownXid # None /\ sHorizon' = ownXid /\ UNCHANGED <<nextXid, ownXid>>
       [] OTHER ->
            sHorizon' = nextXid /\ nextXid' = nextXid + 1 /\ UNCHANGED ownXid
  /\ xmaxCase' = \E p \in missed : pc[p] = "open" /\ xid[p] >= SnapXmax
  /\ UNCHANGED <<dvars, pvars, sMark, sSettled, scanned, firstRead, emptyFor, fenced>>

FirstClear(h) == IF Variant = "PreparedFirst" THEN PreparedClear(h) ELSE BackendsClear(h)
SecondClear(h) == IF Variant = "PreparedFirst" THEN BackendsClear(h) ELSE PreparedClear(h)

\* The xid step's two reads, with anything between them: pg_stat_activity
\* (after pg_stat_clear_snapshot()), then pg_prepared_xacts.
XidsFirst ==
  /\ sMark # None /\ sHorizon # None /\ ~sSettled /\ ~firstRead /\ FirstClear(sHorizon)
  /\ firstRead' = TRUE
  /\ UNCHANGED <<nextXid, dvars, pvars, sMark, sHorizon, sSettled, ownXid, scanned, emptyFor,
                 fenced, xmaxCase>>

\* The second read passes and the call settles its generation: horizon and
\* settled_at by a compare-and-set on the mark it read. A row with another
\* mark, or none, means the drain changed: 40001, and nothing it wrote
\* stays. "NoFence" writes by the key and a null horizon, whatever the
\* generation (round 2's update). If the read finds an xid, the call goes on
\* waiting, or ends (CallStop).
XidsSecond ==
  /\ sMark # None /\ firstRead /\ ~sSettled
  /\ IF ~SecondClear(sHorizon)
       THEN /\ firstRead' = FALSE
            /\ UNCHANGED <<rowHorizon, rowSettled, sMark, sHorizon, sSettled, scanned, ownXid,
                           fenced>>
       ELSE IF ~Fenced
       THEN /\ rowSettled' = (rowSettled \/ (mark # None /\ rowHorizon = None))
            /\ rowHorizon' = IF mark # None /\ rowHorizon = None THEN sHorizon ELSE rowHorizon
            /\ sSettled' = TRUE
            /\ UNCHANGED <<sMark, sHorizon, scanned, firstRead, ownXid, fenced>>
       ELSE IF mark = sMark
       THEN /\ rowSettled' = TRUE
            /\ rowHorizon' = IF rowHorizon = None THEN sHorizon ELSE rowHorizon
            /\ sSettled' = TRUE
            /\ UNCHANGED <<sMark, sHorizon, scanned, firstRead, ownXid, fenced>>
       ELSE /\ fenced' = TRUE /\ EndCall
            /\ UNCHANGED <<rowHorizon, rowSettled>>
  /\ UNCHANGED <<nextXid, drain, drainXid, gens, sig, ack, mark, pvars, emptyFor, xmaxCase>>

\* The broken forms of round 1's review, each settling on its own condition.
SettleBroken ==
  /\ Variant \in {"NoSettle", "XminOnly", "XidAtMark"}
  /\ sMark # None /\ ~sSettled
  /\ CASE Variant = "XminOnly"  -> ScanDone
       [] Variant = "XidAtMark" -> ScanDone /\ NoXidBefore(sMark)
       [] Variant = "NoSettle"  -> TRUE
  /\ rowSettled' = TRUE /\ sSettled' = TRUE
  /\ UNCHANGED <<nextXid, drain, drainXid, gens, sig, ack, mark, rowHorizon, pvars, sMark,
                 sHorizon, ownXid, scanned, firstRead, emptyFor, fenced, xmaxCase>>

\* The call ends, reporting settling or draining. A horizon it took and
\* hasn't recorded is recorded for its generation only (in "NoFence", by the
\* key and a null horizon).
CallStop ==
  /\ sMark # None
  /\ LET took == ~sSettled /\ sHorizon # None /\ rowHorizon = None /\ mark # None
     IN /\ rowHorizon' = IF took /\ (~Fenced \/ mark = sMark) THEN sHorizon ELSE rowHorizon
        /\ fenced' = (fenced \/ (took /\ Fenced /\ mark # sMark))
  /\ EndCall
  /\ UNCHANGED <<nextXid, drain, drainXid, gens, sig, ack, mark, rowSettled, pvars, emptyFor,
                 xmaxCase>>

\* The report: settled, and a later statement, which reads the row by the
\* call's mark in the snapshot of the exact count, finds no live task of the
\* version. A call whose generation is gone raises 40001 instead ("NoFence"
\* reports for whatever drain is current).
ReportEmpty ==
  /\ sMark # None /\ sSettled
  /\ \A p \in Producers : task[p] # "live"
  /\ IF mark = sMark \/ (~Fenced /\ mark # None)
       THEN emptyFor' = mark /\ UNCHANGED fenced
       ELSE fenced' = TRUE /\ UNCHANGED emptyFor
  /\ EndCall
  /\ UNCHANGED <<nextXid, dvars, pvars, xmaxCase>>

---------------------------------------------------------------------------

\* The end: every producer done or refused, its task finished, the report made.
Terminated ==
  /\ drain = "committed" /\ Empty
  /\ \A p \in Producers : pc[p] \in {"done", "refused"} /\ task[p] # "live"

Next ==
  \/ DrainBegin \/ DrainSignal \/ DrainCommit \/ Undrain
  \/ \E p \in Producers :
       \/ Begin(p) \/ ReadOnlyEnd(p) \/ CallStart(p) \/ Check(p) \/ AssignXid(p)
       \/ ReadSignal(p) \/ Insert(p) \/ CallEnd(p) \/ PrepareAdd(p) \/ PrepareClear(p)
       \/ Commit(p) \/ Finish(p) \/ ScanVisit(p)
       \/ \E q \in Producers : Import(p, q)
  \/ StatusRead \/ TakeOwnXid \/ Horizon \/ XidsFirst \/ XidsSecond \/ SettleBroken
  \/ CallStop \/ ReportEmpty
  \/ (Terminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* Once the report said empty for the current drain, the drained version has
\* no live task, and no uncommitted one that could become live later.
EmptyIsFinal == Empty => \A p \in Producers : task[p] \in {"none", "finished"}

\* The horizon recorded for the current drain is above every xid of a
\* producer that missed it.
HorizonAboveMissed ==
  rowHorizon # None /\ Variant \in {"correct", "RCScan", "Redrain"}
    => \A p \in missed : xid[p] < rowHorizon

\* Witnesses: the correct configuration must reach each of these.
NeverEmpty == ~Empty
NeverRefused == \A p \in Producers : pc[p] # "refused"
NeverMissedThenEmpty == ~(Empty /\ missed # {})
NeverMissedRR == missed \cap RR = {}
NeverMissedPrepared == \A p \in missed : pc[p] # "prepared"
\* Round 1's case: an idle producer that missed the drain, its xid at or
\* above the snapshot's xmax when the horizon is taken. The correct protocol
\* reaches it and still holds EmptyIsFinal.
NeverXmaxCase == ~xmaxCase
\* Round 3: a transaction imports another's snapshot, and the signal refuses
\* an importer that missed the drain (Astra's B5 trace, under the fix).
NeverImported == imported = {}
NeverImportedRefused == imported \cap sigRefused = {}
\* Round 3: a call's generation is undone under it and it keeps nothing
\* (Astra's B4 trace, under the fix), and a second drain reports empty.
NeverFenced == ~fenced
NeverRedrainedEmpty == ~(Empty /\ gens = 2)
=============================================================================
