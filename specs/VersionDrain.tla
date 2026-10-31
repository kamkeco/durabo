---------------------------- MODULE VersionDrain ----------------------------
(***************************************************************************)
(* Draining a handler version (E11, docs/design/versioning.md section 2.6, *)
(* a design not built yet). An administrator's drain commits; enqueues of  *)
(* the drained version may be in flight under READ COMMITTED or REPEATABLE *)
(* READ, and may PREPARE TRANSACTION; drain_status's three steps (mark,    *)
(* horizon, settled) must make its "empty" report final although no       *)
(* enqueue takes a lock for the drain.                                     *)
(*                                                                         *)
(* Each action is one atomic step. Transaction ids come from a counter     *)
(* (nextXid); `running` holds the xids in progress, prepared ones          *)
(* included. A snapshot taken now has xmin SnapXmin, the oldest running    *)
(* xid or else the next one, and a backend keeps the xmin of its oldest    *)
(* live snapshot: under READ COMMITTED the enqueue call's own (one client  *)
(* statement, probe P1), under REPEATABLE READ the transaction's, until it *)
(* ends or prepares. drain_status reads every backend's xmin and xid, as   *)
(* pg_stat_activity shows them to any role, and pg_prepared_xacts.         *)
(*                                                                         *)
(* Variant: "correct"; "NoSettle" (empty once the drain committed and the  *)
(* count is 0); "XminOnly" (settled once no backend's xmin is at or before *)
(* the mark); "XidAtMark" (settled once, besides that, no running xid,     *)
(* prepared ones included, is older than the mark: E17 P2's form).         *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS RC, RR, CanPrepare, Variant

Producers == RC \cup RR
None == 0  \* xids start at 1

VARIABLES
  nextXid,   \* the next xid to be assigned
  running,   \* xids in progress, prepared transactions' included
  drain,     \* "none", "open" (its transaction runs as drainXid), "committed"
  drainXid,
  pc,        \* each producer's place in its one enqueue transaction
  xmin,      \* each producer backend's xmin, None while it holds no snapshot
  sawDrain,  \* REPEATABLE READ: whether the transaction's snapshot sees the drain
  xid,       \* each producer's xid, None until its insert
  task,      \* its task of the drained version: "none", "uncommitted", "live", "finished"
  missed,    \* ghost: producers that inserted after the drain committed
  mark, horizon, settled, empty

vars == <<nextXid, running, drain, drainXid, pc, xmin, sawDrain, xid, task, missed,
          mark, horizon, settled, empty>>
status == <<mark, horizon, settled, empty>>

Min(S) == CHOOSE m \in S : \A s \in S : m <= s
SnapXmin == IF running = {} THEN nextXid ELSE Min(running)

TypeOK ==
  /\ nextXid \in Nat \ {0}
  /\ running \subseteq 1..nextXid
  /\ drain \in {"none", "open", "committed"}
  /\ drainXid \in Nat
  /\ pc \in [Producers -> {"idle", "begun", "incall", "checked", "inserted", "open",
                           "prepared", "done", "refused"}]
  /\ xmin \in [Producers -> Nat]
  /\ sawDrain \in [Producers -> BOOLEAN]
  /\ xid \in [Producers -> Nat]
  /\ task \in [Producers -> {"none", "uncommitted", "live", "finished"}]
  /\ missed \subseteq Producers
  /\ mark \in Nat /\ horizon \in Nat /\ settled \in BOOLEAN /\ empty \in BOOLEAN

Init ==
  /\ nextXid = 1 /\ running = {}
  /\ drain = "none" /\ drainXid = None
  /\ pc = [p \in Producers |-> "idle"]
  /\ xmin = [p \in Producers |-> None]
  /\ sawDrain = [p \in Producers |-> FALSE]
  /\ xid = [p \in Producers |-> None]
  /\ task = [p \in Producers |-> "none"]
  /\ missed = {}
  /\ mark = None /\ horizon = None /\ settled = FALSE /\ empty = FALSE

---------------------------------------------------------------------------
(* The administrator's drain: one transaction with an xid of its own.      *)

DrainBegin ==
  /\ drain = "none"
  /\ drain' = "open" /\ drainXid' = nextXid
  /\ running' = running \cup {nextXid} /\ nextXid' = nextXid + 1
  /\ UNCHANGED <<pc, xmin, sawDrain, xid, task, missed, status>>

DrainCommit ==
  /\ drain = "open"
  /\ drain' = "committed" /\ running' = running \ {drainXid}
  /\ UNCHANGED <<nextXid, drainXid, pc, xmin, sawDrain, xid, task, missed, status>>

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
  /\ UNCHANGED <<nextXid, running, drain, drainXid, xid, task, missed, status>>

\* The call starts: under READ COMMITTED its statement's snapshot keeps the
\* backend's xmin for the whole call (probe P1).
CallStart(p) ==
  /\ pc[p] = "begun"
  /\ pc' = [pc EXCEPT ![p] = "incall"]
  /\ IF p \in RC THEN xmin' = [xmin EXCEPT ![p] = SnapXmin] ELSE UNCHANGED xmin
  /\ UNCHANGED <<nextXid, running, drain, drainXid, sawDrain, xid, task, missed, status>>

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
  /\ UNCHANGED <<nextXid, running, drain, drainXid, sawDrain, xid, task, missed, status>>

\* The insert: the transaction's first write assigns its xid.
Insert(p) ==
  /\ pc[p] = "checked"
  /\ pc' = [pc EXCEPT ![p] = "inserted"]
  /\ xid' = [xid EXCEPT ![p] = nextXid]
  /\ running' = running \cup {nextXid} /\ nextXid' = nextXid + 1
  /\ task' = [task EXCEPT ![p] = "uncommitted"]
  /\ missed' = IF drain = "committed" THEN missed \cup {p} ELSE missed
  /\ UNCHANGED <<drain, drainXid, xmin, sawDrain, status>>

\* The call ends and the transaction stays open: READ COMMITTED holds no
\* snapshot between statements, REPEATABLE READ keeps the transaction's.
CallEnd(p) ==
  /\ pc[p] = "inserted"
  /\ pc' = [pc EXCEPT ![p] = "open"]
  /\ IF p \in RC THEN xmin' = [xmin EXCEPT ![p] = None] ELSE UNCHANGED xmin
  /\ UNCHANGED <<nextXid, running, drain, drainXid, sawDrain, xid, task, missed, status>>

\* PREPARE TRANSACTION: the backend lets go of the transaction and of its
\* snapshot; the xid runs on until COMMIT PREPARED.
Prepare(p) ==
  /\ CanPrepare /\ pc[p] = "open"
  /\ pc' = [pc EXCEPT ![p] = "prepared"]
  /\ xmin' = [xmin EXCEPT ![p] = None]
  /\ UNCHANGED <<nextXid, running, drain, drainXid, sawDrain, xid, task, missed, status>>

\* COMMIT, or COMMIT PREPARED: the task is live.
Commit(p) ==
  /\ pc[p] \in {"open", "prepared"}
  /\ pc' = [pc EXCEPT ![p] = "done"]
  /\ running' = running \ {xid[p]}
  /\ xmin' = [xmin EXCEPT ![p] = None]
  /\ task' = [task EXCEPT ![p] = "live"]
  /\ UNCHANGED <<nextXid, drain, drainXid, sawDrain, xid, missed, status>>

\* A worker of the old version finishes it.
Finish(p) ==
  /\ task[p] = "live"
  /\ task' = [task EXCEPT ![p] = "finished"]
  /\ UNCHANGED <<nextXid, running, drain, drainXid, pc, xmin, sawDrain, xid, missed, status>>

---------------------------------------------------------------------------
(* drain_status, by steps; the caller's own backend isn't a producer.      *)

NoXminAtOrBefore(m) == \A p \in Producers : xmin[p] = None \/ xmin[p] > m
NoXidBefore(m) == \A x \in running : x >= m

\* Step 1: a call reads the drain as committed, then takes a new xid, the
\* mark, and commits.
Mark ==
  /\ Variant # "NoSettle"
  /\ drain = "committed" /\ mark = None
  /\ mark' = nextXid /\ nextXid' = nextXid + 1
  /\ UNCHANGED <<running, drain, drainXid, pc, xmin, sawDrain, xid, task, missed,
                 horizon, settled, empty>>

\* Step 2: no backend's xmin at or before the mark; the next xid to be
\* assigned is the horizon.
Horizon ==
  /\ Variant = "correct"
  /\ mark # None /\ horizon = None /\ NoXminAtOrBefore(mark)
  /\ horizon' = nextXid
  /\ UNCHANGED <<nextXid, running, drain, drainXid, pc, xmin, sawDrain, xid, task, missed,
                 mark, settled, empty>>

\* Step 3: settled.
Settle ==
  /\ ~settled
  /\ CASE Variant = "correct"   -> horizon # None /\ NoXidBefore(horizon)
       [] Variant = "XminOnly"  -> mark # None /\ NoXminAtOrBefore(mark)
       [] Variant = "XidAtMark" -> mark # None /\ NoXminAtOrBefore(mark) /\ NoXidBefore(mark)
       [] Variant = "NoSettle"  -> drain = "committed"
  /\ settled' = TRUE
  /\ UNCHANGED <<nextXid, running, drain, drainXid, pc, xmin, sawDrain, xid, task, missed,
                 mark, horizon, empty>>

\* The report: settled, and a fresh count of the version's live tasks finds none.
ReportEmpty ==
  /\ settled /\ ~empty
  /\ \A p \in Producers : task[p] # "live"
  /\ empty' = TRUE
  /\ UNCHANGED <<nextXid, running, drain, drainXid, pc, xmin, sawDrain, xid, task, missed,
                 mark, horizon, settled>>

---------------------------------------------------------------------------

\* The end: every producer done or refused, its task finished, the report made.
Terminated ==
  /\ drain = "committed" /\ empty
  /\ \A p \in Producers : pc[p] \in {"done", "refused"} /\ task[p] # "live"

Next ==
  \/ DrainBegin \/ DrainCommit
  \/ \E p \in Producers :
       \/ Begin(p) \/ CallStart(p) \/ Check(p) \/ Insert(p)
       \/ CallEnd(p) \/ Prepare(p) \/ Commit(p) \/ Finish(p)
  \/ Mark \/ Horizon \/ Settle \/ ReportEmpty
  \/ (Terminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* Once the report said empty, the drained version has no live task, and no
\* uncommitted one that could become live later.
EmptyIsFinal == empty => \A p \in Producers : task[p] \in {"none", "finished"}

\* Witnesses: the correct configuration must reach each of these.
NeverEmpty == ~empty
NeverRefused == \A p \in Producers : pc[p] # "refused"
NeverMissedThenEmpty == ~(empty /\ missed # {})
NeverMissedRR == missed \cap RR = {}
NeverMissedPrepared == \A p \in missed : pc[p] # "prepared"
=============================================================================
