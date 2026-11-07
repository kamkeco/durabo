--------------------------- MODULE RetentionFence ---------------------------
(***************************************************************************)
(* The row-delete cursor's horizon (E17's history layout, "Retention per   *)
(* queue inside a bucket", docs/design/upgrades-and-history.md, round 4,   *)
(* Astra's B3-R3), designed, not built: judged by what an ordinary owner   *)
(* sees (other logins' backend_xid and backend_xmin, pg_prepared_xacts),   *)
(* never by their xact_start, which it sees as null.                       *)
(*                                                                         *)
(* A final transition F fixes its row's expire_at when its transaction     *)
(* begins (retention 0, the worst case) and may commit long after. Another *)
(* transition commits a row with a later expire_at. The cursor deletes     *)
(* due rows past its position up to the settled fence, and never looks     *)
(* behind its position again.                                              *)
(*                                                                         *)
(*   the fence: tick publishes the next fence (its time) in a transaction  *)
(*     whose xid is the mark, advancing the retention signal; then         *)
(*     xact_barrier(mark): no backend's xmin at or before the mark, read   *)
(*     one backend at a time; a new xid as the horizon; no backend's xid,  *)
(*     then no prepared transaction's, older than it; only then does the   *)
(*     fence settle at the published time;                                 *)
(*   F's registration: after its row lock gives it an xid, it writes its   *)
(*     row and, when its expire_at is at or before the published fence it  *)
(*     reads, a deferral in the same transaction; at REPEATABLE READ also  *)
(*     when the signal it reads differs from its snapshot's;               *)
(*   the pass: due deferrals, then the seek from the cursor to the fence.  *)
(*                                                                         *)
(* F runs at READ COMMITTED (the call's snapshot holds the backend's xmin  *)
(* from the call's start to its end; idle between statements, it has none) *)
(* or REPEATABLE READ (its own snapshot, or one imported from an exporter  *)
(* E while E is open), and may prepare, in PostgreSQL's two steps.         *)
(*                                                                         *)
(* Variants, each a broken design TLC must catch with NoLeftBehind:        *)
(*   "xactstart" round 3's horizon, the oldest xact_start of the other     *)
(*               backends, which an ordinary owner sees as null and skips  *)
(*               (Astra's hidden_xact_start_late_commit);                  *)
(*   "xidonly"   the barrier alone, no registration: F began, idle with no *)
(*               xid and no xmin, before the fence;                        *)
(*   "nobarrier" the registration alone, the fence settled at once;        *)
(*   "nosignal"  no signal at REPEATABLE READ: F imports a snapshot older  *)
(*               than the fence after the barrier read its backend.        *)
(***************************************************************************)
EXTENDS Naturals, Integers, Sequences, FiniteSets

CONSTANTS Variant, Levels, Max
ASSUME Variant \in {"correct", "xactstart", "xidonly", "nobarrier", "nosignal"}
ASSUME Levels \subseteq {"RC", "RR", "RRimport"} /\ Levels # {}

VARIABLES
    now, nextXid, cn,
    fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn,
    epc, esnap, exmin,
    ocn, opos,
    pubs, sig,
    pstate, mark, horizon, bsn, fence,
    cur, deleted, waitedXid, waitedXmin

vars == <<now, nextXid, cn, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc, esnap,
          exmin, ocn, opos, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted,
          waitedXid, waitedXmin>>

NegInf == -1
Backends == {"F", "E"}

Init ==
    /\ now = 0 /\ nextXid = 1 /\ cn = 0
    /\ fpc = "idle" /\ flevel = "RC" /\ fT = 0 /\ fsnap = 0 /\ fxmin = 0 /\ fxid = 0
    /\ fprep = 0 /\ freg = FALSE /\ fcn = 0
    /\ epc = "idle" /\ esnap = 0 /\ exmin = 0
    /\ ocn = 0 /\ opos = 0
    /\ pubs = <<>> /\ sig = 0
    /\ pstate = "settled" /\ mark = 0 /\ horizon = 0 /\ bsn = {} /\ fence = NegInf
    /\ cur = <<NegInf, 0>> /\ deleted = {} /\ waitedXid = FALSE /\ waitedXmin = FALSE

\* The published fence and the signal as a snapshot taken at commit number s sees them.
SeenIdx(s) == {i \in 1..Len(pubs) : pubs[i][1] <= s}
SeenPub(s) == IF SeenIdx(s) = {} THEN NegInf
              ELSE pubs[CHOOSE i \in SeenIdx(s) : \A j \in SeenIdx(s) : j <= i][2]
SeenSig(s) == Cardinality(SeenIdx(s))
Published == SeenPub(cn)

\* (expire_at, id) ordering, the cursor's key.
After(p, id, c) == p > c[1] \/ (p = c[1] /\ id > c[2])

Tick ==
    /\ now < Max /\ now' = now + 1
    /\ UNCHANGED <<nextXid, cn, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc, esnap,
                   exmin, ocn, opos, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted,
                   waitedXid, waitedXmin>>

\* ---- F, the late final transition ----

\* BEGIN, and its first statement fixes expire_at = now() (retention 0); no snapshot held yet
\* at READ COMMITTED once the statement ends; none taken yet at REPEATABLE READ.
FBegin ==
    /\ fpc = "idle"
    /\ \E l \in Levels : flevel' = l
    /\ fT' = now /\ fpc' = "begun"
    /\ UNCHANGED <<now, nextXid, cn, fsnap, fxmin, fxid, fprep, freg, fcn, epc, esnap, exmin, ocn,
                   opos, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted, waitedXid,
                   waitedXmin>>

\* REPEATABLE READ: the transaction's snapshot, its own or E's, held until it ends or prepares.
FSnap ==
    /\ fpc = "begun" /\ flevel # "RC"
    /\ IF flevel = "RRimport"
       THEN epc = "open" /\ fsnap' = esnap /\ fxmin' = exmin
       ELSE fsnap' = cn /\ fxmin' = nextXid
    /\ fpc' = "snap"
    /\ UNCHANGED <<now, nextXid, cn, flevel, fT, fxid, fprep, freg, fcn, epc, esnap, exmin, ocn,
                   opos, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted, waitedXid,
                   waitedXmin>>

\* An import once E has ended fails, and F's transaction rolls back with nothing written.
FImportFails ==
    /\ fpc = "begun" /\ flevel = "RRimport" /\ epc = "closed"
    /\ fpc' = "done"
    /\ UNCHANGED <<now, nextXid, cn, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc, esnap,
                   exmin, ocn, opos, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted,
                   waitedXid, waitedXmin>>

\* The engine call: at READ COMMITTED its snapshot holds the backend's xmin from here; its first
\* statement locks T's row, which assigns the xid.
FLock ==
    /\ \/ fpc = "begun" /\ flevel = "RC"
       \/ fpc = "snap"
    /\ fxmin' = IF flevel = "RC" THEN nextXid ELSE fxmin
    /\ fxid' = nextXid /\ nextXid' = nextXid + 1
    /\ fpc' = "locked"
    /\ UNCHANGED <<now, cn, flevel, fT, fsnap, fprep, freg, fcn, epc, esnap, exmin, ocn, opos, pubs,
                   sig, pstate, mark, horizon, bsn, fence, cur, deleted, waitedXid, waitedXmin>>

\* A later statement writes the row and reads the fence (and at REPEATABLE READ the signal):
\* READ COMMITTED reads what is committed now; REPEATABLE READ its snapshot. The call ends, so a
\* READ COMMITTED backend holds no xmin after it.
FWrite ==
    /\ fpc = "locked"
    /\ LET seen  == IF flevel = "RC" THEN Published ELSE SeenPub(fsnap)
           stale == flevel # "RC" /\ Variant # "nosignal" /\ sig # SeenSig(fsnap)
       IN freg' = (Variant \notin {"xactstart", "xidonly"} /\ (fT <= seen \/ stale))
    /\ fxmin' = IF flevel = "RC" THEN 0 ELSE fxmin
    /\ fpc' = "written"
    /\ UNCHANGED <<now, nextXid, cn, flevel, fT, fsnap, fxid, fprep, fcn, epc, esnap, exmin, ocn,
                   opos, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted, waitedXid,
                   waitedXmin>>

\* PREPARE TRANSACTION: the prepared transaction is added, then the backend's xid and xmin cleared.
FPrepare1 ==
    /\ fpc = "written" /\ fprep' = fxid /\ fpc' = "preparing"
    /\ UNCHANGED <<now, nextXid, cn, flevel, fT, fsnap, fxmin, fxid, freg, fcn, epc, esnap, exmin,
                   ocn, opos, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted, waitedXid,
                   waitedXmin>>
FPrepare2 ==
    /\ fpc = "preparing" /\ fxid' = 0 /\ fxmin' = 0 /\ fpc' = "prepared"
    /\ UNCHANGED <<now, nextXid, cn, flevel, fT, fsnap, fprep, freg, fcn, epc, esnap, exmin, ocn,
                   opos, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted, waitedXid,
                   waitedXmin>>

\* COMMIT (or COMMIT PREPARED): the row, and the deferral if registered, become visible.
FCommit ==
    /\ fpc \in {"written", "prepared"}
    /\ cn' = cn + 1 /\ fcn' = cn + 1
    /\ fxid' = 0 /\ fxmin' = 0 /\ fprep' = 0 /\ fpc' = "done"
    /\ UNCHANGED <<now, nextXid, flevel, fT, fsnap, freg, epc, esnap, exmin, ocn, opos, pubs, sig,
                   pstate, mark, horizon, bsn, fence, cur, deleted, waitedXid, waitedXmin>>

\* ---- E, a REPEATABLE READ transaction exporting its snapshot ----
EOpen ==
    /\ "RRimport" \in Levels /\ epc = "idle"
    /\ esnap' = cn /\ exmin' = nextXid /\ epc' = "open"
    /\ UNCHANGED <<now, nextXid, cn, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, ocn,
                   opos, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted, waitedXid,
                   waitedXmin>>
EClose ==
    /\ epc = "open" /\ exmin' = 0 /\ epc' = "closed"
    /\ UNCHANGED <<now, nextXid, cn, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, esnap,
                   ocn, opos, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted, waitedXid,
                   waitedXmin>>

\* ---- another final transition, committed in one step, expire_at later than F's ----
Other ==
    /\ ocn = 0 /\ now >= 1
    /\ cn' = cn + 1 /\ ocn' = cn + 1 /\ opos' = now
    /\ UNCHANGED <<now, nextXid, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc, esnap,
                   exmin, pubs, sig, pstate, mark, horizon, bsn, fence, cur, deleted, waitedXid,
                   waitedXmin>>

\* ---- tick: the fence ----

\* Publishes the next fence in a transaction of its own: its xid the mark, the signal advanced.
Publish ==
    /\ Variant # "xactstart" /\ pstate = "settled" /\ now > fence
    /\ pubs' = Append(pubs, <<cn + 1, now>>) /\ cn' = cn + 1 /\ sig' = sig + 1
    /\ mark' = nextXid /\ nextXid' = nextXid + 1
    /\ IF Variant = "nobarrier"
       THEN fence' = now /\ pstate' = "settled"
       ELSE fence' = fence /\ pstate' = "snap"
    /\ bsn' = {} /\ horizon' = 0
    /\ UNCHANGED <<now, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc, esnap, exmin,
                   ocn, opos, cur, deleted, waitedXid, waitedXmin>>

\* Round 3: the horizon is the oldest xact_start among the other backends, every one of which
\* an ordinary owner sees as null, so the pass's own time.
HorizonXactStart ==
    /\ Variant = "xactstart" /\ fence < now /\ fence' = now
    /\ UNCHANGED <<now, nextXid, cn, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc,
                   esnap, exmin, ocn, opos, pubs, sig, pstate, mark, horizon, bsn, cur, deleted,
                   waitedXid, waitedXmin>>

Xmin(b) == IF b = "F" THEN fxmin ELSE exmin

\* xact_barrier's snapshot step, one backend at a time: one at or before the mark ends the call,
\* and the next call reads them all again.
BarrierSnap ==
    /\ pstate = "snap"
    /\ \E b \in Backends \ bsn :
         IF Xmin(b) # 0 /\ Xmin(b) <= mark
         THEN bsn' = {} /\ waitedXmin' = (waitedXmin \/ b = "F")
         ELSE bsn' = bsn \cup {b} /\ waitedXmin' = waitedXmin
    /\ UNCHANGED <<now, nextXid, cn, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc,
                   esnap, exmin, ocn, opos, pubs, sig, pstate, mark, horizon, fence, cur, deleted,
                   waitedXid>>

BarrierHorizon ==
    /\ pstate = "snap" /\ bsn = Backends
    /\ horizon' = nextXid /\ nextXid' = nextXid + 1 /\ pstate' = "xids"
    /\ UNCHANGED <<now, cn, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc, esnap,
                   exmin, ocn, opos, pubs, sig, mark, bsn, fence, cur, deleted, waitedXid,
                   waitedXmin>>

\* No backend's xid older than the horizon (F's is the one there may be), then no prepared one.
BarrierXids ==
    /\ pstate = "xids"
    /\ IF fxid # 0 /\ fxid < horizon
       THEN waitedXid' = TRUE /\ pstate' = pstate
       ELSE waitedXid' = waitedXid /\ pstate' = "prepared"
    /\ UNCHANGED <<now, nextXid, cn, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc,
                   esnap, exmin, ocn, opos, pubs, sig, mark, horizon, bsn, fence, cur, deleted,
                   waitedXmin>>

BarrierPrepared ==
    /\ pstate = "prepared"
    /\ IF fprep # 0 /\ fprep < horizon
       THEN pstate' = "xids" /\ waitedXid' = TRUE /\ fence' = fence
       ELSE pstate' = "settled" /\ waitedXid' = waitedXid /\ fence' = Published
    /\ UNCHANGED <<now, nextXid, cn, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc,
                   esnap, exmin, ocn, opos, pubs, sig, mark, horizon, bsn, cur, deleted,
                   waitedXmin>>

\* ---- tick: the pass, one READ COMMITTED transaction ----
\* Rows: 1 is F's, 2 the other's. Due deferrals first, then the seek past the cursor up to the
\* settled fence; the cursor moves to the last row the seek deleted.
Committed(id) == IF id = 1 THEN fcn # 0 ELSE ocn # 0
Pos(id) == IF id = 1 THEN fT ELSE opos
Live(id) == Committed(id) /\ id \notin deleted
Deferred(id) == id = 1 /\ fcn # 0 /\ freg

Pass ==
    /\ LET seek  == {id \in {1, 2} : Live(id) /\ After(Pos(id), id, cur) /\ Pos(id) <= fence}
           defer == {id \in {1, 2} : Live(id) /\ Deferred(id)}
           last  == CHOOSE id \in seek : \A j \in seek : ~After(Pos(j), j, <<Pos(id), id>>)
       IN /\ seek \cup defer # {}
          /\ deleted' = deleted \cup seek \cup defer
          /\ cur' = IF seek = {} THEN cur ELSE <<Pos(last), last>>
    /\ UNCHANGED <<now, nextXid, cn, fpc, flevel, fT, fsnap, fxmin, fxid, fprep, freg, fcn, epc,
                   esnap, exmin, ocn, opos, pubs, sig, pstate, mark, horizon, bsn, fence,
                   waitedXid, waitedXmin>>

Terminal == fpc = "done" /\ epc # "open" /\ now = Max
Done == Terminal /\ UNCHANGED vars

Next ==
    \/ Tick \/ FBegin \/ FSnap \/ FImportFails \/ FLock \/ FWrite \/ FPrepare1 \/ FPrepare2 \/ FCommit
    \/ EOpen \/ EClose \/ Other
    \/ Publish \/ HorizonXactStart \/ BarrierSnap \/ BarrierHorizon \/ BarrierXids
    \/ BarrierPrepared \/ Pass \/ Done

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

TypeOK ==
    /\ now \in 0..Max /\ fence \in NegInf..Max /\ freg \in BOOLEAN
    /\ pstate \in {"settled", "snap", "xids", "prepared"} /\ deleted \subseteq {1, 2}

\* No committed row the cursor has passed is left behind, unless a deferral names it: the pass
\* never looks behind its cursor again.
NoLeftBehind ==
    \A id \in {1, 2} : Live(id) => (After(Pos(id), id, cur) \/ Deferred(id))

\* Witnesses, each violated on the correct configuration.
\* F's row, committed behind the cursor, deleted through its deferral.
NeverDeletedFromDeferral == ~(1 \in deleted /\ freg /\ ~After(fT, 1, cur))
\* The barrier waited for F's xid (or its prepared transaction).
NeverWaitedForXid == ~waitedXid
\* The barrier waited for F's snapshot.
NeverWaitedForXmin == ~waitedXmin
\* F registered because its snapshot's signal was stale.
NeverStaleRegistered == ~(freg /\ flevel # "RC" /\ SeenPub(fsnap) < fT)
\* Both rows deleted.
NeverBothDeleted == deleted # {1, 2}

=============================================================================
