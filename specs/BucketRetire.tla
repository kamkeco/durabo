---------------------------- MODULE BucketRetire ----------------------------
(***************************************************************************)
(* Retiring a partition of finished tasks: P2 of                           *)
(* docs/design/upgrades-and-history.md (E17's history layout, designed,    *)
(* not built), with xact_barrier as docs/design/versioning.md section 2.6  *)
(* specifies it and E11's engine round builds it.                          *)
(*                                                                         *)
(* Two buckets on a clock of whole units: b1 = [0, 1), which retires, and  *)
(* b2, the newest, which outlives the run. One task T, a child whose       *)
(* parent waits throughout, so the keep rule keeps T once it's final; T    *)
(* has an idempotency key. Retention is 0, which the queue option allows,  *)
(* so a transition that read the clock at 0 wants b1.                      *)
(*                                                                         *)
(* MVCC: every commit takes the next number, and a snapshot is the number  *)
(* of the last commit it sees. Xids come from a counter, as                *)
(* GetNewTransactionId assigns them; a new snapshot's xmin is the oldest   *)
(* running xid, or else the next xid, as GetSnapshotData computes it.      *)
(*                                                                         *)
(*   W, T's final transition (P1): reads the clock for expire_at when its  *)
(*     transaction starts (now(), or tick's v_now), before its snapshot;   *)
(*     takes the snapshot: a READ COMMITTED call's, the backend's xmin     *)
(*     until the call ends, or a REPEATABLE READ transaction's own or one  *)
(*     imported from E (SET TRANSACTION SNAPSHOT), its xmin until it ends  *)
(*     or prepares; locks T's row, which assigns its xid; under REPEATABLE *)
(*     READ reads the bucket signal (40001 when the sequence differs from  *)
(*     the ack row as its snapshot sees it), and a refused transaction     *)
(*     runs again with a snapshot of its own; looks its bucket up and      *)
(*     inserts T, at a fresh snapshot (READ COMMITTED) or its own:         *)
(*     expire_at's bucket while open, else b2; an insert routed to a       *)
(*     partition being detached fails with 23514 when its snapshot sees    *)
(*     the detach and lands in it otherwise; may PREPARE, in PostgreSQL's  *)
(*     two steps (added to pg_prepared_xacts, then the backend's xid and   *)
(*     xmin cleared); commits, deleting the active row and setting the     *)
(*     reservation's bucket.                                               *)
(*   E, a REPEATABLE READ transaction whose snapshot others import.        *)
(*   R, a reader of T by id: one statement over the active table and the   *)
(*     partitions its snapshot plans over. READ COMMITTED: the statement's *)
(*     snapshot, then its plan, which holds the table only while it runs.  *)
(*     REPEATABLE READ: its own snapshot or E's, the bucket signal read    *)
(*     first, in a step of its own (round 3, Astra's B1: the check and the *)
(*     read are two statements, and anything may run between them), the   *)
(*     table held from the read until it ends.                             *)
(*   tick, at READ COMMITTED: closes b1 once the clock reaches its end, in *)
(*     one transaction whose xid is the mark and which advances the bucket *)
(*     signal; seals b1 through xact_barrier(mark): no backend's xmin at   *)
(*     or before the mark, read one backend at a time in any order (a      *)
(*     backend that fails ends the call, and the next reads them all       *)
(*     again); a new xid as the horizon; no backend's xid, then no         *)
(*     prepared transaction's, older than it; moves T, kept, from b1 to    *)
(*     b2, with its reservation and through the retention guard, the       *)
(*     move's xid the moved mark; marks b1 retiring once T isn't in it,    *)
(*     freezing the mark and advancing the signal.                         *)
(*   the maintainer: xact_barrier(moved mark, p_xids false), the snapshot  *)
(*     step alone, which may start while b1 is still sealed; its result    *)
(*     counts only when the pass began after the retiring committed (its   *)
(*     call read b1 retiring, round 3) and for the mark the retiring froze *)
(*     (the generation fence), and is dropped otherwise;                   *)
(*     then DETACH ... CONCURRENTLY: its first transaction, after which a  *)
(*     snapshot that sees it plans without b1, and its second, which waits *)
(*     for every transaction holding the table (W once it inserted, R once *)
(*     it read).                                                           *)
(*   the key goes once the bucket its reservation names is detached        *)
(*     (idempotency retention after the drop, collapsed to a step).        *)
(*                                                                         *)
(* Not modelled: history rows, P3's pending check and Resume (TaskMove has *)
(* them), several tasks, tasks the keep rule lets go, the history tables'  *)
(* detach, rolled-back closings (the signal's catch-up), timing.           *)
(*                                                                         *)
(* Variants, each a broken design that TLC must catch:                     *)
(*   "clockseal"      b1 sealed once the clock reaches its end (the first  *)
(*                    round's design, review F2): FreshReadOnce;           *)
(*   "xidatmark"      sealing on xmins at or before the mark and xids      *)
(*                    older than it, with no horizon and no signal (round  *)
(*                    2's first text, E11's XidAtMarkRR): FreshReadOnce;   *)
(*   "nowritersignal" the barrier as specified, REPEATABLE READ            *)
(*                    transitions without the signal: FreshReadOnce;       *)
(*   "noreadersignal" REPEATABLE READ readers without the signal: ReadOnce;*)
(*   "nowait"         the detach without the barrier (review F1): ReadOnce;*)
(*   "nofence"        the detach on any barrier result, for an older mark  *)
(*                    or begun while sealed: ReadOnce;                     *)
(*   "sealedbarrier"  a pass begun while b1 was sealed counts when its     *)
(*                    mark is the frozen one (round 2's text, Astra's      *)
(*                    B1: an importer checks the signal before the         *)
(*                    retiring and reads after the detach): ReadOnce;      *)
(*   "leavekey"       the keep-move leaves the reservation behind (review  *)
(*                    F5): KeyHeld;                                        *)
(*   "guardskips"     the retention guard skips the keep-move's delete     *)
(*                    (review F4): FreshReadOnce.                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    WriterIso,   \* W's levels explored: "rc", "rr", "rri" (REPEATABLE READ importing E's snapshot)
    ReaderIso,   \* R's levels explored, the same three
    Variant

Isos == {"rc", "rr", "rri"}
ASSUME WriterIso \subseteq Isos /\ WriterIso \cap {"rc", "rr"} # {}
ASSUME ReaderIso \subseteq Isos /\ ReaderIso \cap {"rc", "rr"} # {}
ASSUME Variant \in {"correct", "clockseal", "xidatmark", "nowritersignal",
                    "noreadersignal", "nowait", "nofence", "sealedbarrier", "leavekey",
                    "guardskips"}

None == "none"
NoRead == 9
Places == {"active", "b1", "b2"}
Buckets == {"b1", "b2"}
Backends == {"w", "e", "r"}
MaxClock == 1
Want(c) == IF c < 1 THEN "b1" ELSE "b2"
Importing == "rri" \in WriterIso \cup ReaderIso
WSignal == Variant \notin {"clockseal", "xidatmark", "nowritersignal"}
RSignal == Variant \notin {"clockseal", "xidatmark", "noreadersignal"}

VARIABLES
    clock, csn, nxid,
    ins, del,      \* ins[p], del[p]: commit numbers of T's row in place p (0: never)
    wpc, wiso, wwant, wsnap, wxmin, wxid, wbxid, wprep, wdest, wrefused, failed,
    epc, esnap, exmin,
    rpc, riso, rsnap, rxmin, rres, rrefused,
    bstate,        \* b1: "open", "closing", "sealed", "retiring"
    closeCsn,      \* the commit from which a lookup passes over b1 (0: not yet)
    cmark,         \* the closing's xid, the seal's mark
    sstep, sseen, shor,                  \* the seal's barrier: step, backends read, horizon
    movedMark, movedCsn, retireCsn, rmark, res, keyHeld,
    dstep, dmark, dseen, dret,           \* the detach's barrier; dret: begun with b1 retiring
    part, detachCsn

wvars == <<wpc, wiso, wwant, wsnap, wxmin, wxid, wbxid, wprep, wdest, wrefused, failed>>
evars == <<epc, esnap, exmin>>
rvars == <<rpc, riso, rsnap, rxmin, rres, rrefused>>
svars == <<bstate, closeCsn, cmark, sstep, sseen, shor>>
kvars == <<movedMark, movedCsn, retireCsn, rmark, res, keyHeld>>
dvars == <<dstep, dmark, dseen, dret, part, detachCsn>>
vars == <<clock, csn, nxid, ins, del, wvars, evars, rvars, svars, kvars, dvars>>

Visible(p, s) == ins[p] # 0 /\ ins[p] <= s /\ (del[p] = 0 \/ del[p] > s)
\* What a statement whose snapshot is s plans over, and routes an insert to.
Readable(p, s) == p # "b1" \/ part = "attached" \/ (part = "detaching" /\ s < detachCsn)
Copies(s) == Cardinality({p \in Places : Visible(p, s) /\ Readable(p, s)})
OpenAt(s) == closeCsn = 0 \/ closeCsn > s
\* W's xid is the only one that stays running across steps.
NewXmin == IF wxid # 0 THEN wxid ELSE nxid
Xmin(b) == CASE b = "w" -> wxmin [] b = "e" -> exmin [] OTHER -> rxmin
Bxid(b) == IF b = "w" THEN wbxid ELSE 0
\* The bucket signal: the sequence's last value, and the ack row as snapshot s sees it.
Seq == (IF closeCsn # 0 THEN 1 ELSE 0) + (IF retireCsn # 0 THEN 1 ELSE 0)
Ack(s) == (IF closeCsn # 0 /\ closeCsn <= s THEN 1 ELSE 0)
          + (IF retireCsn # 0 /\ retireCsn <= s THEN 1 ELSE 0)
WHolds == wpc \in {"inserted", "ended", "prep1", "prepared"}
WReady == (wpc = "inserted" /\ wiso # "rc") \/ wpc = "ended"

TypeOK ==
    /\ clock \in 0..MaxClock /\ csn \in Nat /\ nxid \in Nat
    /\ ins \in [Places -> Nat] /\ del \in [Places -> Nat]
    /\ wpc \in {"idle", "started", "begun", "locked", "checked", "inserted", "ended",
                "prep1", "prepared", "done", "failed"}
    /\ wiso \in Isos /\ wwant \in Buckets \cup {None} /\ wdest \in Buckets \cup {None}
    /\ wsnap \in Nat /\ wxmin \in Nat /\ wxid \in Nat /\ wbxid \in Nat
    /\ wprep \in BOOLEAN /\ wrefused \in BOOLEAN /\ failed \in BOOLEAN
    /\ epc \in {"idle", "run", "done"} /\ esnap \in Nat /\ exmin \in Nat
    /\ rpc \in {"idle", "begun", "checked", "read", "done"} /\ riso \in Isos
    /\ rsnap \in Nat /\ rxmin \in Nat /\ rres \in Nat /\ rrefused \in BOOLEAN
    /\ bstate \in {"open", "closing", "sealed", "retiring"}
    /\ closeCsn \in Nat /\ cmark \in Nat /\ sstep \in {"idle", "snap", "xids", "done"}
    /\ sseen \subseteq Backends /\ shor \in Nat
    /\ movedMark \in Nat /\ movedCsn \in Nat /\ retireCsn \in Nat /\ rmark \in Nat
    /\ res \in Buckets \cup {None} /\ keyHeld \in BOOLEAN
    /\ dstep \in {"idle", "scan", "passed"} /\ dmark \in Nat /\ dseen \subseteq Backends
    /\ dret \in BOOLEAN
    /\ part \in {"attached", "detaching", "detached"} /\ detachCsn \in Nat

Init ==
    /\ clock = 0 /\ csn = 1 /\ nxid = 1
    /\ ins = [p \in Places |-> IF p = "active" THEN 1 ELSE 0]
    /\ del = [p \in Places |-> 0]
    /\ wpc = "idle" /\ wiso = "rc" /\ wwant = None /\ wsnap = 0 /\ wxmin = 0 /\ wxid = 0
    /\ wbxid = 0 /\ wprep = FALSE /\ wdest = None /\ wrefused = FALSE /\ failed = FALSE
    /\ epc = "idle" /\ esnap = 0 /\ exmin = 0
    /\ rpc = "idle" /\ riso = "rc" /\ rsnap = 0 /\ rxmin = 0 /\ rres = NoRead
    /\ rrefused = FALSE
    /\ bstate = "open" /\ closeCsn = 0 /\ cmark = 0 /\ sstep = "idle" /\ sseen = {}
    /\ shor = 0
    /\ movedMark = 0 /\ movedCsn = 0 /\ retireCsn = 0 /\ rmark = 0 /\ res = None
    /\ keyHeld = TRUE
    /\ dstep = "idle" /\ dmark = 0 /\ dseen = {} /\ dret = FALSE /\ part = "attached"
    /\ detachCsn = 0

(* W, T's final transition *)

WStart ==
    /\ wpc = "idle"
    /\ wpc' = "started" /\ wwant' = Want(clock)
    /\ UNCHANGED <<clock, csn, nxid, ins, del, wiso, wsnap, wxmin, wxid, wbxid, wprep,
                   wdest, wrefused, failed, evars, rvars, svars, kvars, dvars>>

WSnap(iso) ==
    /\ wpc = "started" /\ iso \in WriterIso
    /\ iso = "rri" => (epc = "run" /\ ~wrefused)
    /\ wpc' = "begun" /\ wiso' = iso
    /\ wsnap' = IF iso = "rri" THEN esnap ELSE csn
    /\ wxmin' = IF iso = "rri" THEN exmin ELSE NewXmin
    /\ UNCHANGED <<clock, csn, nxid, ins, del, wwant, wxid, wbxid, wprep, wdest, wrefused,
                   failed, evars, rvars, svars, kvars, dvars>>

WLock ==
    /\ wpc = "begun"
    /\ wpc' = "locked" /\ wxid' = nxid /\ wbxid' = nxid /\ nxid' = nxid + 1
    /\ UNCHANGED <<clock, csn, ins, del, wiso, wwant, wsnap, wxmin, wprep, wdest, wrefused,
                   failed, evars, rvars, svars, kvars, dvars>>

WCheck ==
    /\ wpc = "locked"
    /\ IF wiso # "rc" /\ WSignal /\ Seq # Ack(wsnap)
       THEN \* 40001: the transaction rolls back, and runs again
            /\ wpc' = "idle" /\ wxid' = 0 /\ wbxid' = 0 /\ wxmin' = 0 /\ wrefused' = TRUE
       ELSE /\ wpc' = "checked" /\ UNCHANGED <<wxid, wbxid, wxmin, wrefused>>
    /\ UNCHANGED <<clock, csn, nxid, ins, del, wiso, wwant, wsnap, wprep, wdest, failed,
                   evars, rvars, svars, kvars, dvars>>

WInsert ==
    /\ wpc = "checked"
    /\ LET s == IF wiso = "rc" THEN csn ELSE wsnap
           dest == IF wwant = "b1" /\ OpenAt(s) THEN "b1" ELSE "b2"
       IN IF Readable(dest, s)
          THEN /\ wpc' = "inserted" /\ wdest' = dest
               /\ UNCHANGED <<wxid, wbxid, wxmin, failed>>
          ELSE \* 23514, no partition for the row: the transaction rolls back
               /\ wpc' = "failed" /\ failed' = TRUE /\ wxid' = 0 /\ wbxid' = 0 /\ wxmin' = 0
               /\ UNCHANGED wdest
    /\ UNCHANGED <<clock, csn, nxid, ins, del, wiso, wwant, wsnap, wprep, wrefused,
                   evars, rvars, svars, kvars, dvars>>

WCallEnd ==
    /\ wpc = "inserted" /\ wiso = "rc"
    /\ wpc' = "ended" /\ wxmin' = 0
    /\ UNCHANGED <<clock, csn, nxid, ins, del, wiso, wwant, wsnap, wxid, wbxid, wprep,
                   wdest, wrefused, failed, evars, rvars, svars, kvars, dvars>>

WPrep1 ==
    /\ WReady
    /\ wpc' = "prep1" /\ wprep' = TRUE
    /\ UNCHANGED <<clock, csn, nxid, ins, del, wiso, wwant, wsnap, wxmin, wxid, wbxid,
                   wdest, wrefused, failed, evars, rvars, svars, kvars, dvars>>

WPrep2 ==
    /\ wpc = "prep1"
    /\ wpc' = "prepared" /\ wbxid' = 0 /\ wxmin' = 0
    /\ UNCHANGED <<clock, csn, nxid, ins, del, wiso, wwant, wsnap, wxid, wprep, wdest,
                   wrefused, failed, evars, rvars, svars, kvars, dvars>>

WCommit ==
    /\ WReady \/ wpc = "prepared"
    /\ csn' = csn + 1
    /\ ins' = [ins EXCEPT ![wdest] = csn + 1]
    /\ del' = [del EXCEPT !["active"] = csn + 1]
    /\ res' = wdest
    /\ wpc' = "done" /\ wxid' = 0 /\ wbxid' = 0 /\ wxmin' = 0 /\ wprep' = FALSE
    /\ UNCHANGED <<clock, nxid, wiso, wwant, wsnap, wdest, wrefused, failed, evars, rvars,
                   svars, movedMark, movedCsn, retireCsn, rmark, keyHeld, dvars>>

(* E, the exporter *)

EBegin ==
    /\ Importing /\ epc = "idle"
    /\ epc' = "run" /\ esnap' = csn /\ exmin' = NewXmin
    /\ UNCHANGED <<clock, csn, nxid, ins, del, wvars, rvars, svars, kvars, dvars>>

EEnd ==
    /\ epc = "run"
    /\ epc' = "done" /\ exmin' = 0
    /\ UNCHANGED <<clock, csn, nxid, ins, del, esnap, wvars, rvars, svars, kvars, dvars>>

(* R, the reader *)

RBegin(iso) ==
    /\ rpc = "idle" /\ iso \in ReaderIso
    /\ iso = "rri" => (epc = "run" /\ ~rrefused)
    /\ rpc' = "begun" /\ riso' = iso
    /\ rsnap' = IF iso = "rri" THEN esnap ELSE csn
    /\ rxmin' = IF iso = "rri" THEN exmin ELSE NewXmin
    /\ UNCHANGED <<clock, csn, nxid, ins, del, rres, rrefused, wvars, evars, svars, kvars,
                   dvars>>

\* The bucket signal, a statement of its own (a READ COMMITTED reader reads none).
RCheck ==
    /\ rpc = "begun"
    /\ IF riso # "rc" /\ RSignal /\ Seq # Ack(rsnap)
       THEN /\ rpc' = "idle" /\ rxmin' = 0 /\ rrefused' = TRUE
       ELSE /\ rpc' = "checked" /\ UNCHANGED <<rxmin, rrefused>>
    /\ UNCHANGED <<clock, csn, nxid, ins, del, rres, riso, rsnap, wvars, evars, svars, kvars,
                   dvars>>

\* The read, in a later statement: whatever ran since the check.
RRead ==
    /\ rpc = "checked"
    /\ rres' = Copies(rsnap)
    /\ rpc' = IF riso = "rc" THEN "done" ELSE "read"
    /\ rxmin' = IF riso = "rc" THEN 0 ELSE rxmin
    /\ UNCHANGED <<clock, csn, nxid, ins, del, rrefused, riso, rsnap, wvars, evars, svars,
                   kvars, dvars>>

REnd ==
    /\ rpc = "read"
    /\ rpc' = "done" /\ rxmin' = 0
    /\ UNCHANGED <<clock, csn, nxid, ins, del, riso, rsnap, rres, rrefused, wvars, evars,
                   svars, kvars, dvars>>

(* tick *)

Tick ==
    /\ clock < MaxClock /\ clock' = clock + 1
    /\ UNCHANGED <<csn, nxid, ins, del, wvars, evars, rvars, svars, kvars, dvars>>

Close ==
    /\ Variant # "clockseal" /\ bstate = "open" /\ clock >= 1
    /\ bstate' = "closing" /\ csn' = csn + 1 /\ closeCsn' = csn + 1
    /\ cmark' = nxid /\ nxid' = nxid + 1
    /\ UNCHANGED <<clock, ins, del, sstep, sseen, shor, wvars, evars, rvars, kvars, dvars>>

ClockSeal ==
    /\ Variant = "clockseal" /\ bstate = "open" /\ clock >= 1
    /\ bstate' = "sealed" /\ csn' = csn + 1 /\ closeCsn' = csn + 1
    /\ UNCHANGED <<clock, nxid, ins, del, cmark, sstep, sseen, shor, wvars, evars, rvars,
                   kvars, dvars>>

SealStart ==
    /\ bstate = "closing" /\ sstep = "idle"
    /\ sstep' = "snap" /\ sseen' = {}
    /\ UNCHANGED <<clock, csn, nxid, ins, del, bstate, closeCsn, cmark, shor, wvars, evars,
                   rvars, kvars, dvars>>

\* Step 2 for one backend; "xidatmark" tests its xid against the mark too.
SealSnap(b) ==
    /\ sstep = "snap" /\ b \notin sseen
    /\ sseen' = IF (Xmin(b) # 0 /\ Xmin(b) <= cmark)
                   \/ (Variant = "xidatmark" /\ Bxid(b) # 0 /\ Bxid(b) < cmark)
                THEN {} ELSE sseen \cup {b}
    /\ UNCHANGED <<clock, csn, nxid, ins, del, bstate, closeCsn, cmark, sstep, shor, wvars,
                   evars, rvars, kvars, dvars>>

\* Step 3: a new xid, in a call that holds none.
SealHorizon ==
    /\ sstep = "snap" /\ sseen = Backends /\ Variant # "xidatmark"
    /\ sstep' = "xids" /\ sseen' = {} /\ shor' = nxid /\ nxid' = nxid + 1
    /\ UNCHANGED <<clock, csn, ins, del, bstate, closeCsn, cmark, wvars, evars, rvars, kvars,
                   dvars>>

\* Step 4, pg_stat_activity: one backend.
SealXid(b) ==
    /\ sstep = "xids" /\ b \notin sseen
    /\ sseen' = IF Bxid(b) # 0 /\ Bxid(b) < shor THEN {} ELSE sseen \cup {b}
    /\ UNCHANGED <<clock, csn, nxid, ins, del, bstate, closeCsn, cmark, sstep, shor, wvars,
                   evars, rvars, kvars, dvars>>

\* Step 4, pg_prepared_xacts, read after the backends; "xidatmark" against the mark.
SealPrepared ==
    /\ sseen = Backends
    /\ sstep = "xids" \/ (sstep = "snap" /\ Variant = "xidatmark")
    /\ LET bound == IF sstep = "xids" THEN shor ELSE cmark
       IN IF wprep /\ wxid < bound
          THEN /\ sseen' = {} /\ UNCHANGED <<bstate, sstep>>
          ELSE /\ bstate' = "sealed" /\ sstep' = "done" /\ UNCHANGED sseen
    /\ UNCHANGED <<clock, csn, nxid, ins, del, closeCsn, cmark, shor, wvars, evars, rvars,
                   kvars, dvars>>

KeepMove ==
    /\ bstate = "sealed" /\ Visible("b1", csn) /\ ins["b2"] = 0
    /\ csn' = csn + 1
    /\ ins' = [ins EXCEPT !["b2"] = csn + 1]
    /\ del' = IF Variant = "guardskips" THEN del ELSE [del EXCEPT !["b1"] = csn + 1]
    /\ res' = IF Variant = "leavekey" THEN res ELSE "b2"
    /\ movedMark' = nxid /\ nxid' = nxid + 1 /\ movedCsn' = csn + 1
    /\ UNCHANGED <<clock, retireCsn, rmark, keyHeld, wvars, evars, rvars, svars, dvars>>

Retire ==
    /\ bstate = "sealed" /\ ~Visible("b1", csn)
    /\ bstate' = "retiring" /\ csn' = csn + 1 /\ retireCsn' = csn + 1 /\ rmark' = movedMark
    /\ UNCHANGED <<clock, nxid, ins, del, closeCsn, cmark, sstep, sseen, shor, movedMark,
                   movedCsn, res, keyHeld, wvars, evars, rvars, dvars>>

(* the maintainer *)

\* The call reads b1's row once, unlocked: its state and mark, then scans.
DStart ==
    /\ Variant # "nowait" /\ dstep = "idle" /\ part = "attached"
    /\ bstate \in {"sealed", "retiring"}
    /\ dstep' = "scan" /\ dmark' = movedMark /\ dseen' = {}
    /\ dret' = (bstate = "retiring")
    /\ UNCHANGED <<clock, csn, nxid, ins, del, part, detachCsn, wvars, evars, rvars, svars,
                   kvars>>

DSnap(b) ==
    /\ dstep = "scan" /\ b \notin dseen
    /\ dseen' = IF Xmin(b) # 0 /\ Xmin(b) <= dmark THEN {} ELSE dseen \cup {b}
    /\ UNCHANGED <<clock, csn, nxid, ins, del, dstep, dmark, dret, part, detachCsn, wvars,
                   evars, rvars, svars, kvars>>

DPass ==
    /\ dstep = "scan" /\ dseen = Backends
    /\ dstep' = "passed"
    /\ UNCHANGED <<clock, csn, nxid, ins, del, dmark, dseen, dret, part, detachCsn, wvars,
                   evars, rvars, svars, kvars>>

\* A result counts for the mark the retiring froze, from a pass begun after
\* the retiring committed ("sealedbarrier": round 2, the mark alone).
Counts == dmark = rmark /\ (dret \/ Variant = "sealedbarrier")

\* The fence: any other result is dropped, and the barrier starts again.
DRestart ==
    /\ Variant # "nofence" /\ dstep = "passed" /\ bstate = "retiring" /\ ~Counts
    /\ dstep' = "idle"
    /\ UNCHANGED <<clock, csn, nxid, ins, del, dmark, dseen, dret, part, detachCsn, wvars,
                   evars, rvars, svars, kvars>>

DetachBegin ==
    /\ bstate = "retiring" /\ part = "attached"
    /\ \/ Variant = "nowait"
       \/ dstep = "passed" /\ (Variant = "nofence" \/ Counts)
    /\ part' = "detaching" /\ csn' = csn + 1 /\ detachCsn' = csn + 1
    /\ UNCHANGED <<clock, nxid, ins, del, dstep, dmark, dseen, dret, wvars, evars, rvars,
                   svars, kvars>>

DetachFinish ==
    /\ part = "detaching" /\ ~WHolds /\ rpc # "read"
    /\ part' = "detached"
    /\ UNCHANGED <<clock, csn, nxid, ins, del, dstep, dmark, dseen, dret, detachCsn, wvars,
                   evars, rvars, svars, kvars>>

FreeKey ==
    /\ keyHeld /\ res = "b1" /\ part = "detached"
    /\ keyHeld' = FALSE
    /\ UNCHANGED <<clock, csn, nxid, ins, del, movedMark, movedCsn, retireCsn, rmark, res,
                   wvars, evars, rvars, svars, dvars>>

Terminal ==
    /\ wpc \in {"done", "failed"} /\ epc # "run" /\ rpc = "done" /\ clock = MaxClock
    /\ part = "detached" /\ ~(keyHeld /\ res = "b1")
Finished == Terminal /\ UNCHANGED vars

Next ==
    \/ WStart \/ (\E iso \in Isos : WSnap(iso)) \/ WLock \/ WCheck \/ WInsert \/ WCallEnd
    \/ WPrep1 \/ WPrep2 \/ WCommit
    \/ EBegin \/ EEnd
    \/ (\E iso \in Isos : RBegin(iso)) \/ RCheck \/ RRead \/ REnd
    \/ Tick \/ Close \/ ClockSeal \/ SealStart \/ SealHorizon \/ SealPrepared
    \/ (\E b \in Backends : SealSnap(b) \/ SealXid(b) \/ DSnap(b))
    \/ KeepMove \/ Retire
    \/ DStart \/ DPass \/ DRestart \/ DetachBegin \/ DetachFinish \/ FreeKey
    \/ Finished

\* Every transaction ends, and tick and the maintainer keep running.
Fairness ==
    /\ WF_vars(WStart) /\ WF_vars(\E iso \in Isos : WSnap(iso)) /\ WF_vars(WLock)
    /\ WF_vars(WCheck) /\ WF_vars(WInsert) /\ WF_vars(WCallEnd) /\ WF_vars(WPrep2)
    /\ WF_vars(WCommit) /\ WF_vars(EEnd)
    /\ WF_vars(\E iso \in Isos : RBegin(iso)) /\ WF_vars(RCheck) /\ WF_vars(RRead)
    /\ WF_vars(REnd)
    /\ WF_vars(Tick) /\ WF_vars(Close) /\ WF_vars(ClockSeal) /\ WF_vars(SealStart)
    /\ WF_vars(SealHorizon) /\ WF_vars(SealPrepared)
    /\ \A b \in Backends : WF_vars(SealSnap(b)) /\ WF_vars(SealXid(b)) /\ WF_vars(DSnap(b))
    /\ WF_vars(KeepMove) /\ WF_vars(Retire) /\ WF_vars(DStart) /\ WF_vars(DPass)
    /\ WF_vars(DRestart) /\ WF_vars(DetachBegin) /\ WF_vars(DetachFinish)

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

\* T, kept throughout, is found exactly once by a fresh read: never lost
\* with b1, never in two places.
FreshReadOnce == Copies(csn) = 1

\* A read finds T exactly once, however old its snapshot.
ReadOnce == rres \in {NoRead, 1}

\* No final transition fails for want of its partition.
NoTransitionFails == ~failed

\* A reservation names its task's bucket.
ReservationFollowsTask == wpc = "done" => \A b \in Buckets : Visible(b, csn) => res = b

\* A key is never freed while its task exists (T exists throughout).
KeyHeld == keyHeld

\* b1 goes.
EventuallyDetached == <>(part = "detached")

(***************************************************************************)
(* Reachability witnesses: each must be violated on a correct              *)
(* configuration, which shows the model reaches the case.                  *)
(***************************************************************************)

\* Sealing waited for a transition that chose b1.
NeverSealWaited == ~(sstep \in {"snap", "xids"} /\ WHolds /\ wdest = "b1")
\* A transition that wanted b1 went to b2, b1 being closed.
NeverRoutedPast == ~(wpc = "done" /\ wwant = "b1" /\ wdest = "b2")
\* The signal refused a transition, and a reader.
NeverWriterRefused == ~wrefused
NeverReaderRefused == ~rrefused
\* Sealing waited, at its last read, for a prepared transition.
NeverPreparedWait == ~(sstep = "xids" /\ sseen = Backends /\ wprep /\ wxid < shor)
\* A reader whose snapshot predates the keep-move found T.
NeverOldSnapshotRead == ~(rres = 1 /\ movedCsn # 0 /\ rsnap < movedCsn)
\* The detach's barrier passed with a result the fence drops: begun while b1
\* was sealed, or for a mark the retiring then moved past.
NeverFenced == ~(dstep = "passed" /\ bstate = "retiring" /\ ~Counts)
\* T was moved out of b1, which was then detached.
NeverKeptThenDetached == ~(movedCsn # 0 /\ part = "detached")

=============================================================================
