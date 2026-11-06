----------------------------- MODULE StreamCursor -----------------------------
(***************************************************************************)
(* A task's stream (E22, docs/design/agents.md 2.3, a design not built     *)
(* yet): chunks appended by the lease holder's calls, several at once (a   *)
(* gather of streaming calls, each on a connection of its own), and read  *)
(* by readers that keep only a cursor, the last position they received,   *)
(* across reconnects. stream_append locks the task row (lock_lease), then  *)
(* in a later statement takes the next position as the greatest stored    *)
(* one plus one, inserts ON CONFLICT DO NOTHING, trims the ring to its     *)
(* newest Keep chunks and commits, which releases the lock. stream_read    *)
(* returns the stored chunks after the cursor in position order, a page   *)
(* at a time, with the first position still stored, so a reader whose     *)
(* cursor fell behind the ring's head reports the gap instead of skipping *)
(* it silently.                                                            *)
(*                                                                         *)
(* Each action is one atomic step; snapshots are sets of committed         *)
(* positions. A READ COMMITTED statement reads what committed before it    *)
(* started; the lock statement's snapshot is taken before it waits.        *)
(* A writer at REPEATABLE READ reads its transaction's snapshot, taken by  *)
(* its first statement; its insert's conflict with a row committed since  *)
(* raises 40001 and the append is retried. A reader's page reads one       *)
(* snapshot, older than the moment it returns: a REPEATABLE READ reader    *)
(* reading several pages in one transaction is the same.                   *)
(*                                                                         *)
(* Variant: "correct"; "Sequence" (positions from a sequence, taken        *)
(* without the row lock, committed in any order); "SameStatement" (the     *)
(* greatest position read in the lock's own statement, whose snapshot      *)
(* predates the lock's wait).                                              *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Writers, Appends, Keep, Page, Isolation, Variant, MaxRetries

VARIABLES
  lock,      \* who holds the task row lock: "none" or a writer
  wpc,       \* each writer: "idle", "begun", "locked", "placed", "inserted", "done", "failed"
  snap,      \* each writer: the positions its deciding snapshot holds
  wpos,      \* each writer: the position it took (-1 before)
  wrote,     \* each writer: its insert inserted a row
  retries,   \* each writer: 40001 retries of its current append so far
  left,      \* each writer: the appends it has still to make, the current one included
  lost,      \* an append was acknowledged without its row (ghost)
  counter,   \* Sequence: the next value
  stored,    \* positions committed and not trimmed
  ever,      \* positions ever committed (ghost)
  trimmed,   \* positions the ring deleted (ghost)
  rpc,       \* the reader: "idle" or "reading"
  rsnap,     \* the reader's page snapshot
  cursor,    \* the reader's cursor: the last position received, -1 at first
  received,  \* positions the reader received (ghost)
  gaps,      \* positions the reader reported as a gap (ghost)
  dup        \* the reader received a position twice or out of order (ghost)

vars == <<lock, wpc, snap, wpos, wrote, retries, left, lost, counter, stored, ever, trimmed,
          rpc, rsnap, cursor, received, gaps, dup>>

Max(S) == IF S = {} THEN -1 ELSE CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Positions == 0..(Cardinality(Writers) * Appends * (MaxRetries + 1) + 1)

TypeOK ==
  /\ lock \in Writers \cup {"none"}
  /\ wpc \in [Writers -> {"idle", "begun", "locked", "placed", "inserted", "done", "failed"}]
  /\ snap \in [Writers -> SUBSET Positions]
  /\ wpos \in [Writers -> Positions \cup {-1}]
  /\ wrote \in [Writers -> BOOLEAN]
  /\ retries \in [Writers -> 0..MaxRetries]
  /\ left \in [Writers -> 0..Appends] /\ lost \in BOOLEAN
  /\ stored \subseteq Positions /\ ever \subseteq Positions /\ trimmed \subseteq Positions
  /\ rpc \in {"idle", "reading"} /\ rsnap \subseteq Positions
  /\ cursor \in Positions \cup {-1}
  /\ received \subseteq Positions /\ gaps \subseteq Positions /\ dup \in BOOLEAN

Init ==
  /\ lock = "none"
  /\ wpc = [w \in Writers |-> "idle"]
  /\ snap = [w \in Writers |-> {}]
  /\ wpos = [w \in Writers |-> -1]
  /\ wrote = [w \in Writers |-> FALSE]
  /\ retries = [w \in Writers |-> 0]
  /\ left = [w \in Writers |-> Appends] /\ lost = FALSE
  /\ counter = 0
  /\ stored = {} /\ ever = {} /\ trimmed = {}
  /\ rpc = "idle" /\ rsnap = {} /\ cursor = -1 /\ received = {} /\ gaps = {} /\ dup = FALSE

---------------------------------------------------------------------------
(* A writer. Its first statement (the lock's) takes a snapshot: the        *)
(* transaction's under REPEATABLE READ, the statement's under READ          *)
(* COMMITTED (what SameStatement decides from).                             *)

WBegin(w) ==
  /\ wpc[w] = "idle"
  /\ wpc' = [wpc EXCEPT ![w] = "begun"]
  /\ snap' = [snap EXCEPT ![w] = ever]
  /\ UNCHANGED <<lock, wpos, wrote, retries, left, lost, counter, stored, ever, trimmed,
                 rpc, rsnap, cursor, received, gaps, dup>>

WLock(w) ==
  /\ wpc[w] = "begun"
  /\ IF Variant = "Sequence" THEN UNCHANGED lock ELSE lock = "none" /\ lock' = w
  /\ wpc' = [wpc EXCEPT ![w] = "locked"]
  /\ UNCHANGED <<snap, wpos, wrote, retries, left, lost, counter, stored, ever, trimmed,
                 rpc, rsnap, cursor, received, gaps, dup>>

\* The position: a later statement's read (READ COMMITTED: every commit so
\* far; REPEATABLE READ: the snapshot), the lock statement's own snapshot
\* (SameStatement), or the sequence.
WPlace(w) ==
  /\ wpc[w] = "locked"
  /\ wpos' = [wpos EXCEPT ![w] =
        CASE Variant = "Sequence" -> counter
          [] Variant = "SameStatement" \/ Isolation = "RR" -> Max(snap[w]) + 1
          [] OTHER -> Max(ever) + 1]
  /\ counter' = IF Variant = "Sequence" THEN counter + 1 ELSE counter
  /\ wpc' = [wpc EXCEPT ![w] = "placed"]
  /\ UNCHANGED <<lock, snap, wrote, retries, left, lost, stored, ever, trimmed,
                 rpc, rsnap, cursor, received, gaps, dup>>

\* INSERT ... ON CONFLICT DO NOTHING. A conflict with a committed row is
\* nothing at READ COMMITTED, and 40001 at REPEATABLE READ when its snapshot
\* can't see the row: the transaction rolls back and is retried, or, past
\* MaxRetries, the append fails with the error (nothing is acknowledged).
WInsert(w) ==
  /\ wpc[w] = "placed"
  /\ IF wpos[w] \in ever
       THEN IF Isolation = "RR" /\ wpos[w] \notin snap[w]
              THEN /\ lock' = IF lock = w THEN "none" ELSE lock
                   /\ IF retries[w] < MaxRetries
                        THEN /\ wpc' = [wpc EXCEPT ![w] = "idle"]
                             /\ retries' = [retries EXCEPT ![w] = @ + 1]
                        ELSE /\ wpc' = [wpc EXCEPT ![w] = "failed"]
                             /\ UNCHANGED retries
                   /\ UNCHANGED wrote
              ELSE /\ wpc' = [wpc EXCEPT ![w] = "inserted"]
                   /\ UNCHANGED <<lock, wrote, retries>>
       ELSE /\ wpc' = [wpc EXCEPT ![w] = "inserted"]
            /\ wrote' = [wrote EXCEPT ![w] = TRUE]
            /\ UNCHANGED <<lock, retries>>
  /\ UNCHANGED <<snap, wpos, left, lost, counter, stored, ever, trimmed, rpc, rsnap, cursor, received, gaps, dup>>

\* COMMIT: the chunk becomes visible, the ring keeps the newest Keep, and
\* the lock goes.
WCommit(w) ==
  /\ wpc[w] = "inserted"
  /\ LET new == IF wrote[w] THEN stored \cup {wpos[w]} ELSE stored
         cut == IF Cardinality(new) > Keep THEN {Min(new)} ELSE {}
     IN /\ stored' = new \ cut
        /\ trimmed' = trimmed \cup cut
  /\ ever' = IF wrote[w] THEN ever \cup {wpos[w]} ELSE ever
  /\ lost' = (lost \/ ~wrote[w])
  /\ lock' = IF lock = w THEN "none" ELSE lock
  /\ wpc' = [wpc EXCEPT ![w] = IF left[w] > 1 THEN "idle" ELSE "done"]
  /\ left' = [left EXCEPT ![w] = @ - 1]
  /\ wrote' = [wrote EXCEPT ![w] = FALSE]
  /\ retries' = [retries EXCEPT ![w] = 0]
  /\ UNCHANGED <<snap, wpos, counter, rpc, rsnap, cursor, received, gaps, dup>>

---------------------------------------------------------------------------
(* The reader: a page from one snapshot; the gap check against the first   *)
(* position still stored; the cursor moves to the last position received. *)

RBegin ==
  /\ rpc = "idle"
  /\ rpc' = "reading"
  /\ rsnap' = stored
  /\ UNCHANGED <<lock, wpc, snap, wpos, wrote, retries, left, lost, counter, stored, ever, trimmed,
                 cursor, received, gaps, dup>>

REnd ==
  /\ rpc = "reading"
  /\ rpc' = "idle"
  /\ LET after == {p \in rsnap : p > cursor}
         first == IF rsnap = {} THEN cursor + 1 ELSE Min(rsnap)
         gap == IF first > cursor + 1 THEN (cursor + 1)..(first - 1) ELSE {}
         page == {p \in after : Cardinality({q \in after : q < p}) < Page}
     IN /\ gaps' = gaps \cup gap
        /\ received' = received \cup page
        /\ dup' = (dup \/ (page \cap received) # {})
        /\ cursor' = IF page = {} THEN Max(gap \cup {cursor}) ELSE Max(page)
  /\ UNCHANGED <<lock, wpc, snap, wpos, wrote, retries, left, lost, counter, stored, ever, trimmed, rsnap>>

Next ==
  \/ \E w \in Writers : WBegin(w) \/ WLock(w) \/ WPlace(w) \/ WInsert(w) \/ WCommit(w)
  \/ RBegin \/ REnd

Spec == Init /\ [][Next]_vars /\ WF_vars(RBegin) /\ WF_vars(REnd)
          /\ \A w \in Writers : WF_vars(WLock(w) \/ WPlace(w) \/ WInsert(w) \/ WCommit(w))

---------------------------------------------------------------------------
(* Invariants.                                                               *)

\* Never a chunk twice, never out of order.
NoDuplicate == ~dup

\* Every committed position at or below the cursor was received, or was
\* reported as a gap the ring made.
NoSkip == \A p \in ever : p <= cursor => p \in received \cup gaps
GapsOnlyTrimmed == gaps \subseteq trimmed

\* An append acknowledged as stored stored its chunk.
NoLoss == ~lost

\* Liveness: the reader comes to hold every chunk the ring keeps.
CatchesUp == (\A w \in Writers : wpc[w] \in {"done", "failed"}) ~> (\A p \in stored : p <= cursor)

\* Witnesses: the correct model reaches a trimmed gap reported, a retried
\* REPEATABLE READ append and a reader that read while an append waited.
NeverGap == gaps = {}
NeverRetried == \A w \in Writers : retries[w] = 0
NeverReadBehindLock == ~(rpc = "reading" /\ lock # "none" /\ cursor >= 0)
=============================================================================
