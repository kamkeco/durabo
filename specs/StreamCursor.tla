----------------------------- MODULE StreamCursor -----------------------------
(***************************************************************************)
(* A task's stream (E22, docs/design/agents.md 2.3, a design not built     *)
(* yet): chunks appended by the lease holder's calls, several at once (a   *)
(* gather of streaming calls, each on a connection of its own), and read  *)
(* by readers that keep only a cursor, the last position they received,   *)
(* across reconnects.                                                      *)
(*                                                                         *)
(* Round 2 (B1 of Astra's review): stream_append locks the task row        *)
(* (lock_lease), then, in a later statement, locks and updates the task's  *)
(* stream head, a row no trim removes holding the next position            *)
(* (INSERT ... ON CONFLICT DO UPDATE ... RETURNING), inserts its chunks at  *)
(* the positions the head gave, trims the ring to the chunks after         *)
(* head - Keep and commits, which releases both locks. The model keeps     *)
(* what the SQL keeps: the head and the retained rows (`stored`, a set of  *)
(* <<position, chunk>> with one chunk per position, the primary key), not *)
(* every position ever written; the chunks ever committed are a ghost.     *)
(* stream_read returns the stored chunks after the cursor in position     *)
(* order, a page at a time, with the first position still stored, so a    *)
(* reader whose cursor fell behind the ring reports the gap.               *)
(*                                                                         *)
(* Each action is one atomic step. A READ COMMITTED statement reads what  *)
(* committed before it started, but an UPDATE of a row another            *)
(* transaction changed meanwhile acts on its latest version (EvalPlanQual) *)
(* and a uniqueness check sees every committed row. A REPEATABLE READ or  *)
(* SERIALIZABLE transaction reads the snapshot its first statement took;  *)
(* updating a row changed since raises 40001 and the append is retried     *)
(* (SERIALIZABLE adds nothing here: the probe's stale appender committed  *)
(* at both levels). A reader's page reads one snapshot.                    *)
(*                                                                         *)
(* Variant: "correct" (positions from the head); "Retained" (round 1:     *)
(* the greatest retained position plus one, inserted ON CONFLICT DO       *)
(* NOTHING: at REPEATABLE READ a stale appender reuses a position the ring *)
(* trimmed, Astra's ring-wrap trace); "Sequence" (positions from a         *)
(* sequence, taken without the row lock, committed in any order);          *)
(* "SameStatement" (the head read, not updated, in the lock's own          *)
(* statement, whose snapshot predates the lock's wait, and the insert ON  *)
(* CONFLICT DO NOTHING).                                                   *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Writers, Appends, Keep, Page, Isolation, Variant, MaxRetries

VARIABLES
  lock,      \* who holds the task row lock: "none" or a writer
  wpc,       \* each writer: "idle", "begun", "locked", "placed", "inserted", "done", "failed"
  snapHead,  \* each writer: the head its snapshot holds
  snapRows,  \* each writer: the stored rows its snapshot holds
  wpos,      \* each writer: the position it took (-1 before)
  wrote,     \* each writer: its insert inserted a row
  retries,   \* each writer: 40001 retries of its current append so far
  left,      \* each writer: the appends it has still to make, the current one included
  lost,      \* an append was acknowledged without its row (ghost)
  counter,   \* Sequence: the next value
  head,      \* the stream head's committed next position (never trimmed)
  stored,    \* the retained rows: <<position, chunk>>
  chunks,    \* every <<position, chunk>> ever committed (ghost)
  trimmedC,  \* chunks the ring deleted (ghost)
  rpc,       \* the reader: "idle" or "reading"
  rsnap,     \* the reader's page snapshot of the stored rows
  cursor,    \* the reader's cursor: the last position received, -1 at first
  received,  \* chunks the reader received (ghost)
  rpos,      \* positions the reader received (ghost)
  gapC,      \* chunks covered by a gap the reader reported, when it reported it (ghost)
  dup        \* the reader received a position twice or out of order (ghost)

vars == <<lock, wpc, snapHead, snapRows, wpos, wrote, retries, left, lost, counter, head, stored,
          chunks, trimmedC, rpc, rsnap, cursor, received, rpos, gapC, dup>>

Max(S) == IF S = {} THEN -1 ELSE CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Pos(R) == {r[1] : r \in R}
Chunk(w) == <<w, Appends - left[w] + 1>>   \* the chunk a writer's current append writes
Positions == 0..(Cardinality(Writers) * Appends * (MaxRetries + 1) + 1)
Chunks == Writers \X (1..Appends)

TypeOK ==
  /\ lock \in Writers \cup {"none"}
  /\ wpc \in [Writers -> {"idle", "begun", "locked", "placed", "inserted", "done", "failed"}]
  /\ snapHead \in [Writers -> Positions]
  /\ snapRows \in [Writers -> SUBSET (Positions \X Chunks)]
  /\ wpos \in [Writers -> Positions \cup {-1}]
  /\ wrote \in [Writers -> BOOLEAN]
  /\ retries \in [Writers -> 0..MaxRetries]
  /\ left \in [Writers -> 0..Appends] /\ lost \in BOOLEAN
  /\ head \in Positions
  /\ stored \subseteq Positions \X Chunks /\ chunks \subseteq Positions \X Chunks
  /\ trimmedC \subseteq Chunks
  /\ rpc \in {"idle", "reading"} /\ rsnap \subseteq Positions \X Chunks
  /\ cursor \in Positions \cup {-1}
  /\ received \subseteq Chunks /\ rpos \subseteq Positions /\ gapC \subseteq Chunks
  /\ dup \in BOOLEAN

Init ==
  /\ lock = "none"
  /\ wpc = [w \in Writers |-> "idle"]
  /\ snapHead = [w \in Writers |-> 0]
  /\ snapRows = [w \in Writers |-> {}]
  /\ wpos = [w \in Writers |-> -1]
  /\ wrote = [w \in Writers |-> FALSE]
  /\ retries = [w \in Writers |-> 0]
  /\ left = [w \in Writers |-> Appends] /\ lost = FALSE
  /\ counter = 0 /\ head = 0
  /\ stored = {} /\ chunks = {} /\ trimmedC = {}
  /\ rpc = "idle" /\ rsnap = {} /\ cursor = -1
  /\ received = {} /\ rpos = {} /\ gapC = {} /\ dup = FALSE

---------------------------------------------------------------------------
(* A writer. Its first statement (the lock's) takes a snapshot: the        *)
(* transaction's at REPEATABLE READ, the statement's at READ COMMITTED     *)
(* (what SameStatement decides from).                                      *)

WBegin(w) ==
  /\ wpc[w] = "idle"
  /\ wpc' = [wpc EXCEPT ![w] = "begun"]
  /\ snapHead' = [snapHead EXCEPT ![w] = head]
  /\ snapRows' = [snapRows EXCEPT ![w] = stored]
  /\ UNCHANGED <<lock, wpos, wrote, retries, left, lost, counter, head, stored, chunks, trimmedC,
                 rpc, rsnap, cursor, received, rpos, gapC, dup>>

WLock(w) ==
  /\ wpc[w] = "begun"
  /\ IF Variant = "Sequence" THEN UNCHANGED lock ELSE lock = "none" /\ lock' = w
  /\ wpc' = [wpc EXCEPT ![w] = "locked"]
  /\ UNCHANGED <<snapHead, snapRows, wpos, wrote, retries, left, lost, counter, head, stored,
                 chunks, trimmedC, rpc, rsnap, cursor, received, rpos, gapC, dup>>

Abort(w) ==   \* 40001: rolled back (the lock goes), retried, or past MaxRetries an error
  /\ lock' = IF lock = w THEN "none" ELSE lock
  /\ IF retries[w] < MaxRetries
       THEN /\ wpc' = [wpc EXCEPT ![w] = "idle"]
            /\ retries' = [retries EXCEPT ![w] = @ + 1]
       ELSE /\ wpc' = [wpc EXCEPT ![w] = "failed"]
            /\ UNCHANGED retries

\* The position. correct: the head's UPDATE (the latest version at READ
\* COMMITTED; 40001 at REPEATABLE READ when the head changed since the
\* snapshot, whether or not the ring kept the rows that changed it).
\* Retained: the greatest retained position in a later statement (READ
\* COMMITTED: every commit so far) or in the snapshot (REPEATABLE READ).
\* SameStatement: the head as the lock statement's snapshot held it.
\* Sequence: the counter.
WPlace(w) ==
  /\ wpc[w] = "locked"
  /\ IF Variant = "correct" /\ Isolation = "RR" /\ head # snapHead[w]
       THEN /\ Abort(w)
            /\ UNCHANGED <<wpos, counter>>
       ELSE /\ wpos' = [wpos EXCEPT ![w] =
                 CASE Variant = "correct" -> head
                   [] Variant = "Retained" /\ Isolation = "RR" -> Max(Pos(snapRows[w])) + 1
                   [] Variant = "Retained" -> Max(Pos(stored)) + 1
                   [] Variant = "SameStatement" -> snapHead[w]
                   [] OTHER -> counter]
            /\ counter' = IF Variant = "Sequence" THEN counter + 1 ELSE counter
            /\ wpc' = [wpc EXCEPT ![w] = "placed"]
            /\ UNCHANGED <<lock, retries>>
  /\ UNCHANGED <<snapHead, snapRows, wrote, left, lost, head, stored, chunks, trimmedC,
                 rpc, rsnap, cursor, received, rpos, gapC, dup>>

\* The insert, checked by the primary key against the rows stored now: a
\* trimmed row is no conflict. correct inserts plainly (a conflict would be
\* an error; the head makes it impossible, and NoLoss would catch it as a
\* lost append). The others insert ON CONFLICT DO NOTHING: nothing at READ
\* COMMITTED, 40001 at REPEATABLE READ when the snapshot can't see the row.
WInsert(w) ==
  /\ wpc[w] = "placed"
  /\ IF wpos[w] \in Pos(stored)
       THEN IF Isolation = "RR" /\ wpos[w] \notin Pos(snapRows[w])
              THEN /\ Abort(w)
                   /\ UNCHANGED wrote
              ELSE /\ wpc' = [wpc EXCEPT ![w] = "inserted"]
                   /\ UNCHANGED <<lock, wrote, retries>>
       ELSE /\ wpc' = [wpc EXCEPT ![w] = "inserted"]
            /\ wrote' = [wrote EXCEPT ![w] = TRUE]
            /\ UNCHANGED <<lock, retries>>
  /\ UNCHANGED <<snapHead, snapRows, wpos, left, lost, counter, head, stored, chunks, trimmedC,
                 rpc, rsnap, cursor, received, rpos, gapC, dup>>

\* COMMIT: the chunk and the head become visible, the ring keeps the chunks
\* after (the position written + 1) - Keep, and the locks go.
WCommit(w) ==
  /\ wpc[w] = "inserted"
  /\ LET row == <<wpos[w], Chunk(w)>>
         new == IF wrote[w] THEN stored \cup {row} ELSE stored
         cut == {r \in new : r[1] < wpos[w] + 1 - Keep}
     IN /\ stored' = new \ cut
        /\ trimmedC' = trimmedC \cup {r[2] : r \in cut}
        /\ chunks' = IF wrote[w] THEN chunks \cup {row} ELSE chunks
  /\ head' = IF Variant \in {"correct", "SameStatement"} THEN Max({head, wpos[w] + 1}) ELSE head
  /\ lost' = (lost \/ ~wrote[w])
  /\ lock' = IF lock = w THEN "none" ELSE lock
  /\ wpc' = [wpc EXCEPT ![w] = IF left[w] > 1 THEN "idle" ELSE "done"]
  /\ left' = [left EXCEPT ![w] = @ - 1]
  /\ wrote' = [wrote EXCEPT ![w] = FALSE]
  /\ retries' = [retries EXCEPT ![w] = 0]
  /\ UNCHANGED <<snapHead, snapRows, wpos, counter, rpc, rsnap, cursor, received, rpos, gapC, dup>>

---------------------------------------------------------------------------
(* The reader: a page from one snapshot; the gap check against the first   *)
(* position still stored; the cursor moves to the last position received. *)

RBegin ==
  /\ rpc = "idle"
  /\ rpc' = "reading"
  /\ rsnap' = stored
  /\ UNCHANGED <<lock, wpc, snapHead, snapRows, wpos, wrote, retries, left, lost, counter, head,
                 stored, chunks, trimmedC, cursor, received, rpos, gapC, dup>>

REnd ==
  /\ rpc = "reading"
  /\ rpc' = "idle"
  /\ LET after == {r \in rsnap : r[1] > cursor}
         first == IF rsnap = {} THEN cursor + 1 ELSE Min(Pos(rsnap))
         gap == IF first > cursor + 1 THEN (cursor + 1)..(first - 1) ELSE {}
         page == {r \in after : Cardinality({q \in after : q[1] < r[1]}) < Page}
     IN /\ gapC' = gapC \cup {c[2] : c \in {c \in chunks : c[1] \in gap}}
        /\ received' = received \cup {r[2] : r \in page}
        /\ rpos' = rpos \cup Pos(page)
        /\ dup' = (dup \/ (Pos(page) \cap rpos) # {})
        /\ cursor' = IF page = {} THEN Max(gap \cup {cursor}) ELSE Max(Pos(page))
  /\ UNCHANGED <<lock, wpc, snapHead, snapRows, wpos, wrote, retries, left, lost, counter, head,
                 stored, chunks, trimmedC, rsnap>>

Next ==
  \/ \E w \in Writers : WBegin(w) \/ WLock(w) \/ WPlace(w) \/ WInsert(w) \/ WCommit(w)
  \/ RBegin \/ REnd

Spec == Init /\ [][Next]_vars /\ WF_vars(RBegin) /\ WF_vars(REnd)
          /\ \A w \in Writers : WF_vars(WLock(w) \/ WPlace(w) \/ WInsert(w) \/ WCommit(w))

---------------------------------------------------------------------------
(* Invariants. Chunks, not positions: a position the ring trimmed and a    *)
(* stale appender reused names two chunks.                                 *)

\* Never a position twice, never out of order.
NoDuplicate == ~dup

\* Every committed chunk at or below the cursor was received, or was covered
\* by a gap the reader reported after the chunk had committed.
NoSkip == \A c \in chunks : c[1] <= cursor => c[2] \in received \cup gapC
\* A gap covers only chunks the ring deleted.
GapsOnlyTrimmed == gapC \subseteq trimmedC

\* An append acknowledged as stored stored its chunk.
NoLoss == ~lost

\* What the SQL keeps is enough: the head is past every retained position,
\* and the retained rows are the last Keep positions before it, no gap.
HeadAhead == Variant = "correct" => \A r \in stored : r[1] < head
RingDense == Variant = "correct" =>
  Pos(stored) = {p \in 0..(head - 1) : p >= head - Keep}

\* Liveness: the reader comes to hold every chunk the ring keeps.
CatchesUp == (\A w \in Writers : wpc[w] \in {"done", "failed"}) ~> (\A r \in stored : r[1] <= cursor)

\* Witnesses: the correct model reaches a trimmed gap reported, a retried
\* REPEATABLE READ append (the head changed since its snapshot), a retry
\* after the ring trimmed what the snapshot held (the ring-wrap case), and a
\* reader that read while an append waited.
NeverGap == gapC = {}
NeverRetried == \A w \in Writers : retries[w] = 0
NeverRetriedAfterWrap == ~\E w \in Writers : retries[w] > 0 /\ snapRows[w] # {} /\ ~(snapRows[w] \subseteq stored)
NeverReadBehindLock == ~(rpc = "reading" /\ lock # "none" /\ cursor >= 0)
=============================================================================
