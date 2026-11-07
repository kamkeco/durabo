---------------------------- MODULE RetireCursor ----------------------------
(***************************************************************************)
(* A bucket's retirement composed with the row-delete cursor, job 72, a    *)
(* keep-move and Resume, for a task that starts with history in any of     *)
(* three places and may own a budget: E17's history layout,                *)
(* docs/design/upgrades-and-history.md (round 5, Astra's B1-R4 and B2-R4), *)
(* designed, not built.                                                    *)
(*                                                                         *)
(* T is finished, its row in bucket b2. Each of its two history rows       *)
(* starts in the live tables (pending: job 72 hasn't moved it), in b2, or  *)
(* in b1 (history_from = b1, a keep-move's batches under way): every       *)
(* combination. T may own a budget (scope task, or tree for a root), may   *)
(* be kept (its parent waits, or, for a tree budget, a descendant still    *)
(* runs and reserves against it) until a step ends that, and is row_delete *)
(* (forced for an owner). b3 is the newest bucket; b1, b2 and, once T no   *)
(* longer needs it, b3 can retire.                                         *)
(*                                                                         *)
(* Every action is a committed transaction (batches are atomic here:       *)
(* KeepMove and TaskMove model their lock waits), so the state is what a   *)
(* fresh snapshot sees.                                                    *)
(*                                                                         *)
(*   job 72, under T's finished row lock: moves one row from the live      *)
(*     tables or from history_from into T's bucket; never a marked T;      *)
(*   the keep-move (tick): T's row from b2 to b3 with history_from = b2,   *)
(*     its budget pin to b3, row_delete set; never a marked or pending T;  *)
(*   the row-delete cursor, once T is not kept or already marked: each     *)
(*     batch deletes one history row wherever it is (the bound) and marks  *)
(*     T (deleting); the last deletes T with its budgets and its pin;      *)
(*   Resume, once: T and its history back to the live tables, the pin      *)
(*     deleted; then T finishes again into b3 with its history pending;    *)
(*   each bucket's retiring (P2, step 4), then its detach and drop (step   *)
(*     5) as a later step, taking what is in it.                           *)
(*                                                                         *)
(* The retirement gate (round 5): no unmarked kept task in the bucket; no  *)
(* history_moves row naming it (T has live pending rows or history_from    *)
(* set, whether or not T is marked: B1-R4); no budget_owners row naming it *)
(* (B2-R4). history_moves is derived from the state here: the cursor's     *)
(* batches update and clear it as they go.                                 *)
(*                                                                         *)
(* Variants, each a broken design TLC must catch:                          *)
(*   "r4exclusion"   round 4's gate: a marked task counts neither as kept  *)
(*                   nor pending, its bucket waiting only while its        *)
(*                   history_from names one: NoOrphanHistory (Astra's      *)
(*                   marked_pending_then_retire);                          *)
(*   "nopin"         round 4's gate checks no budget owner:                *)
(*                   NoOrphanBudget (Astra's                               *)
(*                   budget_owner_then_retire_before_cursor);              *)
(*   "keepleavespin" the keep-move moves an owner without its pin:         *)
(*                   NoOrphanBudget (the destination retires with it).     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANT Variant
ASSUME Variant \in {"correct", "r4exclusion", "nopin", "keepleavespin"}

H == {"h1", "h2"}
Bk == {"b1", "b2", "b3"}
None == "none"

VARIABLES
    tin,        \* the places holding T's row: {"active"}, {"b1"|"b2"|"b3"} or {} (gone)
    hin,        \* hin[h]: the places holding history row h, a subset of {"live"} \cup Bk
    from,       \* T's history_from: a bucket, or None
    scope,      \* the budget T owns: "none", "task", "tree"
    bud,        \* T's budget rows exist
    pin,        \* T's budget_owners row: its bucket, or None
    kept,       \* the keep rule keeps T
    rowdel,     \* T is row_delete (in retention_due)
    marked,     \* T's deletion has begun (deleting)
    ret,        \* ret[b]: "open", "retiring", "gone"
    resumed,    \* Resume ran
    cursorGone, \* the cursor deleted T over more than one batch
    initLive,   \* T started with pending live history
    wasKept     \* T started kept

vars == <<tin, hin, from, scope, bud, pin, kept, rowdel, marked, ret, resumed, cursorGone,
          initLive, wasKept>>

TypeOK ==
    /\ tin \subseteq {"active"} \cup Bk /\ Cardinality(tin) <= 1
    /\ hin \in [H -> SUBSET ({"live"} \cup Bk)]
    /\ from \in Bk \cup {None} /\ scope \in {"none", "task", "tree"} /\ bud \in BOOLEAN
    /\ pin \in Bk \cup {None} /\ kept \in BOOLEAN /\ rowdel \in BOOLEAN /\ marked \in BOOLEAN
    /\ ret \in [Bk -> {"open", "retiring", "gone"}] /\ resumed \in BOOLEAN
    /\ cursorGone \in BOOLEAN /\ initLive \in BOOLEAN /\ wasKept \in BOOLEAN

Init ==
    /\ tin = {"b2"}
    /\ hin \in [H -> {{"live"}, {"b1"}, {"b2"}}]
    /\ from = IF \E h \in H : "b1" \in hin[h] THEN "b1" ELSE None
    /\ scope \in {"none", "task", "tree"} /\ bud = (scope # "none")
    /\ pin = IF bud THEN "b2" ELSE None
    /\ kept \in BOOLEAN /\ rowdel \in BOOLEAN /\ (bud => rowdel)
    /\ marked = FALSE /\ ret = [b \in Bk |-> "open"] /\ resumed = FALSE /\ cursorGone = FALSE
    /\ initLive = (\E h \in H : "live" \in hin[h]) /\ wasKept = kept

Gone == tin = {}
Active == "active" \in tin
Bucket == IF tin \cap Bk = {} THEN None ELSE CHOOSE b \in tin : TRUE
Finished == Bucket # None
HasLive == \E h \in H : "live" \in hin[h]
InFrom == {h \in H : from # None /\ from \in hin[h]}

\* The buckets T's history_moves row names: its bucket and history_from, while it has live
\* pending rows or history_from set. Round 5 (B1-R4): a marked task's row pins as any other's.
\* Round 4: a marked task's bucket waited only while its history_from named one.
MovesPin ==
    IF ~Finished \/ ~(HasLive \/ from # None) THEN {}
    ELSE IF Variant = "r4exclusion" /\ marked
         THEN (IF from = None THEN {} ELSE {Bucket, from})
         ELSE {Bucket} \cup (IF from = None THEN {} ELSE {from})

\* Job 72: one row from the live tables or from history_from into T's bucket; the flag and
\* history_from clear with the last. Never a marked task: the cursor deletes its rows wherever
\* they are.
Job72 ==
    /\ Finished /\ ~marked /\ ret[Bucket] = "open"
    /\ \E h \in H :
         /\ \/ "live" \in hin[h]
            \/ from # None /\ from \in hin[h]
         /\ hin' = [hin EXCEPT ![h] = {Bucket}]
         /\ from' = IF InFrom \ {h} = {} THEN None ELSE from
    /\ UNCHANGED <<tin, scope, bud, pin, kept, rowdel, marked, ret, resumed, cursorGone,
                   initLive, wasKept>>

\* The keep-move: a kept T, nothing pending, into the newest bucket; its pin goes with it.
KeepMove ==
    /\ tin = {"b2"} /\ kept /\ ~marked /\ ~HasLive /\ from = None
    /\ ret["b2"] = "open" /\ ret["b3"] = "open"
    /\ tin' = {"b3"}
    /\ from' = IF \E h \in H : "b2" \in hin[h] THEN "b2" ELSE None
    /\ pin' = IF bud /\ Variant # "keepleavespin" THEN "b3" ELSE pin
    /\ rowdel' = TRUE
    /\ UNCHANGED <<hin, scope, bud, kept, marked, ret, resumed, cursorGone, initLive, wasKept>>

\* The row-delete cursor: it asks the keep rule before its first deletion, never after. One
\* history row a batch (its 500-row and 8 MiB bound), wherever it is, marking T; the last batch
\* deletes T, its task and tree budgets and its budget_owners row. history_from and the
\* history_moves row clear when their rows are gone.
CursorBatch ==
    /\ Finished /\ rowdel /\ (~kept \/ marked)
    /\ LET left == {h \in H : hin[h] # {}}
       IN IF left = {}
          THEN /\ tin' = {} /\ hin' = hin /\ from' = None /\ bud' = FALSE /\ pin' = None
               /\ marked' = marked /\ cursorGone' = marked
          ELSE \E h \in left :
               /\ hin' = [hin EXCEPT ![h] = {}]
               /\ from' = IF InFrom \ {h} = {} THEN None ELSE from
               /\ IF left = {h}
                  THEN /\ tin' = {} /\ bud' = FALSE /\ pin' = None /\ marked' = marked
                       /\ cursorGone' = marked
                  ELSE /\ tin' = tin /\ bud' = bud /\ pin' = pin /\ marked' = TRUE
                       /\ cursorGone' = cursorGone
    /\ UNCHANGED <<scope, kept, rowdel, ret, resumed, initLive, wasKept>>

\* Resume (P1): never a marked T, nor from a retiring bucket (its update of the bucket's row
\* answers not_found). A live task owns its budget; the pin is a finished task's.
Resume ==
    /\ ~resumed /\ Finished /\ ~marked /\ ret[Bucket] = "open"
    /\ IF from = None THEN TRUE ELSE ret[from] = "open"
    /\ tin' = {"active"} /\ hin' = [h \in H |-> IF hin[h] = {} THEN {} ELSE {"live"}]
    /\ from' = None /\ pin' = None /\ rowdel' = FALSE /\ resumed' = TRUE
    /\ UNCHANGED <<scope, bud, kept, marked, ret, cursorGone, initLive, wasKept>>

\* T finishes again, into the newest bucket, its history pending; an owner writes its pin.
Refinish ==
    /\ Active /\ ret["b3"] = "open"
    /\ tin' = {"b3"} /\ pin' = IF bud THEN "b3" ELSE None
    /\ \E r \in BOOLEAN : rowdel' = (bud \/ r)
    /\ UNCHANGED <<hin, from, scope, bud, kept, marked, ret, resumed, cursorGone, initLive,
                   wasKept>>

\* T's parent finishes, or the root's last descendant does.
Unkeep ==
    /\ kept /\ kept' = FALSE
    /\ UNCHANGED <<tin, hin, from, scope, bud, pin, rowdel, marked, ret, resumed, cursorGone,
                   initLive, wasKept>>

\* P2, step 4. b3, the newest, retires only once no live task may finish into it (collapsing
\* BucketRetire's routing past a closed bucket).
Retiring(b) ==
    /\ ret[b] = "open"
    /\ ~(Bucket = b /\ kept /\ ~marked)
    /\ b \notin MovesPin
    /\ Variant = "nopin" \/ pin # b
    /\ b = "b3" => ~Active
    /\ ret' = [ret EXCEPT ![b] = "retiring"]
    /\ UNCHANGED <<tin, hin, from, scope, bud, pin, kept, rowdel, marked, resumed, cursorGone,
                   initLive, wasKept>>

\* P2, step 5: the detach and the drop, with whatever is in b. Nothing else happens to the
\* unpartitioned tables: no cleanup during detach.
Detach(b) ==
    /\ ret[b] = "retiring"
    /\ ret' = [ret EXCEPT ![b] = "gone"]
    /\ tin' = tin \ {b} /\ hin' = [h \in H |-> hin[h] \ {b}]
    /\ UNCHANGED <<from, scope, bud, pin, kept, rowdel, marked, resumed, cursorGone, initLive,
                   wasKept>>

Terminal == \A b \in Bk : ret[b] = "gone"
Done == Terminal /\ UNCHANGED vars

Next ==
    \/ Job72 \/ KeepMove \/ CursorBatch \/ Resume \/ Refinish \/ Unkeep
    \/ \E b \in Bk : Retiring(b) \/ Detach(b)
    \/ Done

\* Fairness for the liveness check: every job runs; Resume, an operator's call, may not.
Fair ==
    /\ WF_vars(Job72) /\ WF_vars(KeepMove) /\ WF_vars(CursorBatch) /\ WF_vars(Refinish)
    /\ WF_vars(Unkeep) /\ \A b \in Bk : WF_vars(Retiring(b)) /\ WF_vars(Detach(b))

Spec == Init /\ [][Next]_vars /\ Fair

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

\* Each history row is in at most one place, and in exactly one while T exists unmarked.
HistoryOnce == \A h \in H : Cardinality(hin[h]) <= 1 /\ ((~Gone /\ ~marked) => hin[h] # {})

\* Nothing of T's history is left once T is gone: Astra's orphan_live_checkpoints.
NoOrphanHistory == Gone => \A h \in H : hin[h] = {}

\* No budget T owns outlives T: Astra's orphan_owned_budgets.
NoOrphanBudget == bud => ~Gone

\* While T owns a budget and is finished, its pin names its bucket.
PinFollowsTask == (bud /\ Finished) => pin = Bucket

\* A descendant reserving against the root's tree budget finds it.
TreeHeld == (scope = "tree" /\ kept) => bud

\* Once its deletion has begun, T is never live again.
MarkedStaysGone == marked => ~Active

\* Every bucket goes in every fair behaviour: no pin holds one for ever.
AllRetired == <>Terminal

(***************************************************************************)
(* Reachability witnesses, each violated on the correct configuration.     *)
(***************************************************************************)

\* Astra's B1-R4 shape: T marked with live pending history left.
NeverMarkedWithLive == ~(marked /\ HasLive)
\* T, started with live pending history, deleted by the cursor over batches, then b2 gone.
NeverDrainedThenRetired == ~(initLive /\ cursorGone /\ ret["b2"] = "gone")
\* An owner marked with no history pin left, its budget pin still holding b2.
NeverOwnerPinAlone == ~(marked /\ bud /\ ~HasLive /\ from = None /\ tin = {"b2"} /\ ret["b2"] = "open")
\* An owner's budgets deleted with it by the cursor over batches.
NeverOwnerDeletedInBatches == ~(scope # "none" /\ cursorGone)
\* A kept owner keep-moved with its pin, b2 gone behind it.
NeverOwnerKeepMoved == ~(bud /\ tin = {"b3"} /\ pin = "b3" /\ ret["b2"] = "gone" /\ ~resumed)
\* A root kept by a descendant, its tree budget deleted by the cursor after, every bucket gone.
NeverTreeRootDeleted == ~(scope = "tree" /\ wasKept /\ Gone /\ ~bud /\ Terminal)
\* A resumed owner finished again into b3 with its pin.
NeverResumedOwnerRefinished == ~(resumed /\ bud /\ tin = {"b3"} /\ pin = "b3")
\* A task without a budget, not row_delete, gone with b2 after job 72 moved its pending rows.
NeverWentWithBucket == ~(scope = "none" /\ initLive /\ Gone /\ ~cursorGone /\ ~rowdel /\ ~resumed)

=============================================================================
