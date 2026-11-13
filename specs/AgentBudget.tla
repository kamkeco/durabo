----------------------------- MODULE AgentBudget -----------------------------
(***************************************************************************)
(* Budgets for model and tool calls (E22, docs/design/agents.md 2.4; built *)
(* in sql/ripresa/340_budgets.sql: Begin, Admit are budget_reserve, Settle *)
(* budget_settle, EndAttempt tasks_budget_end, ChangeLimit put_budget).    *)
(* A budget is one row: limit, spent, reserved.                            *)
(* Before a call, budget_reserve locks the row (FOR NO KEY UPDATE, under    *)
(* the task's lease) and adds the call's reservation to `reserved` only if  *)
(* spent + reserved + it stays within the limit, writing a hold owned by    *)
(* the attempt. After the call, budget_settle, fenced to the lease, deletes *)
(* the hold and moves the reservation from `reserved` to `spent` at the     *)
(* usage the provider reported. Whatever ends an attempt (its completion,   *)
(* a crash reaped by tick, a lost lease, a cancellation) charges every hold *)
(* the attempt still has in full, summed, in that same transaction, under   *)
(* the task row lock that settle's fence takes too. An administrator may    *)
(* change the limit once (put_budget), keeping spent and reserved.          *)
(*                                                                         *)
(* Round 2: an attempt makes several calls (Attempts partitions Calls), so *)
(* its end may charge several holds at once (S1 of Astra's review); and    *)
(* the reservation's bound is a precondition (B2): a call is admitted only *)
(* when the SDK has a proven upper bound of its usage, Proven(c); a call   *)
(* without one (Unbounded) is refused before it takes a seq. A proven      *)
(* call's provider bills at most its reservation; an unproven one may bill *)
(* more.                                                                   *)
(*                                                                         *)
(* Each call is one try (a retried call is another try: another element of *)
(* Calls). The provider bills `consumed` when the call happens, whatever    *)
(* becomes of the attempt afterwards. Each action is one atomic step but    *)
(* where another transaction can come between two statements; the budget  *)
(* row's lock is explicit, and a row version stands for what a snapshot    *)
(* saw.                                                                    *)
(*                                                                         *)
(* Isolation of the reserving transactions: "RC" (each statement sees what  *)
(* committed before it; the locking read sees the latest version) or "RR"   *)
(* (the snapshot is taken by the transaction's first statement, the        *)
(* lease's lock; locking a row changed since raises 40001, and the call is  *)
(* retried up to MaxRetries times).                                          *)
(* Variant: "correct"; "NoLock" (the room is read by a statement of its own *)
(* without a lock and the reservation added by a later UPDATE); "RRStale"   *)
(* (under RR the room is decided from the snapshot without the locking      *)
(* read that raises 40001); "ReleaseOnEnd" (an attempt's end releases its   *)
(* holds instead of charging them); "SettleUnfenced" (a settle applies      *)
(* after its attempt ended); "Estimate" (round 1's bytes / 2: a call with   *)
(* no proven bound is admitted on an estimate it may exceed); "ChargeOnce"  *)
(* (round 1's prototype: UPDATE ... FROM held charges one hold per budget   *)
(* and deletes them all); "LimitResets" (a limit change rewrites the row,   *)
(* losing spent and reserved).                                              *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Calls, Attempts, Unbounded, Res, Limit, Limit2, Isolation, Variant, MaxRetries

VARIABLES
  spent, reserved,  \* the budget row, as committed
  limit,            \* the row's limit
  changed,          \* the administrator has changed the limit
  ver,              \* the row's version: one more at every committed change
  hold,             \* each call: its hold exists (committed)
  pc,               \* each call: see Phases
  seen,             \* each call: the room its deciding read saw
  snapVer,          \* each call under RR: the row version its snapshot holds
  retries,          \* each call: 40001 retries so far
  live,             \* each attempt: it still holds the lease
  consumed,         \* each call: what the provider billed (ghost)
  used,             \* each call: what the provider reported to the SDK
  resolved,         \* each call: "none", "settled", "charged" or "released" (ghost)
  overspent,        \* a reservation or settlement took spent + reserved past the limit (ghost)
  multi             \* an attempt's end charged two holds or more at once (ghost)

vars == <<spent, reserved, limit, changed, ver, hold, pc, seen, snapVer, retries, live, consumed,
          used, resolved, overspent, multi>>

Phases == {"idle", "begun", "read", "reserved", "called", "settled", "refused", "unbounded", "gone"}
Owner(c) == CHOOSE a \in Attempts : c \in a

\* B2's precondition: the SDK holds a proven upper bound of the call's usage.
Proven(c) == c \notin Unbounded
MaxUse(c) == IF Proven(c) THEN Res ELSE Res + 1

TypeOK ==
  /\ spent \in Nat /\ reserved \in Int /\ limit \in {Limit, Limit2} /\ changed \in BOOLEAN
  /\ ver \in Nat
  /\ hold \in [Calls -> BOOLEAN]
  /\ pc \in [Calls -> Phases]
  /\ seen \in [Calls -> Int]
  /\ snapVer \in [Calls -> Nat]
  /\ retries \in [Calls -> 0..MaxRetries]
  /\ live \in [Attempts -> BOOLEAN]
  /\ consumed \in [Calls -> 0..(Res + 1)]
  /\ used \in [Calls -> 0..(Res + 1)]
  /\ resolved \in [Calls -> {"none", "settled", "charged", "released", "twice"}]
  /\ overspent \in BOOLEAN /\ multi \in BOOLEAN

Init ==
  /\ spent = 0 /\ reserved = 0 /\ limit = Limit /\ changed = FALSE /\ ver = 0
  /\ hold = [c \in Calls |-> FALSE]
  /\ pc = [c \in Calls |-> "idle"]
  /\ seen = [c \in Calls |-> 0]
  /\ snapVer = [c \in Calls |-> 0]
  /\ retries = [c \in Calls |-> 0]
  /\ live = [a \in Attempts |-> TRUE]
  /\ consumed = [c \in Calls |-> 0]
  /\ used = [c \in Calls |-> 0]
  /\ resolved = [c \in Calls |-> "none"]
  /\ overspent = FALSE /\ multi = FALSE

Room == limit - spent - reserved

\* A change that grows spent + reserved past the limit is an overspend.
Over(s2, r2, l2) == overspent \/ (s2 + r2 > l2 /\ s2 + r2 > spent + reserved)

---------------------------------------------------------------------------
(* Reserving. A call with no proven bound is refused first, before any seq *)
(* (Estimate admits it). The transaction's first statement is the lease's  *)
(* lock (lock_lease), which under RR takes the snapshot.                   *)

RefuseUnbounded(c) ==
  /\ pc[c] = "idle" /\ live[Owner(c)] /\ ~Proven(c) /\ Variant # "Estimate"
  /\ pc' = [pc EXCEPT ![c] = "unbounded"]
  /\ UNCHANGED <<spent, reserved, limit, changed, ver, hold, seen, snapVer, retries, live,
                 consumed, used, resolved, overspent, multi>>

Begin(c) ==
  /\ pc[c] = "idle" /\ live[Owner(c)] /\ (Proven(c) \/ Variant = "Estimate")
  /\ pc' = [pc EXCEPT ![c] = "begun"]
  /\ snapVer' = [snapVer EXCEPT ![c] = ver]
  /\ seen' = [seen EXCEPT ![c] = Room]   \* what the snapshot holds (RR, RRStale)
  /\ UNCHANGED <<spent, reserved, limit, changed, ver, hold, retries, live, consumed, used,
                 resolved, overspent, multi>>

\* NoLock: the room read by a statement of its own, unlocked.
ReadUnlocked(c) ==
  /\ Variant = "NoLock"
  /\ pc[c] = "begun"
  /\ pc' = [pc EXCEPT ![c] = "read"]
  /\ seen' = [seen EXCEPT ![c] = Room]
  /\ UNCHANGED <<spent, reserved, limit, changed, ver, hold, snapVer, retries, live, consumed,
                 used, resolved, overspent, multi>>

Admit(c, room) ==
  IF room >= Res
    THEN /\ reserved' = reserved + Res
         /\ ver' = ver + 1
         /\ hold' = [hold EXCEPT ![c] = TRUE]
         /\ pc' = [pc EXCEPT ![c] = "reserved"]
         /\ overspent' = Over(spent, reserved + Res, limit)
    ELSE /\ UNCHANGED <<reserved, ver, hold, overspent>>
         /\ pc' = [pc EXCEPT ![c] = "refused"]   \* exhausted

\* The locking read and the update, in the row lock: one step, since nothing
\* else can change the row while it's held. The lease's fence holds too: the
\* task row is locked from Begin, so an attempt that has ended can't be here.
Reserve(c) ==
  /\ live[Owner(c)]
  /\ \/ /\ Variant = "NoLock" /\ pc[c] = "read"
        /\ Admit(c, seen[c])     \* UPDATE ... SET reserved = reserved + n, no recheck
        /\ UNCHANGED retries
     \/ /\ Variant # "NoLock" /\ pc[c] = "begun"
        /\ IF Isolation = "RR" /\ Variant # "RRStale" /\ snapVer[c] # ver
             THEN \* 40001: the row changed since the snapshot. Rolled back, retried.
                  /\ UNCHANGED <<reserved, ver, hold, overspent>>
                  /\ IF retries[c] < MaxRetries
                       THEN /\ pc' = [pc EXCEPT ![c] = "idle"]
                            /\ retries' = [retries EXCEPT ![c] = @ + 1]
                       ELSE /\ pc' = [pc EXCEPT ![c] = "refused"]
                            /\ UNCHANGED retries
             ELSE /\ Admit(c, IF Isolation = "RR" THEN seen[c] ELSE Room)
                  /\ UNCHANGED retries
  /\ UNCHANGED <<spent, limit, changed, seen, snapVer, live, consumed, used, resolved, multi>>

---------------------------------------------------------------------------
(* The call. The provider bills it, whatever happens to the attempt next.   *)
(* A stale attempt may still make it: it doesn't know yet that its lease is  *)
(* gone (contract section 6, item 9: what is in flight runs to its end).     *)
(* A proven bound means the bill is at most the reservation.                *)

Call(c) ==
  /\ pc[c] = "reserved"
  /\ \E a \in 0..MaxUse(c) :
       /\ consumed' = [consumed EXCEPT ![c] = a]
       /\ used' = [used EXCEPT ![c] = a]
  /\ pc' = [pc EXCEPT ![c] = "called"]
  /\ UNCHANGED <<spent, reserved, limit, changed, ver, hold, seen, snapVer, retries, live,
                 resolved, overspent, multi>>

(* Settling, fenced: the task row's lock, the lease checked, then the hold   *)
(* deleted and the row updated. A stale attempt (live false) gets lease_lost *)
(* and writes nothing, unless SettleUnfenced. A usage past the reservation  *)
(* (Estimate only) is recorded: spent grows by it.                          *)
Settle(c) ==
  /\ pc[c] = "called"
  /\ IF live[Owner(c)] \/ Variant = "SettleUnfenced"
       THEN /\ spent' = spent + used[c]
            /\ reserved' = reserved - Res
            /\ ver' = ver + 1
            /\ hold' = [hold EXCEPT ![c] = FALSE]
            /\ resolved' = [resolved EXCEPT ![c] = IF @ = "none" THEN "settled" ELSE "twice"]
            /\ overspent' = Over(spent + used[c], reserved - Res, limit)
       ELSE UNCHANGED <<spent, reserved, ver, hold, resolved, overspent>>
  /\ pc' = [pc EXCEPT ![c] = "settled"]
  /\ UNCHANGED <<limit, changed, seen, snapVer, retries, live, consumed, used, multi>>

(* An attempt ends: completed, failed, crashed and reaped, lost, cancelled.  *)
(* Every hold it still has is charged in full (released, in ReleaseOnEnd),  *)
(* summed by budget, in the same transaction; ChargeOnce charges one hold's *)
(* amount but deletes them all. The SDK's process may still run on.         *)
EndAttempt(a) ==
  /\ live[a]
  /\ live' = [live EXCEPT ![a] = FALSE]
  /\ LET held == {c \in a : hold[c]}
         n == Cardinality(held)
         charge == IF Variant = "ChargeOnce" /\ n > 0 THEN Res ELSE Res * n
     IN /\ spent' = IF Variant = "ReleaseOnEnd" THEN spent ELSE spent + charge
        /\ reserved' = reserved - charge
        /\ ver' = IF n > 0 THEN ver + 1 ELSE ver
        /\ hold' = [c \in Calls |-> IF c \in held THEN FALSE ELSE hold[c]]
        /\ resolved' = [c \in Calls |-> IF c \in held
                          THEN (IF Variant = "ReleaseOnEnd" THEN "released" ELSE "charged")
                          ELSE resolved[c]]
        /\ multi' = (multi \/ n >= 2)
  /\ pc' = [c \in Calls |-> IF c \in a /\ pc[c] \in {"idle", "begun", "read"} THEN "gone" ELSE pc[c]]
  /\ UNCHANGED <<limit, changed, seen, snapVer, retries, consumed, used, overspent>>

(* put_budget changes the limit once, under the row lock: spent and         *)
(* reserved are kept (LimitResets loses them). A limit lowered below        *)
(* spent + reserved is the administrator's: reservations answer exhausted  *)
(* until settlements or a raise make room; it is no overspend.             *)
ChangeLimit ==
  /\ ~changed
  /\ changed' = TRUE
  /\ limit' = Limit2
  /\ ver' = ver + 1
  /\ IF Variant = "LimitResets"
       THEN spent' = 0 /\ reserved' = 0
       ELSE UNCHANGED <<spent, reserved>>
  /\ UNCHANGED <<hold, pc, seen, snapVer, retries, live, consumed, used, resolved, overspent, multi>>

Done(c) == pc[c] \in {"settled", "refused", "unbounded", "gone"} /\ ~live[Owner(c)]

Next ==
  \/ \E c \in Calls : RefuseUnbounded(c) \/ Begin(c) \/ ReadUnlocked(c) \/ Reserve(c) \/ Call(c)
                      \/ Settle(c)
  \/ \E a \in Attempts : EndAttempt(a)
  \/ ChangeLimit
  \/ ((\A c \in Calls : Done(c)) /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars /\ \A a \in Attempts : WF_vars(EndAttempt(a))

---------------------------------------------------------------------------
(* Invariants.                                                               *)

\* The guarantee: no reservation or settlement takes spent + reserved past
\* the limit (an administrator's lower limit is theirs, above).
NoOverspend == ~overspent

\* The row's reserved is exactly the holds that exist.
ReservedMatchesHolds == reserved = Res * Cardinality({c \in Calls : hold[c]})

\* Every hold is resolved once, and spent is exactly what was resolved.
Sum(f, S) == LET F[T \in SUBSET S] == IF T = {} THEN 0 ELSE LET x == CHOOSE x \in T : TRUE IN f[x] + F[T \ {x}]
             IN F[S]
Charges == [c \in Calls |-> CASE resolved[c] = "settled" -> used[c]
                              [] resolved[c] = "charged" -> Res
                              [] OTHER -> 0]
SpentAccounted ==
  /\ \A c \in Calls : resolved[c] \in {"none", "settled", "charged", "released"}
  /\ spent = Sum(Charges, Calls)

\* Nothing the provider billed goes uncounted: each billed call is still
\* held (reserved covers it) or counted in spent at least at what it used.
NoUndercount == \A c \in Calls : consumed[c] > 0 => (hold[c] \/ resolved[c] \in {"settled", "charged"})

\* B2's precondition at work: no call bills more than it reserved, and no
\* call without a proven bound reaches the provider.
WithinReservation == \A c \in Calls : consumed[c] <= Res
UnboundedNeverCalled == \A c \in Unbounded : Variant # "Estimate" => consumed[c] = 0 /\ ~hold[c]

\* Liveness: every hold is resolved once its attempt ends.
HoldsResolve == <>[](\A c \in Calls : ~hold[c])

\* Witnesses: the correct model reaches an exhaustion, a charge in full, a
\* stale settle refused, an attempt's end charging several holds, an
\* unbounded call refused, and a limit lowered below spent + reserved.
NeverRefused == \A c \in Calls : pc[c] # "refused"
NeverCharged == \A c \in Calls : resolved[c] # "charged"
NeverStaleSettle == ~\E c \in Calls : pc[c] = "settled" /\ resolved[c] = "charged"
NeverRetried == \A c \in Calls : retries[c] = 0
NeverMultiCharge == ~multi
NeverUnbounded == \A c \in Calls : pc[c] # "unbounded"
NeverOverLimit == spent + reserved <= limit
=============================================================================
