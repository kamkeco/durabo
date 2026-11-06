----------------------------- MODULE AgentBudget -----------------------------
(***************************************************************************)
(* Budgets for model and tool calls (E22, docs/design/agents.md 2.4, a      *)
(* design not built yet). A budget is one row: limit, spent, reserved.      *)
(* Before a call, budget_reserve locks the row (FOR NO KEY UPDATE, under    *)
(* the task's lease) and adds the call's reservation to `reserved` only if  *)
(* spent + reserved + it stays within the limit, writing a hold owned by    *)
(* the attempt. After the call, budget_settle, fenced to the lease, deletes *)
(* the hold and moves the reservation from `reserved` to `spent` at the     *)
(* usage the provider reported. Whatever ends an attempt (its completion,   *)
(* a crash reaped by tick, a lost lease, a cancellation) charges every hold *)
(* the attempt still has in full, in that same transaction, under the task  *)
(* row lock that settle's fence takes too.                                  *)
(*                                                                         *)
(* Each call is one try, made by an attempt of its own (a retried call is   *)
(* another try: another element of Calls). The provider bills `consumed`   *)
(* when the call happens, whatever becomes of the attempt afterwards. Each  *)
(* action is one atomic step but where another transaction can come        *)
(* between two statements; the budget row's lock is explicit, and a row    *)
(* version stands for what a snapshot saw.                                  *)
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
(* after its attempt ended); "Overrun" (a call may use more than it         *)
(* reserved, which settle records).                                         *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Calls, Res, Limit, Isolation, Variant, MaxRetries

VARIABLES
  spent, reserved,  \* the budget row, as committed
  ver,              \* the row's version: one more at every committed change
  hold,             \* each call: its hold exists (committed)
  pc,               \* each call: see Phases
  seen,             \* each call: the room its deciding read saw
  snapVer,          \* each call under RR: the row version its snapshot holds
  retries,          \* each call: 40001 retries so far
  live,             \* each call: its attempt still holds the lease
  consumed,         \* each call: what the provider billed (ghost)
  used,             \* each call: what the provider reported to the SDK
  resolved          \* each call: "none", "settled", "charged" or "released" (ghost)

vars == <<spent, reserved, ver, hold, pc, seen, snapVer, retries, live, consumed, used, resolved>>

Phases == {"idle", "begun", "read", "reserved", "called", "settled", "refused", "gone"}
MaxUse == IF Variant = "Overrun" THEN Res + 1 ELSE Res

TypeOK ==
  /\ spent \in Nat /\ reserved \in Int /\ ver \in Nat
  /\ hold \in [Calls -> BOOLEAN]
  /\ pc \in [Calls -> Phases]
  /\ seen \in [Calls -> Int]
  /\ snapVer \in [Calls -> Nat]
  /\ retries \in [Calls -> 0..MaxRetries]
  /\ live \in [Calls -> BOOLEAN]
  /\ consumed \in [Calls -> 0..MaxUse]
  /\ used \in [Calls -> 0..MaxUse]
  /\ resolved \in [Calls -> {"none", "settled", "charged", "released", "twice"}]

Init ==
  /\ spent = 0 /\ reserved = 0 /\ ver = 0
  /\ hold = [c \in Calls |-> FALSE]
  /\ pc = [c \in Calls |-> "idle"]
  /\ seen = [c \in Calls |-> 0]
  /\ snapVer = [c \in Calls |-> 0]
  /\ retries = [c \in Calls |-> 0]
  /\ live = [c \in Calls |-> TRUE]
  /\ consumed = [c \in Calls |-> 0]
  /\ used = [c \in Calls |-> 0]
  /\ resolved = [c \in Calls |-> "none"]

Room == Limit - spent - reserved

---------------------------------------------------------------------------
(* Reserving. The transaction's first statement is the lease's lock         *)
(* (lock_lease), which under RR takes the snapshot.                         *)

Begin(c) ==
  /\ pc[c] = "idle" /\ live[c]
  /\ pc' = [pc EXCEPT ![c] = "begun"]
  /\ snapVer' = [snapVer EXCEPT ![c] = ver]
  /\ seen' = [seen EXCEPT ![c] = Room]   \* what the snapshot holds (RR, RRStale)
  /\ UNCHANGED <<spent, reserved, ver, hold, retries, live, consumed, used, resolved>>

\* NoLock: the room read by a statement of its own, unlocked.
ReadUnlocked(c) ==
  /\ Variant = "NoLock"
  /\ pc[c] = "begun"
  /\ pc' = [pc EXCEPT ![c] = "read"]
  /\ seen' = [seen EXCEPT ![c] = Room]
  /\ UNCHANGED <<spent, reserved, ver, hold, snapVer, retries, live, consumed, used, resolved>>

Admit(c, room) ==
  IF room >= Res
    THEN /\ reserved' = reserved + Res
         /\ ver' = ver + 1
         /\ hold' = [hold EXCEPT ![c] = TRUE]
         /\ pc' = [pc EXCEPT ![c] = "reserved"]
    ELSE /\ UNCHANGED <<reserved, ver, hold>>
         /\ pc' = [pc EXCEPT ![c] = "refused"]   \* exhausted

\* The locking read and the update, in the row lock: one step, since nothing
\* else can change the row while it's held. The lease's fence holds too: the
\* task row is locked from Begin, so an attempt that has ended can't be here
\* (live[c]).
Reserve(c) ==
  /\ live[c]
  /\ \/ /\ Variant = "NoLock" /\ pc[c] = "read"
        /\ Admit(c, seen[c])     \* UPDATE ... SET reserved = reserved + n, no recheck
        /\ UNCHANGED retries
     \/ /\ Variant # "NoLock" /\ pc[c] = "begun"
        /\ IF Isolation = "RR" /\ Variant # "RRStale" /\ snapVer[c] # ver
             THEN \* 40001: the row changed since the snapshot. Rolled back, retried.
                  /\ UNCHANGED <<reserved, ver, hold>>
                  /\ IF retries[c] < MaxRetries
                       THEN /\ pc' = [pc EXCEPT ![c] = "idle"]
                            /\ retries' = [retries EXCEPT ![c] = @ + 1]
                       ELSE /\ pc' = [pc EXCEPT ![c] = "refused"]
                            /\ UNCHANGED retries
             ELSE /\ Admit(c, IF Isolation = "RR" THEN seen[c] ELSE Room)
                  /\ UNCHANGED retries
  /\ UNCHANGED <<spent, seen, snapVer, live, consumed, used, resolved>>

---------------------------------------------------------------------------
(* The call. The provider bills it, whatever happens to the attempt next.   *)
(* A stale attempt may still make it: it doesn't know yet that its lease is  *)
(* gone (contract section 6, item 9: what is in flight runs to its end).     *)

Call(c) ==
  /\ pc[c] = "reserved"
  /\ \E a \in 0..MaxUse :
       /\ consumed' = [consumed EXCEPT ![c] = a]
       /\ used' = [used EXCEPT ![c] = a]
  /\ pc' = [pc EXCEPT ![c] = "called"]
  /\ UNCHANGED <<spent, reserved, ver, hold, seen, snapVer, retries, live, resolved>>

(* Settling, fenced: the task row's lock, the lease checked, then the hold   *)
(* deleted and the row updated. A stale attempt (live false) gets lease_lost *)
(* and writes nothing, unless SettleUnfenced.                               *)
Settle(c) ==
  /\ pc[c] = "called"
  /\ IF live[c] \/ Variant = "SettleUnfenced"
       THEN /\ spent' = spent + used[c]
            /\ reserved' = reserved - Res
            /\ ver' = ver + 1
            /\ hold' = [hold EXCEPT ![c] = FALSE]
            /\ resolved' = [resolved EXCEPT ![c] = IF @ = "none" THEN "settled" ELSE "twice"]
       ELSE UNCHANGED <<spent, reserved, ver, hold, resolved>>
  /\ pc' = [pc EXCEPT ![c] = "settled"]
  /\ UNCHANGED <<seen, snapVer, retries, live, consumed, used>>

(* An attempt ends: completed, failed, crashed and reaped, lost, cancelled.  *)
(* Its holds are charged in full (released, in ReleaseOnEnd) in the same     *)
(* transaction. The SDK's process may still run on (a stale attempt).       *)
EndAttempt(c) ==
  /\ live[c]
  /\ live' = [live EXCEPT ![c] = FALSE]
  /\ IF hold[c]
       THEN /\ spent' = IF Variant = "ReleaseOnEnd" THEN spent ELSE spent + Res
            /\ reserved' = reserved - Res
            /\ ver' = ver + 1
            /\ hold' = [hold EXCEPT ![c] = FALSE]
            /\ resolved' = [resolved EXCEPT ![c] = IF Variant = "ReleaseOnEnd" THEN "released" ELSE "charged"]
       ELSE UNCHANGED <<spent, reserved, ver, hold, resolved>>
  /\ pc' = [pc EXCEPT ![c] = IF @ \in {"idle", "begun", "read"} THEN "gone" ELSE @]
  /\ UNCHANGED <<seen, snapVer, retries, consumed, used>>

Done(c) == pc[c] \in {"settled", "refused", "gone"} /\ ~live[c]

Next ==
  \/ \E c \in Calls : Begin(c) \/ ReadUnlocked(c) \/ Reserve(c) \/ Call(c) \/ Settle(c) \/ EndAttempt(c)
  \/ ((\A c \in Calls : Done(c)) /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars /\ \A c \in Calls : WF_vars(EndAttempt(c))

---------------------------------------------------------------------------
(* Invariants.                                                               *)

\* The guarantee: what is spent and reserved never passes the limit.
NoOverspend == spent + reserved <= Limit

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

\* Liveness: every hold is resolved once its attempt ends.
HoldsResolve == <>[](\A c \in Calls : ~hold[c])

\* Witnesses: the correct model reaches an exhaustion, a charge in full and a
\* stale settle refused.
NeverRefused == \A c \in Calls : pc[c] # "refused"
NeverCharged == \A c \in Calls : resolved[c] # "charged"
NeverStaleSettle == ~\E c \in Calls : pc[c] = "settled" /\ resolved[c] = "charged"
NeverRetried == \A c \in Calls : retries[c] = 0
=============================================================================
