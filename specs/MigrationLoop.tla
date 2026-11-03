---------------------------- MODULE MigrationLoop ----------------------------
(***************************************************************************)
(* The migration loop (E17, protocol P4 of docs/design/upgrades-and-history *)
(* .md): the engine (sql/ripresa/970-974) plans and records every step, and *)
(* thin clients run the statements it hands out, as the owner, holding the *)
(* migration lock (advisory key 70) for their whole run.                    *)
(*                                                                          *)
(* One migration of three steps:                                            *)
(*   1 "undoes"     a nontx step whose cleanup undoes it: CREATE INDEX      *)
(*                  CONCURRENTLY, cleaned up by DROP INDEX CONCURRENTLY IF  *)
(*                  EXISTS;                                                 *)
(*   2 "completes"  a nontx step whose cleanup completes it: DETACH         *)
(*                  PARTITION ... CONCURRENTLY, cleaned up by DETACH ...    *)
(*                  FINALIZE, only when the detach is pending (cleanup_if); *)
(*   3 "tx"         a batch step (a tx step when Rows = 0): BEGIN,          *)
(*                  migrate_begin (which marks the transaction as the       *)
(*                  step's), the statement, migrate_done and COMMIT; the    *)
(*                  statement and its record commit together. A run that   *)
(*                  changes rows is reported again and commits, and the     *)
(*                  client runs the step again at once; Rows runs do, then *)
(*                  one that changes none is reported done. Its first run   *)
(*                  also creates a function the role map gives one role.    *)
(* A nontx statement leaves effect "none", "partial" (the invalid index,    *)
(* the pending detach: its first transaction committed) or "complete" (the  *)
(* postcondition holds). Every engine call is one atomic transaction; every *)
(* statement and cleanup is a client action that a crash can interrupt.     *)
(* So is the statement of a tx step, inside its transaction: a crash or a   *)
(* retried error rolls the transaction back, and its marker with it.        *)
(*                                                                          *)
(* A client may crash at any point: its session ends, which releases the    *)
(* lock, rolls back its open transaction and interrupts its statement or    *)
(* cleanup where it stands (client_connection_check_interval ends the       *)
(* server's side; the lock is the session's, so it goes with it). A        *)
(* statement or cleanup may also fail where it stands with an error the     *)
(* client retries (55P03, 40001, 40P01): the client keeps its session and   *)
(* asks migrate_next again. A client may also report a tx step after its    *)
(* transaction rolled back, in a new one (review R3: a driver outside       *)
(* autocommit sends BEGIN of its own): the engine refuses it, since the     *)
(* marker migrate_begin set ended with the step's transaction. Clients race *)
(* for the lock; a client stops (its run ends) on any other error, and      *)
(* every client starts at most MaxRuns runs. Crashes, retried errors and    *)
(* stray reports together are at most MaxFaults.                            *)
(*                                                                          *)
(* Every report (migrate_done, again included; migrate_cleaned) converges   *)
(* the privileges to the role map in its own transaction (Astra's E17 B2),  *)
(* so the batch's function is never committed callable beyond its roles; a *)
(* nontx statement or cleanup can't create one (format 1 allows only       *)
(* commands that can't), so only the batch's runs matter here. A client     *)
(* counts its failed attempts in a row, sets the count back to none at      *)
(* every committed report, again included, and stops (its run ends) when   *)
(* the MaxErrors-th attempt in a row fails (Astra's E17 S1).                *)
(*                                                                          *)
(* A tx or batch step's statement may also give an object of the schemas    *)
(* away, leaving every ACL as it found it, or write a cluster-wide catalog: *)
(* a role, a membership, a role or database setting, a tablespace, a        *)
(* parameter privilege or a database (round 7; round 6 checked memberships *)
(* alone, and the model's write stood for that one; it stands for any of    *)
(* them now, since the check refuses each the same way). A release that     *)
(* does is broken, and one that always does never applies, so such a        *)
(* statement is a fault here, bounded with the others. Every report that    *)
(* converges also checks every object's owner and its transaction's writes  *)
(* to those catalogs, and refuses either with 42501: the step's transaction *)
(* rolls back, and the client stops. So the database after any committed    *)
(* step matches the role map exactly: no function callable beyond its       *)
(* roles, every object the owner's, the cluster as the operator left it.    *)
(* Every call reads the state as it is when it runs, as at READ COMMITTED,  *)
(* the only level the loop runs at (round 7: the others are refused with    *)
(* 25000, tested on the engine): the model has no snapshots to refuse.      *)
(*                                                                          *)
(* Variant:                                                                 *)
(*   "correct"         as built (review F3 fixed);                          *)
(*   "clearonhandout"  migrate_next clears started when it hands a cleanup  *)
(*                     out, as the prototype did: a client killed during    *)
(*                     the cleanup leaves the step looking never started,   *)
(*                     and the statement is handed out again without its    *)
(*                     cleanup: must violate CleanStart;                    *)
(*   "norecheck"       after a cleanup the statement is handed out without  *)
(*                     checking the postcondition again, and a cleanup that *)
(*                     completes the step just clears started (the          *)
(*                     prototype's DETACH case): must violate CleanStart;   *)
(*   "nolock"          no migration lock: must violate MutualExclusion;     *)
(*   "retryinplace"    the client retries a failed statement or cleanup     *)
(*                     at once instead of asking migrate_next, as the       *)
(*                     prototype's client did: must violate CleanStart;     *)
(*   "nocleanupif"     a completing cleanup is handed out whatever the      *)
(*                     interruption left, so FINALIZE meets a detach that   *)
(*                     never began, fails on every run, and the migration   *)
(*                     is never applied: must violate EventuallyApplied;    *)
(*   "nomarker"        migrate_done takes a tx step's report in any         *)
(*                     transaction but one it begins (ee54b90's timing      *)
(*                     check), so a report after the step's transaction     *)
(*                     rolled back records the step without its effect:     *)
(*                     must violate DoneInPlace;                            *)
(*   "noconverge"      only migration_finish converges privileges (dd6d608):*)
(*                     the batch's first again commits its function         *)
(*                     callable beyond its roles: must violate              *)
(*                     NoOpenFunction;                                      *)
(*   "resetatstep"     the client sets its count back only when a step is   *)
(*                     done, not at a batch's again (dd6d608's reference    *)
(*                     client): errors each after a committed run stop it   *)
(*                     before MaxErrors failed in a row: must violate       *)
(*                     RetryStop;                                           *)
(*   "noownercheck"    the report checks owners only when it changed        *)
(*                     privileges (round 5: inside apply_grants, which      *)
(*                     runs only when privilege_changes returns rows), so   *)
(*                     a step that gives an object away and leaves every    *)
(*                     ACL as it found it commits: must violate             *)
(*                     RoleMapExact;                                        *)
(*   "nomembercheck"   the report doesn't look at the cluster-wide catalogs *)
(*                     (round 5 had no membership check), so a step that    *)
(*                     writes one commits: must violate RoleMapExact.       *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
    Clients,     \* client processes
    MaxRuns,     \* runs each client may start
    MaxFaults,   \* faults and retried errors, all clients together
    Rows,        \* the batch step's runs that change rows, each reported again
    MaxErrors,   \* a client stops when this many attempts in a row have failed
    Variant      \* "correct", "clearonhandout", "norecheck", "nolock", "retryinplace", "nocleanupif",
                 \* "nomarker", "noconverge", "resetatstep", "noownercheck" or "nomembercheck"

ASSUME MaxRuns \in Nat \ {0} /\ MaxFaults \in Nat /\ Rows \in Nat /\ MaxErrors \in Nat \ {0}
ASSUME Variant \in {"correct", "clearonhandout", "norecheck", "nolock", "retryinplace", "nocleanupif", "nomarker",
                    "noconverge", "resetatstep", "noownercheck", "nomembercheck"}

Kinds == <<"undoes", "completes", "tx">>
Steps == 1..Len(Kinds)
None == "none"
Effects == {"none", "partial", "complete"}

VARIABLES
    left,       \* the rows the batch step has left: runs still to report again
    errs,       \* errs[c]: c's count of failed attempts in a row
    open,       \* ghost: a function callable beyond its roles has committed
    foreign,    \* ghost: a step committed an object of the schemas given away, or a cluster-wide catalog written
    streak,     \* ghost: streak[c], c's failed attempts since its last committed report
    badStop,    \* ghost: a client stopped on retries before MaxErrors failed in a row
    effect,     \* effect[s]: what step s's statements have left in the catalogs
    started,    \* started[s]: migration_steps.started_at is set
    done,       \* done[s]: migration_steps.done_at is set
    applied,    \* migrations.applied_at is set
    holder,     \* the client whose session holds the migration lock, or None
    pc,         \* pc[c]: where client c is (below)
    cur,        \* cur[c]: the step c was handed, or 0
    runs,       \* runs[c]: runs c has started
    faults,     \* faults and retried errors so far
    commits,    \* ghost: commits[s], times tx step s committed
    cleanups,   \* ghost: cleanups[s], cleanups reported to the engine
    skips,      \* ghost: interrupted runs whose cleanup cleanup_if skipped
    cutClean    \* ghost: a client crashed during a cleanup

vars == <<left, errs, open, foreign, streak, badStop, effect, started, done, applied, holder, pc, cur, runs, faults, commits, cleanups, skips, cutClean>>
\* What the retry counter's ghosts leave alone.
counted == <<left, errs, open, streak, badStop>>

(* pc: "idle" (no run); "locking" (a run began, the lock is asked for);     *)
(* "next" (calls migrate_next); "tx" (BEGIN and migrate_begin); "txstmt"   *)
(* (the tx step's statement, in its transaction); "txdone" (migrate_done    *)
(* and COMMIT); "txowner", "txmember" (the same, after a statement that     *)
(* gave an object of the schemas away, or wrote a cluster-wide catalog);    *)
(* "stray" (reports a tx step in a new transaction after its own rolled     *)
(* back); "starting" (calls migrate_started); "stmt" (the nontx statement   *)
(* begins); "stmt2" (its first transaction committed); "report" (calls      *)
(* migrate_done); "clean" (runs the cleanup); "cleaned" (calls              *)
(* migrate_cleaned).                                                        *)
Pcs == {"idle", "locking", "next", "tx", "txstmt", "txdone", "txowner", "txmember", "stray", "starting", "stmt", "stmt2", "report", "clean", "cleaned"}
Active(c) == pc[c] \notin {"idle", "locking"}

TypeOK ==
    /\ left \in 0..Rows
    /\ errs \in [Clients -> 0..MaxErrors]
    /\ open \in BOOLEAN
    /\ foreign \in BOOLEAN
    /\ streak \in [Clients -> 0..MaxErrors]
    /\ badStop \in BOOLEAN
    /\ effect \in [Steps -> Effects]
    /\ started \in [Steps -> BOOLEAN]
    /\ done \in [Steps -> BOOLEAN]
    /\ applied \in BOOLEAN
    /\ holder \in Clients \cup {None}
    /\ pc \in [Clients -> Pcs]
    /\ cur \in [Clients -> 0..Len(Kinds)]
    /\ runs \in [Clients -> 0..MaxRuns]
    /\ faults \in 0..MaxFaults
    /\ commits \in [Steps -> Nat]
    /\ cleanups \in [Steps -> Nat]
    /\ skips \in Nat
    /\ cutClean \in BOOLEAN

Init ==
    /\ left = Rows
    /\ errs = [c \in Clients |-> 0]
    /\ open = FALSE
    /\ foreign = FALSE
    /\ streak = [c \in Clients |-> 0]
    /\ badStop = FALSE
    /\ effect = [s \in Steps |-> "none"]
    /\ started = [s \in Steps |-> FALSE]
    /\ done = [s \in Steps |-> FALSE]
    /\ applied = FALSE
    /\ holder = None
    /\ pc = [c \in Clients |-> "idle"]
    /\ cur = [c \in Clients |-> 0]
    /\ runs = [c \in Clients |-> 0]
    /\ faults = 0
    /\ commits = [s \in Steps |-> 0]
    /\ cleanups = [s \in Steps |-> 0]
    /\ skips = 0
    /\ cutClean = FALSE

\* The postcondition, read from the catalogs.
Verify(s) == effect[s] = "complete"
\* Whether migrate_next hands the cleanup out for a started step: cleanup_if
\* (detach_pending) for the completing step; always for the undoing one.
CleanupIf(s) == Kinds[s] = "undoes" \/ effect[s] = "partial" \/ Variant = "nocleanupif"
\* The first step not done, or 0.
NextStep == IF \E s \in Steps : ~done[s] THEN CHOOSE s \in Steps : ~done[s] /\ \A t \in Steps : ~done[t] => s <= t ELSE 0

\* Records step s done, and the migration applied with its last step.
RecordDone(s) ==
    /\ done' = [done EXCEPT ![s] = TRUE]
    /\ applied' = \A t \in Steps : t = s \/ done[t]

\* A committed report (migrate_done, again included, or migrate_cleaned): the
\* client's count of failed attempts in a row, and its back-off, start again.
Reported(c) ==
    /\ errs' = [errs EXCEPT ![c] = 0]
    /\ streak' = [streak EXCEPT ![c] = 0]

\* An attempt failed with an error the client retries: one more in a row. When
\* that makes MaxErrors, the client stops; badStop records a stop before
\* MaxErrors attempts failed in a row since its last committed report.
Failed(c) ==
    /\ errs' = [errs EXCEPT ![c] = @ + 1]
    /\ streak' = [streak EXCEPT ![c] = @ + 1]
    /\ badStop' = (badStop \/ (errs[c] + 1 >= MaxErrors /\ streak[c] + 1 < MaxErrors))
Stops(c) == errs[c] + 1 >= MaxErrors

\* The run ends: the session goes, and the lock with it.
EndRun(c) ==
    /\ pc' = [pc EXCEPT ![c] = "idle"]
    /\ cur' = [cur EXCEPT ![c] = 0]
    /\ holder' = IF holder = c THEN None ELSE holder

StartRun(c) ==
    /\ pc[c] = "idle" /\ runs[c] < MaxRuns
    /\ pc' = [pc EXCEPT ![c] = "locking"]
    /\ runs' = [runs EXCEPT ![c] = @ + 1]
    /\ errs' = [errs EXCEPT ![c] = 0]
    /\ streak' = [streak EXCEPT ![c] = 0]
    /\ UNCHANGED <<left, open, foreign, badStop, effect, started, done, applied, holder, cur, faults, commits, cleanups, skips, cutClean>>

\* migrate_lock: pg_try_advisory_lock; a client asks again until it is free.
TakeLock(c) ==
    /\ pc[c] = "locking"
    /\ holder = None \/ Variant = "nolock"
    /\ holder' = IF Variant = "nolock" THEN holder ELSE c
    /\ pc' = [pc EXCEPT ![c] = "next"]
    /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, started, done, applied, cur, runs, faults, commits, cleanups, skips, cutClean>>

\* The engine's own check: a call from a session without the lock fails.
Locked(c) == holder = c \/ Variant = "nolock"

\* migrate_next.
Next(c) ==
    /\ pc[c] = "next" /\ Locked(c)
    /\ LET s == NextStep IN
       IF s = 0 THEN
            /\ EndRun(c)
            /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, started, done, applied, runs, faults, commits, cleanups, skips, cutClean>>
       ELSE IF Kinds[s] = "tx" THEN
            /\ pc' = [pc EXCEPT ![c] = "tx"] /\ cur' = [cur EXCEPT ![c] = s]
            /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, started, done, applied, holder, runs, faults, commits, cleanups, skips, cutClean>>
       ELSE IF Verify(s) /\ (started[s] \/ Variant # "norecheck") THEN
            \* the effect is in place: done, without running anything
            /\ RecordDone(s)
            /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, started, holder, pc, cur, runs, faults, commits, cleanups, skips, cutClean>>
       ELSE IF started[s] /\ CleanupIf(s) THEN
            /\ pc' = [pc EXCEPT ![c] = "clean"] /\ cur' = [cur EXCEPT ![c] = s]
            /\ started' = IF Variant = "clearonhandout" THEN [started EXCEPT ![s] = FALSE] ELSE started
            /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, done, applied, holder, runs, faults, commits, cleanups, skips, cutClean>>
       ELSE
            \* not started, or interrupted before anything cleanup_if looks for
            /\ pc' = [pc EXCEPT ![c] = "starting"] /\ cur' = [cur EXCEPT ![c] = s]
            /\ started' = [started EXCEPT ![s] = FALSE]
            /\ skips' = IF started[s] THEN skips + 1 ELSE skips
            /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, done, applied, holder, runs, faults, commits, cleanups, cutClean>>

\* The marker migrate_begin sets (ripresa.step, transaction-local) names the
\* step for exactly as long as the transaction it ran in: from migrate_begin
\* to COMMIT, ROLLBACK or the session's end.
Marked(c) == pc[c] \in {"txstmt", "txdone", "txowner", "txmember"}

\* A tx step's transaction: BEGIN, then migrate_begin, which checks the lock
\* and marks the transaction as the step's.
TxBegin(c) ==
    /\ pc[c] = "tx" /\ Locked(c)
    /\ pc' = [pc EXCEPT ![c] = "txstmt"]
    /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, started, done, applied, holder, cur, runs, faults, commits, cleanups, skips, cutClean>>

\* The statement, inside the transaction: nothing shows before COMMIT. As a
\* fault, bounded with the others, it gives an object of the schemas away,
\* leaving every ACL as it found it, or writes a cluster-wide catalog (a
\* membership, a role, a setting, a tablespace, a parameter privilege, a
\* database: "txmember" keeps round 6's name).
TxStmt(c) ==
    /\ pc[c] = "txstmt"
    /\ \/ /\ pc' = [pc EXCEPT ![c] = "txdone"]
          /\ UNCHANGED faults
       \/ /\ faults < MaxFaults
          /\ faults' = faults + 1
          /\ \E w \in {"txowner", "txmember"} : pc' = [pc EXCEPT ![c] = w]
    /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, started, done, applied, holder, cur, runs, commits, cleanups, skips, cutClean>>

\* What a converging report refuses with 42501, whatever privileges it
\* changed: an object of the schemas another role owns (the owner check),
\* and a write to a cluster-wide catalog since migrate_begin (the cluster
\* check, round 6's membership check widened in round 7).
Refused(c) ==
    \/ pc[c] = "txowner" /\ Variant # "noownercheck"
    \/ pc[c] = "txmember" /\ Variant # "nomembercheck"

\* migrate_done, where the marker names the step, and COMMIT: the statement
\* and its record commit together (a crash before COMMIT rolls back both). A
\* refused report rolls the step's transaction back, and the client stops.
TxDone(c) ==
    /\ pc[c] \in {"txdone", "txowner", "txmember"} /\ Locked(c) /\ (Marked(c) \/ Variant = "nomarker")
    /\ IF Refused(c)
       THEN /\ EndRun(c)
            /\ UNCHANGED <<left, errs, open, foreign, streak, effect, done, applied, commits>>
       ELSE /\ commits' = [commits EXCEPT ![cur[c]] = @ + 1]
            \* The report converges the privileges in the run's own transaction, so the
            \* function the first run created commits granted to its roles only.
            /\ open' = (open \/ (Variant = "noconverge" /\ left = Rows))
            /\ foreign' = (foreign \/ pc[c] # "txdone")
            /\ streak' = [streak EXCEPT ![c] = 0]
            /\ IF left > 0
               THEN \* again: the run changed rows; the client begins the step again at once.
                    /\ left' = left - 1
                    /\ errs' = [errs EXCEPT ![c] = IF Variant = "resetatstep" THEN @ ELSE 0]
                    /\ pc' = [pc EXCEPT ![c] = "tx"]
                    /\ UNCHANGED <<effect, done, applied>>
               ELSE /\ effect' = [effect EXCEPT ![cur[c]] = "complete"]
                    /\ RecordDone(cur[c])
                    /\ errs' = [errs EXCEPT ![c] = 0]
                    /\ pc' = [pc EXCEPT ![c] = "next"]
                    /\ UNCHANGED left
            /\ UNCHANGED <<holder, cur>>
    /\ UNCHANGED <<badStop, started, runs, faults, cleanups, skips, cutClean>>

\* A tx step's report in a new transaction, after its own rolled back: the
\* marker ended with it, so migrate_done refuses, and the client stops. ee54b90
\* refused only a report that began its own transaction, and took this one.
StrayReport(c) ==
    /\ pc[c] = "stray" /\ Locked(c)
    /\ IF Marked(c) \/ Variant = "nomarker"
       THEN /\ RecordDone(cur[c])
            /\ pc' = [pc EXCEPT ![c] = "next"]
            /\ UNCHANGED <<holder, cur>>
       ELSE /\ EndRun(c) /\ UNCHANGED <<done, applied>>
    /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, started, runs, faults, commits, cleanups, skips, cutClean>>

\* migrate_started, committed before the statement.
Started(c) ==
    /\ pc[c] = "starting" /\ Locked(c)
    /\ started' = [started EXCEPT ![cur[c]] = TRUE]
    /\ pc' = [pc EXCEPT ![c] = "stmt"]
    /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, done, applied, holder, cur, runs, faults, commits, cleanups, skips, cutClean>>

\* The nontx statement's first transaction: it fails on what an earlier run
\* left (CREATE INDEX: "already exists"; DETACH: "already pending", "not a
\* partition"), and the client stops.
StmtBegin(c) ==
    /\ pc[c] = "stmt"
    /\ IF effect[cur[c]] = "none"
       THEN /\ effect' = [effect EXCEPT ![cur[c]] = "partial"]
            /\ pc' = [pc EXCEPT ![c] = "stmt2"]
            /\ UNCHANGED <<holder, cur>>
       ELSE /\ EndRun(c) /\ UNCHANGED effect
    /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, started, done, applied, runs, faults, commits, cleanups, skips, cutClean>>

\* Its end: the postcondition holds.
StmtEnd(c) ==
    /\ pc[c] = "stmt2"
    /\ effect' = [effect EXCEPT ![cur[c]] = "complete"]
    /\ pc' = [pc EXCEPT ![c] = "report"]
    /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, started, done, applied, holder, cur, runs, faults, commits, cleanups, skips, cutClean>>

\* migrate_done after a nontx statement: the postcondition must hold.
Report(c) ==
    /\ pc[c] = "report" /\ Locked(c)
    /\ IF Verify(cur[c])
       THEN /\ RecordDone(cur[c])
            /\ pc' = [pc EXCEPT ![c] = "next"]
            /\ Reported(c)
            /\ UNCHANGED <<holder, cur>>
       ELSE /\ EndRun(c) /\ UNCHANGED <<done, applied, errs, streak>>
    /\ UNCHANGED <<left, open, foreign, badStop, effect, started, runs, faults, commits, cleanups, skips, cutClean>>

\* The cleanup, run to its end. DROP INDEX CONCURRENTLY IF EXISTS leaves no
\* index; FINALIZE completes a pending detach, and fails on any other.
Clean(c) ==
    /\ pc[c] = "clean"
    /\ IF Kinds[cur[c]] = "undoes"
       THEN /\ effect' = [effect EXCEPT ![cur[c]] = "none"]
            /\ pc' = [pc EXCEPT ![c] = "cleaned"]
            /\ UNCHANGED <<holder, cur>>
       ELSE IF effect[cur[c]] = "partial"
       THEN /\ effect' = [effect EXCEPT ![cur[c]] = "complete"]
            /\ pc' = [pc EXCEPT ![c] = "cleaned"]
            /\ UNCHANGED <<holder, cur>>
       ELSE /\ EndRun(c) /\ UNCHANGED effect
    /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, started, done, applied, runs, faults, commits, cleanups, skips, cutClean>>

\* migrate_cleaned: a cleanup that undoes the step leaves it not started; one
\* that completes it must leave the postcondition holding, and the step done.
Cleaned(c) ==
    /\ pc[c] = "cleaned" /\ Locked(c)
    /\ IF Kinds[cur[c]] = "undoes" \/ Variant = "norecheck"
       THEN /\ started' = [started EXCEPT ![cur[c]] = FALSE]
            /\ cleanups' = [cleanups EXCEPT ![cur[c]] = @ + 1]
            /\ pc' = [pc EXCEPT ![c] = "next"]
            /\ Reported(c)
            /\ UNCHANGED <<done, applied, holder, cur>>
       ELSE IF Verify(cur[c])
       THEN /\ RecordDone(cur[c])
            /\ cleanups' = [cleanups EXCEPT ![cur[c]] = @ + 1]
            /\ pc' = [pc EXCEPT ![c] = "next"]
            /\ Reported(c)
            /\ UNCHANGED <<started, holder, cur>>
       ELSE /\ EndRun(c) /\ UNCHANGED <<started, done, applied, cleanups, errs, streak>>
    /\ UNCHANGED <<left, open, foreign, badStop, effect, runs, faults, commits, skips, cutClean>>

\* A crash anywhere in a run: the session ends where it stands.
Crash(c) ==
    /\ pc[c] # "idle" /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ cutClean' = (cutClean \/ pc[c] = "clean")
    /\ EndRun(c)
    /\ UNCHANGED <<left, errs, open, foreign, streak, badStop, effect, started, done, applied, runs, commits, cleanups, skips>>

\* A tx step's statement fails with an error the client retries: ROLLBACK,
\* which ends the transaction and its marker; the client records it, backs
\* off and asks migrate_next again, or (a fault of the client) reports the
\* step anyway in a transaction of its own.
TxFail(c) ==
    /\ pc[c] \in {"txstmt", "txdone", "txowner", "txmember"} /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ Failed(c)
    /\ IF Stops(c)
       THEN EndRun(c)
       ELSE /\ pc' \in {[pc EXCEPT ![c] = "next"], [pc EXCEPT ![c] = "stray"]}
            /\ UNCHANGED <<holder, cur>>
    /\ UNCHANGED <<left, open, foreign, effect, started, done, applied, runs, commits, cleanups, skips, cutClean>>

\* A statement or cleanup fails where it stands with an error the client
\* retries: it records it (migrate_failed changes nothing the model tracks),
\* backs off, and asks migrate_next again, still holding the lock. The
\* "retryinplace" client runs the same statement again at once.
Interrupt(c) ==
    /\ pc[c] \in {"stmt", "stmt2", "clean"} /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ cutClean' = (cutClean \/ pc[c] = "clean")
    /\ Failed(c)
    /\ IF Stops(c)
       THEN EndRun(c)
       ELSE /\ IF Variant = "retryinplace"
               THEN pc' = [pc EXCEPT ![c] = IF @ = "stmt2" THEN "stmt" ELSE @]
               ELSE pc' = [pc EXCEPT ![c] = "next"]
            /\ UNCHANGED <<holder, cur>>
    /\ UNCHANGED <<left, open, foreign, effect, started, done, applied, runs, commits, cleanups, skips>>

Work(c) ==
    StartRun(c) \/ TakeLock(c) \/ Next(c) \/ TxBegin(c) \/ TxStmt(c) \/ TxDone(c) \/ StrayReport(c)
    \/ Started(c) \/ StmtBegin(c) \/ StmtEnd(c) \/ Report(c) \/ Clean(c) \/ Cleaned(c)

\* Every run has ended and no client may start another: the end, which stutters.
Over == \A c \in Clients : pc[c] = "idle" /\ runs[c] = MaxRuns

NextState == (\E c \in Clients : Work(c) \/ Crash(c) \/ Interrupt(c) \/ TxFail(c)) \/ (Over /\ UNCHANGED vars)

Spec == Init /\ [][NextState]_vars /\ \A c \in Clients : WF_vars(Work(c))

-----------------------------------------------------------------------------
(* Safety.                                                                  *)

\* A nontx statement begins only where no earlier run left anything: never
\* twice without its cleanup in between, nor after its effect is in place.
CleanStart == \A c \in Clients : pc[c] = "stmt" => effect[cur[c]] = "none"

\* No two clients run steps at once.
MutualExclusion == \A c, d \in Clients : c # d => ~(Active(c) /\ Active(d))

\* A step is recorded done only with its effect in place, and steps finish in
\* order.
DoneInPlace == \A s \in Steps : done[s] => effect[s] = "complete" /\ \A t \in 1..(s - 1) : done[t]

\* Applied: every step's effect is in place, the batch step committed once
\* for each run that changed rows and once for the run that changed none.
AppliedOnce ==
    applied => \A s \in Steps : done[s] /\ effect[s] = "complete" /\ (Kinds[s] = "tx" => commits[s] = Rows + 1)

\* No committed step leaves a function callable beyond its roles.
NoOpenFunction == ~open

\* No committed step leaves an object of the schemas owned by another role, or
\* a cluster-wide catalog written: with NoOpenFunction, the database after any
\* committed step matches the role map exactly.
RoleMapExact == ~foreign

\* A client stops on retried errors only once MaxErrors attempts in a row have
\* failed since its last committed report.
RetryStop == ~badStop

(* Liveness: with faults bounded, some run gets through.                   *)
EventuallyApplied == <>applied

-----------------------------------------------------------------------------
(* Reachability witnesses: the correct model must violate each.             *)

NeverApplied == ~applied
\* An interrupted cleanup, then the migration applied all the same.
NeverCleanupCut == ~(cutClean /\ applied)
\* A cleanup that undid its step, reported, and the step done afterwards.
NeverUndoneThenDone == ~(cleanups[1] > 0 /\ done[1])
\* The completing cleanup finished its step.
NeverCompletedByCleanup == ~(cleanups[2] > 0 /\ done[2])
\* A started step that cleanup_if found nothing to clean for, run again.
NeverCleanupSkipped == skips = 0
\* One client waiting for the lock while another runs a step.
NeverRaced == ~\E c, d \in Clients : c # d /\ pc[c] = "locking" /\ Active(d)
\* A tx step reported outside its transaction (refused).
NeverStray == \A c \in Clients : pc[c] # "stray"
\* A batch run reported again, then a retried error, and the client going on.
NeverAgainThenRetried == ~(left < Rows /\ \E c \in Clients : streak[c] > 0 /\ pc[c] \notin {"idle", "locking"})
\* A step's statement that gave an object away or wrote a cluster-wide catalog,
\* before its report.
NeverGaveAway == \A c \in Clients : pc[c] \notin {"txowner", "txmember"}
=============================================================================
