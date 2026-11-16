"""Exceptions.

Two families:

* Ordinary errors (``RipresaError`` and friends) are ``Exception`` subclasses, raised to callers.
* Control flow (``ControlFlow`` and its subclasses) are ``BaseException`` subclasses that the
  worker uses to unwind a handler: a suspension, a cancellation, a lost lease, nondeterminism, a
  shutdown. ``except Exception`` can't swallow them, and once one has been raised in a run, every
  further durable call in that run raises it again without running anything.
"""

from __future__ import annotations

from typing import Any


class RipresaError(Exception):
    """Base class for Ripresa's ordinary errors."""


class ValueProfileError(RipresaError, ValueError):
    """A value is outside the engine's value profile, detected before any round trip.

    ``field`` names the offending argument or option, like the engine's SQLSTATE 22023 errors.
    """

    def __init__(self, field: str, message: str) -> None:
        # A path into a payload can hold its keys: at most about 200 characters of it.
        field = field if len(field) <= 200 else field[:200] + "…"
        super().__init__(field, message)  # both: a replay builds it again from its args
        self.field = field

    def __str__(self) -> str:
        return f"{self.field}: {self.args[1]}" if len(self.args) == 2 else super().__str__()


class CodecError(RipresaError, ValueError):
    """A JSON value can't be decoded into the declared payload, result or step type."""


class ProtocolMismatch(RipresaError):
    """The database speaks a protocol range that doesn't include this SDK's protocol."""


class NotATestInstall(RipresaError):
    """An App on a virtual clock met a database that isn't a test install (PY15-B1, PY16-B2): the
    engine ignores ``ripresa.fake_now`` there, so the test points at a database that may be
    production. Since Python round 18 the lease timers are real, so this guards the test's target,
    not a lease's safety."""


class NotInstalled(RipresaError):
    """The database has no Ripresa engine installed; call ``migrate()`` first."""


class SessionSettingsError(RipresaError):
    """The sessions the SDK would use don't run with the settings it needs (core contract, section
    6, items 2 and 21): READ COMMITTED, a statement timeout above 0 and within its bound (a third of
    the worker's lease), and an idle-in-transaction timeout above 0 and within its bound. The SDK
    sends them as startup options, which a transaction pooler such as PgBouncer drops; then the
    role or the database must carry them (``ALTER ROLE ... SET``, which the message gives). Raised
    when a worker starts, or when a producer's pool opens, before anything else runs.

    ``found`` is what the session had: ``isolation``, ``statement_timeout_ms``,
    ``idle_in_transaction_ms`` and ``role``."""

    def __init__(self, message: str, found: dict[str, Any]) -> None:
        super().__init__(message)
        self.found = found


class MigrationError(RipresaError):
    """``migrate()`` stopped. ``call`` names the engine call that failed outside a step; for a
    step's failure, ``version``, ``step``, ``kind`` and ``phase`` name the step, whose error the
    engine recorded. ``sqlstate`` is the error's, None when the session ended. The next run resumes
    where this one stopped (core contract, "Upgrades and history (E17)", the loop, call 6)."""

    def __init__(
        self,
        message: str,
        *,
        sqlstate: str | None = None,
        call: str | None = None,
        version: int | None = None,
        step: int | None = None,
        kind: str | None = None,
        phase: str | None = None,
    ) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        self.call = call
        self.version = version
        self.step = step
        self.kind = kind
        self.phase = phase


class MigrationLockHeld(MigrationError):
    """Another session held the migration lock until the wait ran out (``migrate_lock`` answered
    ``held``). ``advice`` is the engine's: who holds it, and who may end it; ``pid`` its session."""

    def __init__(self, message: str, *, advice: str, pid: int | None) -> None:
        super().__init__(message, sqlstate="55P03", call="migrate_lock")
        self.advice = advice
        self.pid = pid


class TaskFailed(RipresaError):
    """The awaited task ended in ``failed``. ``error`` is the engine's error object."""

    def __init__(self, task_id: object, error: dict[str, Any] | None) -> None:
        err = error or {}
        super().__init__(f"task {task_id} failed: {err.get('type', 'Error')}: {err.get('message', '')}")
        self.task_id = task_id
        self.error = err


class TaskCancelled(RipresaError):
    """The awaited task ended in ``cancelled``."""

    def __init__(self, task_id: object) -> None:
        super().__init__(f"task {task_id} was cancelled")
        self.task_id = task_id


class TaskNotFound(RipresaError):
    """No task has this id."""


class ResultTimeout(RipresaError, TimeoutError):
    """``result(timeout=...)`` ran out of time before the task finished."""


class StepTimeout(RipresaError, TimeoutError):
    """A step ran longer than its ``timeout``. Counts as a failed step attempt."""


class StepError(RipresaError):
    """A step failed with an exception a replay couldn't raise again: its class can't be imported
    (one defined inside a function, say) or rebuilt. The handler gets this instead, on the first
    run and on every replay alike, so both take the same branch. ``type_name`` is the original
    exception's ``module.QualifiedName`` and ``message`` its message.

    A database error the server sent (psycopg's errors with an SQLSTATE) is stored as
    ``{"type": "DatabaseError", "message", "sqlstate"}`` (core contract, section 6, item 17) and
    reaches the handler as a ``StepError`` whose ``type_name`` is ``DatabaseError`` and whose
    ``sqlstate`` is the code (``"23505"``), on the first run as on replay; ``sqlstate`` is None for
    any other."""

    sqlstate: str | None = None

    def __init__(self, type_name: str, message: str, retryable: bool = True, sqlstate: str | None = None) -> None:
        super().__init__(type_name, message)
        self.type_name = type_name
        self.message = message
        self.retryable = retryable  # False when it stands for a NonRetryable: fails the task for good
        if sqlstate is not None:
            self.sqlstate = sqlstate

    def __str__(self) -> str:
        text = f"{self.type_name}: {self.message}"
        return text if self.sqlstate is None else f"{text} (SQLSTATE {self.sqlstate})"


class NonRetryable(Exception):
    """Raise this (or a subclass) from a handler or step to fail the task without retrying."""


class WrongDatabase(RipresaError, NonRetryable):
    """``ctx.transaction`` was given a connection to a database other than the engine's: the step's
    SQL and its checkpoint must commit in one transaction, so on the engine's database. Raised before
    anything runs on it; the task fails without retrying unless the handler catches it."""


class TransactionEnded(RipresaError, NonRetryable):
    """The function of a ``ctx.transaction`` step ended the step's transaction itself (a ``COMMIT``
    or ``ROLLBACK`` it ran): what it committed is outside the step, and the rest rolled back. No
    checkpoint is written and the step doesn't run again; the task fails without retrying unless the
    handler catches it, and if the handler retries the task, the SQL the step committed may run
    again."""


class TaskBound(RipresaError):
    """A per-task bound of the engine (RP003): a spawn beyond its queue's ``max_task_children``
    children that aren't final (``bound`` is ``"children"``), or a send beyond the target's
    ``max_task_messages`` unconsumed messages (``"messages"``), or a run's 1,001st patch
    (``"patches"``, ``ctx.patched``: raised by the durable call that recorded it, or by the
    outcome). The engine names the bound in the
    error's CONSTRAINT field, which is what ``bound`` reads; None when it names neither. Stored with
    the type ``task_bound``. A spawn or a durable send that raises it leaves its sequence number
    without a record, so the attempt makes no durable call after it (it may continue as new)."""

    def __init__(self, message: str, bound: str | None = None) -> None:
        super().__init__(message, bound)  # both: a replay builds it again from its args
        self.bound = bound

    def __str__(self) -> str:
        return str(self.args[0])


class WaitDeadlock(RipresaError, NonRetryable):
    """``ctx.wait_all`` or ``ctx.wait_first`` without a timeout, by a task that keeps the only slot of
    a concurrency limit, for a child that needs that slot (RP005, core contract, "Flow control
    (E09)"): the wait could never end, so the engine refuses it before storing anything. A
    programming error of the workflow: the task fails without retrying unless the handler catches
    it, and no durable call may follow it (its sequence number has no record). Give the wait a
    timeout, the child a deadline or another key, or let the limit not keep slots. Stored with the
    type ``wait_deadlock``."""


class VersionDrained(RipresaError, NonRetryable):
    """The task's version is drained (RP004, core contract, "Changing workflow code (E11)"): an
    administrator stopped new tasks of that ``(queue, task, version)`` (``ripresa versions drain``),
    so an enqueue, an ``enqueue_many`` (the whole batch), a spawn or a ``continue_as_new`` into it
    creates nothing. Never retried: create the task at the version that replaced it. In a handler, a
    spawn that raises it leaves its sequence number without a record, so no durable call may follow
    (the handler may still continue as new into another version, or return, or raise); a task that
    fails with it fails without retrying. Stored with the type ``version_drained``. On your own
    connection it is raised inside your transaction, without a retry."""


class WaitCancelled(RipresaError, NonRetryable):
    """A replayed wait (``ctx.receive``, ``ctx.wait_all``, ``ctx.wait_first``) recorded the outcome
    cancelled: the task was cancelled while it waited, and an administrator has resumed it since. The
    handler may catch it; the task fails without retrying otherwise. Stored with the type
    ``wait_cancelled``."""


class ControlFlow(BaseException):
    """Base of the exceptions the worker uses to unwind a handler. Never catch these."""


class Suspended(ControlFlow):
    """The run suspended (a durable sleep); the task resumes later from its checkpoints."""


class Cancelled(ControlFlow):
    """Cancellation of the task was requested; the worker acknowledges it.

    ``acknowledged`` is True when the engine already cancelled the task (a durable call found the
    cancellation pending), so the worker has nothing left to report.
    """

    acknowledged: bool = False


class LeaseLost(ControlFlow):
    """This worker no longer holds the task's lease; another attempt may already be running."""


class Quarantined(ControlFlow):
    """The task can't be processed safely and was quarantined for an operator: a payload or a
    checkpoint this code can't decode, or nondeterminism."""


class Nondeterminism(Quarantined):
    """The code diverged from the checkpoints it is replaying; the task is quarantined."""


class ContinuedAsNew(Suspended):
    """``ctx.continue_as_new`` ended the run: the attempt succeeded, the history is gone, and the
    task runs again from the new payload, as its next run. Never catch it."""


class WorkerStopping(ControlFlow):
    """The worker is shutting down and released the task; it will run again elsewhere."""


class Abandoned(ControlFlow):
    """The attempt is ending (it suspends, its handler has settled, or the task is quarantined)
    while this piece of its code still runs: the worker aborted it (its task is cancelled), and its
    durable calls raise this. The attempt's outcome is written once every such piece has ended."""


# The ``type`` the database stores for an error the SDK made (STATUS: conformance conventions): one
# snake_case vocabulary, shared with the TypeScript SDK, in task errors, quarantine reasons and step
# failure records. The classes keep their Python names; a user's exception is stored with its class's.
NONDETERMINISM = "nondeterminism"
UNDECODABLE_CHECKPOINT = "undecodable_checkpoint"  # a payload or a checkpoint this code can't decode
UNKNOWN_TASK = "unknown_task"  # no handler for the claimed task
VALUE_PROFILE = "value_profile"
STEP_TIMEOUT = "step_timeout"
WRONG_DATABASE = "wrong_database"  # a transactional step on a connection to another database
TRANSACTION_ENDED = "transaction_ended"  # a transactional step's code ended its transaction
DATABASE_ERROR = "DatabaseError"  # a database error the server sent: {"type", "message", "sqlstate"}
TASK_BOUND = "task_bound"  # RP003, a per-task bound (E06)
WAIT_CANCELLED = "wait_cancelled"  # a replayed wait that recorded a cancellation (E06)
WAIT_DEADLOCK = "wait_deadlock"  # RP005, a wait that would deadlock a concurrency limit (E09)
VERSION_DRAINED = "version_drained"  # RP004, a drained version (E11)
SDK_ERROR_TYPES: dict[type[BaseException], str] = {
    ValueProfileError: VALUE_PROFILE,
    StepTimeout: STEP_TIMEOUT,
    WrongDatabase: WRONG_DATABASE,
    TransactionEnded: TRANSACTION_ENDED,
    TaskBound: TASK_BOUND,
    WaitCancelled: WAIT_CANCELLED,
    WaitDeadlock: WAIT_DEADLOCK,
    VersionDrained: VERSION_DRAINED,
}
"""The stored type of each SDK exception class a task error or a step failure record can hold."""
SDK_ERROR_CLASSES: dict[str, type[Exception]] = {
    VALUE_PROFILE: ValueProfileError,
    STEP_TIMEOUT: StepTimeout,
    WRONG_DATABASE: WrongDatabase,
    TRANSACTION_ENDED: TransactionEnded,
    TASK_BOUND: TaskBound,
    WAIT_CANCELLED: WaitCancelled,
    WAIT_DEADLOCK: WaitDeadlock,
    VERSION_DRAINED: VersionDrained,
}
"""The class a replay raises for each stored type of ``SDK_ERROR_TYPES``."""


def stored_type(cls: type) -> str:
    """The ``type`` an exception of class ``cls`` is stored with: the shared name of an SDK-made
    error, the class's qualified name otherwise."""
    shared = SDK_ERROR_TYPES.get(cls)
    return shared if shared is not None else str(cls.__qualname__)
