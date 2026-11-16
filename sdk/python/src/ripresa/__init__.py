"""Ripresa: durable execution on plain PostgreSQL.

import ripresa

app = ripresa.App("postgresql://...")

@app.task("greet", queue="default")
async def greet(ctx: ripresa.Context, name: str) -> str:
    text = await ctx.step("compose", lambda: f"hello {name}")
    await ctx.sleep(5)
    return text

ref = await greet.enqueue("world")      # type-checked against the handler
await app.worker(concurrency=8).run()   # in a worker process
"""

from ._app import App, SyncApp
from ._conn import PROTOCOL, SDK_VERSION, enable_logging
from ._context import Context, FencingToken, SyncContext
from ._encryption import Encryption
from ._errors import (
    Abandoned,
    Cancelled,
    CodecError,
    ContinuedAsNew,
    ControlFlow,
    LeaseLost,
    MigrationError,
    MigrationLockHeld,
    Nondeterminism,
    NonRetryable,
    NotInstalled,
    ProtocolMismatch,
    ResultTimeout,
    RipresaError,
    SessionSettingsError,
    StepError,
    StepTimeout,
    Suspended,
    TaskBound,
    TaskCancelled,
    TaskFailed,
    TaskNotFound,
    TransactionEnded,
    ValueProfileError,
    VersionDrained,
    WaitCancelled,
    WaitDeadlock,
    WorkerStopping,
    WrongDatabase,
)
from ._health import Health
from ._lease import EXIT_KEEPER_FAILED, EXIT_STUCK_HANDLER
from ._migrate import MigrateResult, MigrationState, PlannedStep, StepRun
from ._profile import Deadlines, RetryPolicy
from ._schedules import Reconciled, Schedule
from ._sql import CancelOutcome, TaskInfo, TaskState
from ._task import EnqueueItem, EnqueueOptions, SyncTask, SyncTaskRef, Task, TaskRef
from ._waits import (
    AllDone,
    Child,
    ChildCancelled,
    ChildFailed,
    ChildOutcome,
    ChildSucceeded,
    FirstDone,
    Received,
    SendResult,
    TimedOut,
)
from ._work import untracked
from ._worker import Worker

__version__ = SDK_VERSION

__all__ = [
    "EXIT_KEEPER_FAILED",
    "EXIT_STUCK_HANDLER",
    "PROTOCOL",
    "Abandoned",
    "AllDone",
    "App",
    "CancelOutcome",
    "Cancelled",
    "Child",
    "ChildCancelled",
    "ChildFailed",
    "ChildOutcome",
    "ChildSucceeded",
    "CodecError",
    "Context",
    "ContinuedAsNew",
    "ControlFlow",
    "Deadlines",
    "Encryption",
    "EnqueueItem",
    "EnqueueOptions",
    "FencingToken",
    "FirstDone",
    "Health",
    "LeaseLost",
    "MigrateResult",
    "MigrationError",
    "MigrationLockHeld",
    "MigrationState",
    "NonRetryable",
    "Nondeterminism",
    "NotInstalled",
    "PlannedStep",
    "ProtocolMismatch",
    "Received",
    "Reconciled",
    "ResultTimeout",
    "RetryPolicy",
    "RipresaError",
    "Schedule",
    "SendResult",
    "SessionSettingsError",
    "StepError",
    "StepRun",
    "StepTimeout",
    "Suspended",
    "SyncApp",
    "SyncContext",
    "SyncTask",
    "SyncTaskRef",
    "Task",
    "TaskBound",
    "TaskCancelled",
    "TaskFailed",
    "TaskInfo",
    "TaskNotFound",
    "TaskRef",
    "TaskState",
    "TimedOut",
    "TransactionEnded",
    "ValueProfileError",
    "VersionDrained",
    "WaitCancelled",
    "WaitDeadlock",
    "Worker",
    "WorkerStopping",
    "WrongDatabase",
    "__version__",
    "enable_logging",
    "untracked",
]
