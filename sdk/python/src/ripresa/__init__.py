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
from ._errors import (
    Abandoned,
    Cancelled,
    CodecError,
    ControlFlow,
    LeaseLost,
    Nondeterminism,
    NonRetryable,
    NotInstalled,
    ProtocolMismatch,
    ResultTimeout,
    RipresaError,
    StepError,
    StepTimeout,
    Suspended,
    TaskCancelled,
    TaskFailed,
    TaskNotFound,
    TransactionEnded,
    ValueProfileError,
    WorkerStopping,
    WrongDatabase,
)
from ._lease import EXIT_KEEPER_FAILED, EXIT_STUCK_HANDLER
from ._profile import RetryPolicy
from ._sql import CancelOutcome, TaskInfo, TaskState
from ._task import EnqueueItem, EnqueueOptions, SyncTask, SyncTaskRef, Task, TaskRef
from ._work import untracked
from ._worker import Worker

__version__ = SDK_VERSION

__all__ = [
    "EXIT_KEEPER_FAILED",
    "EXIT_STUCK_HANDLER",
    "PROTOCOL",
    "Abandoned",
    "App",
    "CancelOutcome",
    "Cancelled",
    "CodecError",
    "Context",
    "ControlFlow",
    "EnqueueItem",
    "EnqueueOptions",
    "FencingToken",
    "LeaseLost",
    "NonRetryable",
    "Nondeterminism",
    "NotInstalled",
    "ProtocolMismatch",
    "ResultTimeout",
    "RetryPolicy",
    "RipresaError",
    "StepError",
    "StepTimeout",
    "Suspended",
    "SyncApp",
    "SyncContext",
    "SyncTask",
    "SyncTaskRef",
    "Task",
    "TaskCancelled",
    "TaskFailed",
    "TaskInfo",
    "TaskNotFound",
    "TaskRef",
    "TaskState",
    "TransactionEnded",
    "ValueProfileError",
    "Worker",
    "WorkerStopping",
    "WrongDatabase",
    "__version__",
    "enable_logging",
    "untracked",
]
