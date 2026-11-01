// Ripresa: durable execution on plain PostgreSQL. The TypeScript SDK (epic E13), first slice.
//
//   const app = connect(process.env.DATABASE_URL);
//   const charge = app.task<Order, Receipt>('charge', { queue: 'orders' }, async (ctx, order) => { ... });
//   await charge.enqueue({ orderId: 'o-1', cents: 1250 });   // checked against Order by tsc
//   await app.worker({ concurrency: 16 }).run();               // until SIGTERM or SIGINT

export {
  App, type AppOptions, type Codec, connect, type Deadlines, type EnqueueItem, type EnqueueOptions, type Handler, type PgSettings,
  type Queryable, type SendResult, type SendTarget, type SpawnByNameOptions, type SpawnOptions, type TaskHandle, type TaskOptions, type TaskRef,
} from './app.ts';
export {
  type AllDone, type Child, type ChildOutcome, Context, type ContinueAsNewOptions, type FirstDone, type Received, type ReceiveOptions, type SendOptions,
  type SleepOptions, type StepCall, type StepOptions, type StepRetry, type StoredError, type TimedOut, type WaitOptions,
} from './context.ts';
export type {
  FireTime, OccurrenceOptions, ScheduleChange, ScheduleDefinition, ScheduleInfo, SchedulePolicies, ScheduleSpec, ScheduleStatus, ScheduleTiming,
} from './schedules.ts';
export { registerError } from './step-errors.ts';
export {
  Abandoned, Cancelled, ContinuedAsNew, ControlFlow, isControlFlow, LeaseLost, Nondeterminism, NonRetryableError, ProtocolMismatchError,
  Quarantined, ResultTimeoutError, rethrowControlFlow, RipresaError, StepError, StepTimeoutError, Suspended, TaskBoundError,
  TaskCancelledError, TaskFailedError, ValueProfileError, WaitCancelledError, WorkerStopping,
} from './errors.ts';
export { ConsoleLogger, type ConsoleLoggerOptions, type LogFields, type Logger, type LogLevel } from './log.ts';
export { type MigrateOptions, sqlDir } from './migrate.ts';
export { encodeJson, type JsonValue, PROTOCOL, type RetryPolicy } from './profile.ts';
export type { CancelOutcome, TaskInfo, TaskState } from './sql.ts';
export { EXIT_LEASE_THREAD_FAILED, EXIT_STUCK_HANDLER, type StuckHandler } from './lease-shared.ts';
export { Worker, type WorkerOptions } from './worker.ts';
