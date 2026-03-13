# Take home assignment submission


## how to run

```bash
pnpm install

# run demo with different providers
pnpm demo:memory
pnpm demo:temporal
pnpm demo:cloudflare

# run all three back to back
pnpm demo:all

# load test (1000 writes + failure/retry/DLQ test)
pnpm load-test
```

Swapping the `WORKFLOW_PROVIDER` env var changes the stubs that we use for workflows, the stubs I have implemented are 

1. InMemory -  `src/providers/inMemoryProvider.ts`
2. Cloudflare - `src/providers/cloudflareProviders.ts`
3. Temporal - `src/providers/TemporalProvider.ts`

batch size, flush window, and retries are also configurable via env:

```bash
MAX_BATCH_SIZE=10 BATCH_WINDOW_MS=200 MAX_RETRIES=5 WORKFLOW_PROVIDER=temporal pnpm demo
```

### run with each provider

**InMemory** (default):
```bash
WORKFLOW_PROVIDER=memory pnpm demo
```

**Temporal**:
```bash
WORKFLOW_PROVIDER=temporal pnpm demo
```

**Cloudflare**:
```bash
WORKFLOW_PROVIDER=cloudflare pnpm demo
```

## whats in here

```
src/
├── core/
│   ├── types.ts              # WriteOp, FlushResult, BatchConfig, DeadLetter, WorkflowError
│   ├── config.ts             # Effect Config — reads env vars
│   ├── workflowProviders.ts  # the service interface (Context.Tag)
│   └── writeQueue.ts         # per-user queue + batching logic
├── providers/
│   ├── inMemoryProvider.ts   # just logs + simulates delay
│   ├── TemporalProvider.ts   # simulates temporal signals + activities + event history
│   └── cloudflareProvider.ts # simulates CF durable instances + steps + persisted state
└── index.ts                  # entry point — picks provider from env, runs demo
```

## how it works

the core idea: providers only define HOW writes get flushed. everything else (queuing, batching, serialization, retries) is shared.

- `writeQueue.ts` is the brain. it takes a config + a flush function and gives you the full service
- each provider just supplies their flush function and wraps it in `Layer.scoped`
- `index.ts` reads `WORKFLOW_PROVIDER` from env, picks the right layer, provides it to the program

## provider stubs

all three are simulations obviously. no real temporal cluster or cloudflare workers running.

- **InMemory**: logs + 50ms simulated delay. no durability. crash = gone.
- **Temporal**: models workflow executions, signals, activities, and event history. each user is a workflow that receives writes as signals and processes them as activities. 75ms simulated activity execution delay.
- **Cloudflare**: models durable instances, numbered steps, and persisted state. each user is a durable object with step-based checkpointing. 60ms simulated step execution delay.

the stubs are thin on purpose — the flush function is the only thing that differs per provider. thats the whole point of the abstraction.

### temporal stub

models temporal's core concepts: workflows, signals, activities, and event history.

```ts
interface EventRecord {
    eventId: number
    type: "SignalReceived" | "ActivityStarted" | "ActivityCompleted" | "ActivityFailed"
    timestamp: number
    detail: string
}

interface WorkflowExecution {
    workflowId: string
    status: "running" | "awaiting-signal"
    eventHistory: EventRecord[]
    signalsReceived: number
    activitiesCompleted: number
}

// one workflow execution per user
const workflowExecutions = new Map<string, WorkflowExecution>()
```

each user gets a `WorkflowExecution` — a long-running process that sits idle waiting for signals. when writes come in, they're recorded as `SignalReceived` events in the event history. the flush runs as an `Activity` — signals get batched, activity starts, writes get applied, activity completes. all of this is tracked in an `eventHistory` array that mirrors what temporal actually stores. in real temporal, if the worker crashes mid-activity, temporal replays the event history to figure out where it left off and retries the activity automatically.

### cloudflare stub

models cloudflare's core concepts: durable instances, numbered steps, and persisted state.

```ts
interface StepRecord {
    stepNumber: number
    stepName: string
    writesProcessed: number
    persistedState: unknown
    completedAt: number
}

interface DurableInstance {
    instanceId: string
    currentStep: number
    completedSteps: StepRecord[]
    state: Record<string, unknown>
    createdAt: number
}

// one durable instance per user — backed by a Durable Object in production
const durableInstances = new Map<string, DurableInstance>()
```

each user gets a `DurableInstance` — think of it as a durable object that lives at the edge. each flush is a numbered `step` (like cloudflare's `step.do()`). after each step completes, the result gets persisted in a `completedSteps` array and the instance state gets updated. in real cloudflare, if the instance crashes, it restarts from the last completed step — any step that finished is never re-executed. the state between steps survives restarts because its backed by SQLite under the hood.

## effect-ts primitives used

| what | where | why |
|------|-------|-----|
| `Context.Tag` | WorkflowProvider | Dependency Injection program doesnt know which provider |
| `Layer.scoped` | each provider | managed lifecycle with cleanup |
| `SynchronizedRef` | writeQueue (per user) | queue state + serialization in one primitive |
| `Ref` | writeQueue (dead letters) | simple atomic mutable cell |
| `Schedule.fixed` | writeQueue timer | repeating time-based flush |
| `Effect.fork` | background flush fiber | non-blocking background work |
| `Scope` | provider lifecycle | cleanup fibers on shutdown |
| `Effect.gen` | everywhere | async/await style effect code |
| `Config` | config.ts | type-safe env var reading with defaults |

## known limitations

- retry is batch-level, not per-write. if a flush partially applies some writes and then crashes, retrying the whole batch could create duplicates. production would need idempotency keys on each write.


## bonus question — mid-batch crash recovery

> A provider crashes mid-batch. Some writes have been applied; others have not. The user sends a new write 200ms later.

### (1) what state is the system in?

partial failure. some writes from the batch hit the store, some didnt, and we dont know which. in our code, `flushWithRetry` catches the crash and retries the entire batch. if all retries fail, the whole batch goes to the DLQ. but the writes that already applied before the crash are still in the store, so retrying creates duplicates, and giving up means the un-applied writes are lost.

the new write at +200ms is fine though. `SynchronizedRef.updateEffect` releases the lock once the flush effect completes (even on failure), so the new write gets enqueued and processed normally. its not blocked. but it might depend on data from the crashed batch that never made it.

### (2) what would the interface need to express to recover safely?

two things:

**idempotency keys.** each `WriteOp` needs a unique `writeId`. This way we can track writes, and avoid duplicates.

**partial batch reporting.** `FlushResult` should return which specific writes succeeded vs failed:
```ts
type FlushResult = {
  succeeded: WriteOp[]
  failed: { op: WriteOp; error: WorkflowError }[]
  durationMs: number
}
```
then retry logic only retries the failed subset, not the whole batch.

### (3) does our implementation handle this?

no. three gaps:

1. **no idempotency** — `WriteOp` has no unique ID, so retrying a partial batch creates duplicates.
2. **all-or-nothing retry** — we retry the entire batch. if 4 of 5 writes succeeded, we retry all 5.
3. **no write-ahead log** — we have no record of what was in-flight when the crash happened. the queue is in memory.

for a production fix: add `writeId` to `WriteOp`, make flushes idempotent, and add partial batch result reporting. the retry logic in `writeQueue.ts` would then only retry the failed writes from each batch.
