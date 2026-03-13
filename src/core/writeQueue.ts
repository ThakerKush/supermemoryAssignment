import {
    Effect,
    SynchronizedRef,
    Ref,
    Schedule,
    Fiber,
    Duration,
    Scope,
} from "effect"
import {
    type WriteOp,
    type FlushResult,
    type BatchConfig,
    type DeadLetter,
    WorkflowError,
} from "./types.js"
import { type WorkflowProviderService } from "./workflowProviders.js"

// This is what each provider gives us — their specific flush implementation
export type FlushFn = (
    userId: string,
    batch: WriteOp[]
) => Effect.Effect<FlushResult, WorkflowError>

// Factory: takes a config + a flush function, returns a full WorkflowProviderService
// Requires Scope because we start a background fiber that needs cleanup
export const makeWriteQueue = (
    config: BatchConfig,
    flushFn: FlushFn
): Effect.Effect<WorkflowProviderService, never, Scope.Scope> =>
    Effect.gen(function* () {


        // Per-user queues: each user gets their own SynchronizedRef
        // The outer Map is just a lookup table
        // The SynchronizedRef IS the per-user lock — updateEffect serializes access
        const userQueues = new Map<string, SynchronizedRef.SynchronizedRef<WriteOp[]>>()

        // Global dead letter queue for failed writes
        const deadLettersRef = yield* Ref.make<DeadLetter[]>([])


        // Get or create the per-user queue ref
        const getOrCreateUserRef = (
            userId: string
        ): Effect.Effect<SynchronizedRef.SynchronizedRef<WriteOp[]>> => {
            const existing = userQueues.get(userId)
            if (existing) return Effect.succeed(existing)

            return Effect.gen(function* () {
                const newRef = yield* SynchronizedRef.make<WriteOp[]>([])
                userQueues.set(userId, newRef)
                return newRef
            })
        }

        // Flush a batch with retry logic
        // If all retries fail, writes go to the dead letter queue
        const flushWithRetry = (
            userId: string,
            batch: WriteOp[]
        ): Effect.Effect<FlushResult> =>
            flushFn(userId, batch).pipe(
                Effect.retry(Schedule.recurs(config.maxRetries)),
                Effect.catchAll((error) =>
                    Effect.gen(function* () {
                        const entries: DeadLetter[] = batch.map((op) => ({
                            op,
                            error,
                            attempts: config.maxRetries + 1,
                            failedAt: Date.now(),
                        }))
                        yield* Ref.update(deadLettersRef, (dl) => [...dl, ...entries])
                        yield* Effect.logWarning(
                            `Dead-lettered ${batch.length} writes for ${userId}`
                        )
                        return { flushed: 0, durationMs: 0 } as FlushResult
                    })
                )
            )

        // --- Core methods ---

        const enqueue = (op: WriteOp): Effect.Effect<void, WorkflowError> =>
            Effect.gen(function* () {
                const userRef = yield* getOrCreateUserRef(op.userId)

                yield* SynchronizedRef.updateEffect(userRef, (queue) => {
                    const updated = [...queue, op]

                    // Depth-based trigger: flush immediately if threshold met
                    if (updated.length >= config.maxBatchSize) {
                        return flushWithRetry(op.userId, updated).pipe(
                            Effect.map(() => [] as WriteOp[])  // clear queue after flush
                        )
                    }

                    // Below threshold — keep accumulating, timer will pick it up
                    return Effect.succeed(updated)
                })
            })

        const queueDepth = (userId: string): Effect.Effect<number> =>
            Effect.gen(function* () {
                const userRef = userQueues.get(userId)
                if (!userRef) return 0
                const queue = yield* SynchronizedRef.get(userRef)
                return queue.length
            })

        const retry = (op: WriteOp, attempts: number): Effect.Effect<void, WorkflowError> =>
            enqueue(op)

        const getDeadLetters = (): Effect.Effect<ReadonlyArray<DeadLetter>> =>
            Ref.get(deadLettersRef)

        // --- Time-based batching ---

        // Runs on a fixed interval, flushes any user with pending writes
        const checkAllQueues: Effect.Effect<void> = Effect.gen(function* () {
            for (const [userId, userRef] of userQueues.entries()) {
                yield* SynchronizedRef.updateEffect(userRef, (queue) => {
                    if (queue.length > 0) {
                        return flushWithRetry(userId, queue).pipe(
                            Effect.map(() => [] as WriteOp[])
                        )
                    }
                    return Effect.succeed(queue)
                })
            }
        })

        // Start background flush timer
        const timerFiber = yield* checkAllQueues.pipe(
            Effect.repeat(Schedule.fixed(Duration.millis(config.batchWindowMs))),
            Effect.catchAll(() => Effect.void),
            Effect.fork
        )

        // --- Shutdown ---

        const shutdown = (): Effect.Effect<void> =>
            Effect.gen(function* () {
                yield* Fiber.interrupt(timerFiber)
                yield* checkAllQueues.pipe(Effect.catchAll(() => Effect.void))
                yield* Effect.log("WriteQueue shut down — all queues drained")
            })

        // --- Return the service ---

        return {
            enqueue,
            flush: flushFn,
            queueDepth,
            retry,
            getDeadLetters,
            shutdown,
        } satisfies WorkflowProviderService
    })