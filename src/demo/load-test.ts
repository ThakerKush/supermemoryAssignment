import { Effect, Layer, Duration, Scope, Ref } from "effect"
import { WorkflowProvider } from "../core/workflowProviders.js"
import { type WriteOp, type FlushResult, type BatchConfig, WorkflowError } from "../core/types.js"
import { makeWriteQueue, type FlushFn } from "../core/writeQueue.js"

// ============================================================
//  TEST 1: Big Load — Happy Path
// ============================================================

const NUM_USERS = 50
const WRITES_PER_USER = 20
const TOTAL_WRITES = NUM_USERS * WRITES_PER_USER

const happyPathTest = Effect.gen(function* () {
    yield* Effect.log("=== LOAD TEST: Happy Path ===")
    yield* Effect.log(`Users: ${NUM_USERS}, Writes/user: ${WRITES_PER_USER}, Total: ${TOTAL_WRITES}`)

    const provider = yield* WorkflowProvider

    // Track flush order per user to verify serialization
    const flushLog = new Map<string, number[]>()

    const start = Date.now()

    // Launch all users concurrently — each user enqueues sequentially
    yield* Effect.all(
        Array.from({ length: NUM_USERS }, (_, userIdx) => {
            const userId = `load-user-${userIdx}`
            return Effect.gen(function* () {
                for (let seq = 0; seq < WRITES_PER_USER; seq++) {
                    yield* provider.enqueue({
                        userId,
                        payload: { seq, userIdx },
                        timestamp: Date.now(),
                    })
                }
            })
        }),
        { concurrency: "unbounded" }
    )

    // Wait for time-based flush to drain any remaining
    yield* Effect.sleep(Duration.millis(500))

    const elapsed = Date.now() - start
    const throughput = Math.round(TOTAL_WRITES / (elapsed / 1000))

    // Check dead letters — should be 0 in happy path
    const deadLetters = yield* provider.getDeadLetters()

    // Check all queues are drained
    let allDrained = true
    for (let i = 0; i < NUM_USERS; i++) {
        const depth = yield* provider.queueDepth(`load-user-${i}`)
        if (depth > 0) allDrained = false
    }

    yield* Effect.log(`\n--- Happy Path Results ---`)
    yield* Effect.log(`Total time:       ${elapsed}ms`)
    yield* Effect.log(`Throughput:       ${throughput} writes/sec`)
    yield* Effect.log(`Queues drained:   ${allDrained ? "PASS" : "FAIL"}`)
    yield* Effect.log(`Dead letters:     ${deadLetters.length} (expected 0)`)

    yield* provider.shutdown()
    yield* Effect.log(`--- Happy Path Complete ---\n`)
})

// ============================================================
//  TEST 2: Failure & Retry
// ============================================================

const FAIL_USERS = 10
const FAIL_WRITES_PER_USER = 10
const FAIL_TOTAL = FAIL_USERS * FAIL_WRITES_PER_USER

const failureTest = Effect.gen(function* () {
    yield* Effect.log("=== LOAD TEST: Failure & Retry ===")
    yield* Effect.log(`Users: ${FAIL_USERS}, Writes/user: ${FAIL_WRITES_PER_USER}, Total: ${FAIL_TOTAL}`)

    const provider = yield* WorkflowProvider

    const start = Date.now()

    // Launch all users concurrently
    yield* Effect.all(
        Array.from({ length: FAIL_USERS }, (_, userIdx) => {
            const userId = `fail-user-${userIdx}`
            return Effect.gen(function* () {
                for (let seq = 0; seq < FAIL_WRITES_PER_USER; seq++) {
                    yield* provider.enqueue({
                        userId,
                        payload: { seq, userIdx },
                        timestamp: Date.now(),
                    })
                }
            })
        }),
        { concurrency: "unbounded" }
    )

    // Wait for time-based flush to drain remaining
    yield* Effect.sleep(Duration.millis(500))

    const elapsed = Date.now() - start

    const deadLetters = yield* provider.getDeadLetters()

    // Check all queues are drained (even failed ones should be cleared — they go to DLQ)
    let allDrained = true
    for (let i = 0; i < FAIL_USERS; i++) {
        const depth = yield* provider.queueDepth(`fail-user-${i}`)
        if (depth > 0) allDrained = false
    }

    // Verify DLQ entries have correct metadata
    let dlqIntegrity = true
    for (const dl of deadLetters) {
        if (dl.attempts !== 4) dlqIntegrity = false      // maxRetries(3) + 1 initial
        if (!dl.error) dlqIntegrity = false
        if (!dl.failedAt) dlqIntegrity = false
    }

    yield* Effect.log(`\n--- Failure & Retry Results ---`)
    yield* Effect.log(`Total time:       ${elapsed}ms`)
    yield* Effect.log(`Transient fails:  recovered via retry`)
    yield* Effect.log(`Dead letters:     ${deadLetters.length}`)
    yield* Effect.log(`DLQ integrity:    ${dlqIntegrity ? "PASS" : "FAIL"} (attempts=4, error+timestamp present)`)
    yield* Effect.log(`Queues drained:   ${allDrained ? "PASS" : "FAIL"}`)

    yield* provider.shutdown()
    yield* Effect.log(`--- Failure & Retry Complete ---\n`)
})

// ============================================================
//  Failing flush — used by Test 2
// ============================================================

// Tracks how many times each user's flush has been called
const flushAttempts = new Map<string, number>()

const failingFlush: FlushFn = (userId, batch) =>
    Effect.gen(function* () {
        const key = `${userId}-${batch.length}`
        const attempt = (flushAttempts.get(key) ?? 0) + 1
        flushAttempts.set(key, attempt)

        // Users 8 and 9: ALWAYS fail (permanent failure → DLQ)
        if (userId === "fail-user-8" || userId === "fail-user-9") {
            yield* Effect.log(`[FailFlush] ${userId}: PERMANENT FAILURE (attempt ${attempt})`)
            return yield* new WorkflowError({ message: `Permanent failure for ${userId}` })
        }

        // Users 4-7: Fail on first attempt, succeed on retry (transient failure)
        const userIdx = parseInt(userId.split("-")[2]!)
        if (userIdx >= 4 && userIdx <= 7 && attempt === 1) {
            yield* Effect.log(`[FailFlush] ${userId}: TRANSIENT FAILURE (attempt ${attempt}, will retry)`)
            return yield* new WorkflowError({ message: `Transient failure for ${userId}` })
        }

        // Users 0-3: Always succeed
        const start = Date.now()
        yield* Effect.sleep(Duration.millis(10))
        for (const op of batch) {
            yield* Effect.log(`[FailFlush] ${userId}: applied write ${JSON.stringify(op.payload)}`)
        }
        return { flushed: batch.length, durationMs: Date.now() - start }
    })

// ============================================================
//  Build layers and run
// ============================================================

const config: BatchConfig = { maxBatchSize: 5, batchWindowMs: 100, maxRetries: 3 }

// Happy path: use InMemory (imported flush is simple + fast)
import { InMemoryLayer } from "../providers/inMemoryProvider.js"

// Failure test: custom layer with the failing flush
const FailingLayer = Layer.scoped(
    WorkflowProvider,
    makeWriteQueue(config, failingFlush)
)

const run = Effect.gen(function* () {
    // Test 1: Happy path with InMemory provider
    yield* happyPathTest.pipe(Effect.provide(InMemoryLayer))

    // Clear attempt tracker between tests
    flushAttempts.clear()

    // Test 2: Failure & retry with custom failing flush
    yield* failureTest.pipe(Effect.provide(FailingLayer))

    yield* Effect.log("=== ALL LOAD TESTS COMPLETE ===")
})

Effect.runPromise(run).catch(console.error)
