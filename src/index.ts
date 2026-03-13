import { Effect } from "effect"
import { WorkflowProvider } from "./core/workflowProviders.js"
import { InMemoryLayer } from "./providers/inMemoryProvider.js"
import { TemporalLayer } from "./providers/TemporalProvider.js"
import { CloudflareLayer } from "./providers/cloudflareProvider.js"

// --- Pick provider from env ---

const getProviderLayer = () => {
    const provider = process.env.WORKFLOW_PROVIDER ?? "memory"

    switch (provider) {
        case "temporal":
            return TemporalLayer
        case "cloudflare":
            return CloudflareLayer
        case "memory":
        default:
            return InMemoryLayer
    }
}

// --- Main program — same regardless of provider ---

const mainProgram = Effect.gen(function* () {
    const provider = yield* WorkflowProvider

    yield* Effect.log(`=== Starting workflow demo ===`)

    // Test 1: Per-user serialization
    // Fire 5 writes for same user — must process one batch at a time
    yield* Effect.log(`\n--- Test 1: Per-user serialization (user-A) ---`)
    const userAWrites = Array.from({ length: 5 }, (_, i) => ({
        userId: "user-A",
        payload: { action: "update", value: i + 1 },
        timestamp: Date.now(),
    }))

    // Enqueue all concurrently — they should still be serialized
    yield* Effect.all(
        userAWrites.map((op) => provider.enqueue(op)),
        { concurrency: "unbounded" }
    )
    yield* Effect.log(`user-A: all 5 writes enqueued`)

    // Test 2: Cross-user parallelism
    // Fire 5 writes each for user-B and user-C simultaneously — must not block each other
    yield* Effect.log(`\n--- Test 2: Cross-user parallelism (user-B & user-C, 5 writes each) ---`)
    const userBWrites = Array.from({ length: 5 }, (_, i) =>
        provider.enqueue({ userId: "user-B", payload: { msg: `B-write-${i + 1}` }, timestamp: Date.now() })
    )
    const userCWrites = Array.from({ length: 5 }, (_, i) =>
        provider.enqueue({ userId: "user-C", payload: { msg: `C-write-${i + 1}` }, timestamp: Date.now() })
    )
    yield* Effect.all([...userBWrites, ...userCWrites], { concurrency: "unbounded" })
    yield* Effect.log(`user-B and user-C: 5 writes each enqueued concurrently`)

    // Test 3: Depth-based batching
    // Fire 10 writes for user-D with batchSize=5 — should see 2 flushes
    yield* Effect.log(`\n--- Test 3: Depth-based batching (user-D, 10 writes) ---`)
    const userDWrites = Array.from({ length: 10 }, (_, i) => ({
        userId: "user-D",
        payload: { item: i + 1 },
        timestamp: Date.now(),
    }))

    for (const op of userDWrites) {
        yield* provider.enqueue(op)
    }
    yield* Effect.log(`user-D: 10 writes enqueued, expect 2 batch flushes of 5`)

    // Test 4: Time-based batching
    // Fire 2 writes (below threshold), wait for timer to flush
    yield* Effect.log(`\n--- Test 4: Time-based batching (user-E, 2 writes, wait for timer) ---`)
    yield* provider.enqueue({ userId: "user-E", payload: { data: "first" }, timestamp: Date.now() })
    yield* provider.enqueue({ userId: "user-E", payload: { data: "second" }, timestamp: Date.now() })

    const depth = yield* provider.queueDepth("user-E")
    yield* Effect.log(`user-E: queue depth is ${depth}, waiting for time-based flush...`)

    // Wait for the batch window timer to fire
    yield* Effect.sleep("300 millis")

    const depthAfter = yield* provider.queueDepth("user-E")
    yield* Effect.log(`user-E: queue depth after wait is ${depthAfter} (should be 0)`)

    // Test 5: Check dead letters
    yield* Effect.log(`\n--- Test 5: Dead letter queue ---`)
    const deadLetters = yield* provider.getDeadLetters()
    yield* Effect.log(`Dead letters: ${deadLetters.length} entries`)

    // Shutdown
    yield* Effect.log(`\n--- Shutting down ---`)
    yield* provider.shutdown()
    yield* Effect.log(`=== Demo complete ===`)
})

// --- Run ---

const layer = getProviderLayer()

Effect.runPromise(
    mainProgram.pipe(Effect.provide(layer))
).catch(console.error)