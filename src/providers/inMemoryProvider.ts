import { Layer, Effect, Duration, Scope } from "effect"
import { WorkflowProvider } from "../core/workflowProviders.js"
import { type WriteOp, type FlushResult, WorkflowError } from "../core/types.js"
import { makeWriteQueue } from "../core/writeQueue.js"
import { readBatchConfig } from "../core/config.js"

// The InMemory flush — just logs and simulates a delay
// No durability, no external state — crash = everything gone
const inMemoryFlush = (
    userId: string,
    batch: WriteOp[]
): Effect.Effect<FlushResult, WorkflowError> =>
    Effect.gen(function* () {
        const start = Date.now()
        yield* Effect.log(`[InMemory] Flushing ${batch.length} writes for ${userId}`)

        // Simulate I/O delay
        yield* Effect.sleep(Duration.millis(50))

        for (const op of batch) {
            yield* Effect.log(`[InMemory]   → Applied write: ${JSON.stringify(op.payload)}`)
        }

        const durationMs = Date.now() - start
        yield* Effect.log(`[InMemory] Flush complete for ${userId} in ${durationMs}ms`)

        return { flushed: batch.length, durationMs }
    })

export const InMemoryLayer = Layer.scoped(
    WorkflowProvider,
    Effect.gen(function* () {
        const config = yield* readBatchConfig
        return yield* makeWriteQueue(config, inMemoryFlush)
    })
)