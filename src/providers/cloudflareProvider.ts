import { Layer, Effect, Duration, Scope } from "effect"
import { WorkflowProvider } from "../core/workflowProviders.js"
import { type WriteOp, type FlushResult, WorkflowError } from "../core/types.js"
import { makeWriteQueue } from "../core/writeQueue.js"
import { readBatchConfig } from "../core/config.js"

// --- Cloudflare-specific types ---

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

// --- Simulated Cloudflare state ---

// One durable workflow instance per user — backed by a Durable Object in production
const durableInstances = new Map<string, DurableInstance>()

const getOrCreateInstance = (userId: string): DurableInstance => {
    const existing = durableInstances.get(userId)
    if (existing) return existing

    const instance: DurableInstance = {
        instanceId: `wf-instance-${userId}`,
        currentStep: 0,
        completedSteps: [],
        state: {},
        createdAt: Date.now(),
    }
    durableInstances.set(userId, instance)
    return instance
}

// --- The Cloudflare-flavored flush ---

const cloudflareFlush = (
    userId: string,
    batch: WriteOp[]
): Effect.Effect<FlushResult, WorkflowError> =>
    Effect.gen(function* () {
        const start = Date.now()
        const instance = getOrCreateInstance(userId)

        instance.currentStep++
        const stepNumber = instance.currentStep
        const stepName = `flush-batch-${stepNumber}`

        // In production: await step.do(stepName, async () => { ... })
        yield* Effect.log(`[Cloudflare] Instance ${instance.instanceId}: executing step.do("${stepName}") — ${batch.length} writes`)

        // Simulate durable step execution
        yield* Effect.sleep(Duration.millis(60))

        for (const op of batch) {
            yield* Effect.log(`[Cloudflare]   → Applied write: ${JSON.stringify(op.payload)}`)
        }

        // Persist step result — this is what CF stores in SQLite
        // On crash, the workflow resumes from the last completed step
        const stepResult = {
            writesApplied: batch.length,
            lastPayload: batch[batch.length - 1]?.payload,
        }

        const stepRecord: StepRecord = {
            stepNumber,
            stepName,
            writesProcessed: batch.length,
            persistedState: stepResult,
            completedAt: Date.now(),
        }
        instance.completedSteps.push(stepRecord)

        // Update instance state — persisted between steps
        instance.state = {
            ...instance.state,
            totalWritesProcessed: (instance.state.totalWritesProcessed as number ?? 0) + batch.length,
            lastFlushAt: Date.now(),
        }

        const durationMs = Date.now() - start
        yield* Effect.log(`[Cloudflare] Instance ${instance.instanceId}: step "${stepName}" complete. ${instance.completedSteps.length} total steps persisted. State survives restarts.`)

        return { flushed: batch.length, durationMs }
    })

export const CloudflareLayer = Layer.scoped(
    WorkflowProvider,
    Effect.gen(function* () {
        const config = yield* readBatchConfig
        return yield* makeWriteQueue(config, cloudflareFlush)
    })
)