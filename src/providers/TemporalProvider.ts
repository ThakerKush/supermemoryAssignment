import { Layer, Effect, Duration, Scope } from "effect"
import { WorkflowProvider } from "../core/workflowProviders.js"
import { type WriteOp, type FlushResult, WorkflowError } from "../core/types.js"
import { makeWriteQueue } from "../core/writeQueue.js"
import { readBatchConfig } from "../core/config.js"

// --- Temporal-specific types ---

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

// --- Simulated Temporal state ---

// One workflow execution per user — mirrors Temporal's model
const workflowExecutions = new Map<string, WorkflowExecution>()

const getOrCreateExecution = (userId: string): WorkflowExecution => {
    const existing = workflowExecutions.get(userId)
    if (existing) return existing

    const execution: WorkflowExecution = {
        workflowId: `workflow-${userId}`,
        status: "awaiting-signal",
        eventHistory: [],
        signalsReceived: 0,
        activitiesCompleted: 0,
    }
    workflowExecutions.set(userId, execution)
    return execution
}

const appendEvent = (
    execution: WorkflowExecution,
    type: EventRecord["type"],
    detail: string
): void => {
    execution.eventHistory.push({
        eventId: execution.eventHistory.length + 1,
        type,
        timestamp: Date.now(),
        detail,
    })
}

// --- The Temporal-flavored flush ---

const temporalFlush = (
    userId: string,
    batch: WriteOp[]
): Effect.Effect<FlushResult, WorkflowError> =>
    Effect.gen(function* () {
        const start = Date.now()
        const execution = getOrCreateExecution(userId)

        // Record signals received
        for (const op of batch) {
            execution.signalsReceived++
            appendEvent(execution, "SignalReceived", `Signal #${execution.signalsReceived}: ${JSON.stringify(op.payload)}`)
        }
        execution.status = "running"

        // Start activity
        // In production: await temporal.activity.execute("flushBatch", { batch })
        const activityName = `flushBatch-${execution.activitiesCompleted + 1}`
        appendEvent(execution, "ActivityStarted", `Activity "${activityName}" on TaskQueue "memory-writes"`)
        yield* Effect.log(`[Temporal] Workflow ${execution.workflowId}: executing Activity "${activityName}" (${batch.length} writes)`)

        // Simulate activity execution
        yield* Effect.sleep(Duration.millis(75))

        for (const op of batch) {
            yield* Effect.log(`[Temporal]   → Applied write: ${JSON.stringify(op.payload)}`)
        }

        // Complete activity
        execution.activitiesCompleted++
        appendEvent(execution, "ActivityCompleted", `Activity "${activityName}" flushed ${batch.length} writes`)
        execution.status = "awaiting-signal"

        const durationMs = Date.now() - start
        yield* Effect.log(`[Temporal] Workflow ${execution.workflowId}: Activity complete. Event history has ${execution.eventHistory.length} entries. Awaiting next signal.`)

        return { flushed: batch.length, durationMs }
    })

export const TemporalLayer = Layer.scoped(
    WorkflowProvider,
    Effect.gen(function* () {
        const config = yield* readBatchConfig
        return yield* makeWriteQueue(config, temporalFlush)
    })
)