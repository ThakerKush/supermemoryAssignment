import { Data } from "effect";

// A single write operation for a user
export interface WriteOp {
    readonly userId: string;
    readonly payload: unknown;
    readonly timestamp: number;
}

// What flush returns after processing a batch
export interface FlushResult {
    readonly flushed: number;
    readonly durationMs: number;
}

// config for batching
export interface BatchConfig {
    readonly maxBatchSize: number;
    readonly batchWindowMs: number;
    readonly maxRetries: number;
}

export interface DeadLetter {
    readonly op: WriteOp,
    readonly error: WorkflowError,
    readonly attempts: number,
    readonly failedAt: number
}

export class WorkflowError extends Data.TaggedError("WorkflowError")<{
    readonly message: string;
    readonly cause?: unknown;
}> { }

