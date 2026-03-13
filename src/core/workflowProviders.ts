import { Context, Effect } from "effect";
import { WorkflowError, type WriteOp, type FlushResult, type DeadLetter } from "./types.js";

export interface WorkflowProviderService {
    enqueue(op: WriteOp): Effect.Effect<void, WorkflowError>,
    flush(userId: string, batch: WriteOp[]): Effect.Effect<FlushResult, WorkflowError>
    queueDepth(userId: string): Effect.Effect<number>
    retry(op: WriteOp, attempts: number): Effect.Effect<void, WorkflowError>
    getDeadLetters(): Effect.Effect<ReadonlyArray<DeadLetter>>
    shutdown(): Effect.Effect<void>
}

export class WorkflowProvider extends Context.Tag("WorkflowProvider")<WorkflowProvider, WorkflowProviderService>() { }