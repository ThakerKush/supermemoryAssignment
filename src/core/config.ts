import { Config, Effect } from "effect";


export const AppConfig = {
    provider: Config.string("WORKFLOW_PROVIDER").pipe(Config.withDefault("memory")),
    maxBatchSize: Config.number("MAX_BATCH_SIZE").pipe(Config.withDefault(5)),
    batchWindowMs: Config.number("BATCH_WINDOW_MS").pipe(Config.withDefault(100)),
    maxRetries: Config.number("MAX_RETRIES").pipe(Config.withDefault(3)),
}

export const readBatchConfig = Effect.gen(function* () {
    const maxBatchSize = yield* AppConfig.maxBatchSize
    const batchWindowMs = yield* AppConfig.batchWindowMs
    const maxRetries = yield* AppConfig.maxRetries
    return { maxBatchSize, batchWindowMs, maxRetries }
})
