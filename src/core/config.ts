import { Config } from "effect";


export const AppConfig = {
    provider: Config.string("WORKFLOW_PROVIDER").pipe(Config.withDefault("memory")),
    maxBatchSize: Config.number("MAX_BATCH_SIZE").pipe(Config.withDefault(100)),
    batchWindowMs: Config.number("BATCH_WINDOW_MS").pipe(Config.withDefault(1000)),
    maxRetries: Config.number("MAX_RETRIES").pipe(Config.withDefault(3)),
}
