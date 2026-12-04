package org.pangrova.indexing.config;

/**
 * Configuration for index evaluation operations.
 *
 * @param parallelism   max parallel evaluations (default 8)
 * @param evalTimeoutMs per-split evaluation timeout in ms (default 5000)
 * @param includeStale  whether to include STALE indexes in evaluation (default true)
 */
public record EvalConfig(
        int parallelism,
        long evalTimeoutMs,
        boolean includeStale
) {

    public static final EvalConfig DEFAULT = new EvalConfig(8, 5000, true);

    public EvalConfig {
        if (parallelism < 0) {
            throw new IllegalArgumentException("parallelism must be >= 0, got " + parallelism);
        }
        if (evalTimeoutMs < 1) {
            throw new IllegalArgumentException("evalTimeoutMs must be >= 1, got " + evalTimeoutMs);
        }
    }
}
