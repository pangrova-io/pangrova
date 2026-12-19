package org.pangrova.indexing.config;

/**
 * Configuration for index evaluation operations.
 *
 * @param parallelism   max parallel evaluations (default 8)
 * @param evalTimeoutMs per-call asynchronous L1 evaluation deadline in ms (default 5000)
 */
public record EvalConfig(
        int parallelism,
        long evalTimeoutMs
) {

    public static final EvalConfig DEFAULT = new EvalConfig(8, 5000);

    public EvalConfig {
        if (parallelism < 0) {
            throw new IllegalArgumentException("parallelism must be >= 0, got " + parallelism);
        }
        if (evalTimeoutMs < 1) {
            throw new IllegalArgumentException("evalTimeoutMs must be >= 1, got " + evalTimeoutMs);
        }
    }
}
