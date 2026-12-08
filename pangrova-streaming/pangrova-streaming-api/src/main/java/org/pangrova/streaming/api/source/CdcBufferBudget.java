package org.pangrova.streaming.api.source;

/**
 * Logical byte budgets for CDC source delivery, staging and retained commit metadata.
 * They do not represent total JVM heap (decoders, connector SDKs and provider IO
 * need additional workspace). All three buffers share the same task grant.
 */
public record CdcBufferBudget(long payloadBytes, long commitMetadataBytes) {
    private static final long MAX_COMPONENT_BYTES = 16L * 1024 * 1024;
    private static final long JVM_HEADROOM_DIVISOR = 8;

    public CdcBufferBudget {
        if (payloadBytes <= 0 || payloadBytes > MAX_COMPONENT_BYTES
                || commitMetadataBytes <= 0 || commitMetadataBytes > MAX_COMPONENT_BYTES) {
            throw new IllegalArgumentException("CDC buffer budgets must be positive and at most 16 MiB each");
        }
    }

    /** Default for source observation and standalone component ingestion. */
    public static CdcBufferBudget standard() {
        return new CdcBufferBudget(MAX_COMPONENT_BYTES, MAX_COMPONENT_BYTES);
    }

    /** Derives bounded component budgets from the positively admitted Worker-JVM grant. */
    public static CdcBufferBudget forJvmHeap(long admittedBytes) {
        long component = Math.min(MAX_COMPONENT_BYTES, admittedBytes / JVM_HEADROOM_DIVISOR);
        if (component <= 0) {
            throw new IllegalArgumentException("CDC execution requires a positive usable JVM heap grant");
        }
        return new CdcBufferBudget(component, component);
    }
}
