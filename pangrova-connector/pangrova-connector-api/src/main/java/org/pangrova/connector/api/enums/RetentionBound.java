package org.pangrova.connector.api.enums;

/** Semantic bounds independent of a particular connector or SDK. */
public enum RetentionBound {
    MINIMUM_RETAIN_COUNT,
    MAXIMUM_EXPIRATION_CUTOFF;

    /** Tests whether the requested argument respects the coordinator's policy limit. */
    public boolean permits(long requested, long limit) {
        return switch (this) {
            case MINIMUM_RETAIN_COUNT -> requested >= limit && requested <= Integer.MAX_VALUE;
            case MAXIMUM_EXPIRATION_CUTOFF -> requested <= limit;
        };
    }
}
