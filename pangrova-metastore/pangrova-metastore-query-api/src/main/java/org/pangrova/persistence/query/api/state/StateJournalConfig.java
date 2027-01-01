package org.pangrova.persistence.query.api.state;

import org.pangrova.common.api.annotation.Experimental;

/** Bounded event admission and flush settings. The journal owner is selected at deployment. */
@Experimental
public record StateJournalConfig(long flushIntervalMs, int batchSize, int maxResidentEvents) {
    public static final StateJournalConfig DEFAULTS = new StateJournalConfig(100, 50, 50_000);

    public StateJournalConfig {
        if (flushIntervalMs <= 0) {
            throw new IllegalArgumentException("flushIntervalMs must be positive");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (maxResidentEvents <= 0) {
            throw new IllegalArgumentException("maxResidentEvents must be positive");
        }
    }
}
