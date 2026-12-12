package org.pangrova.materialization.enums;

/** Result of one bounded generation garbage-collection attempt. */
public enum GenerationGcOutcome {
    COLLECTED,
    SKIPPED,
    FAILED
}
