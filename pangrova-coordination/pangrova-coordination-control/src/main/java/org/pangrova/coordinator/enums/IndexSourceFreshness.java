package org.pangrova.coordinator.enums;

/** Freshness of an index publication relative to its observed source. */
public enum IndexSourceFreshness {
    CURRENT_SOURCE, SOURCE_CHANGED, NO_PUBLICATION, NOT_READY, UNQUALIFIED, UNKNOWN, RESTRICTED,
    OBSERVATION_CHANGED
}
