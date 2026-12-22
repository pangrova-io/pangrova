package org.pangrova.coordinator.indexing.lifecycle.gc.enums;

/** Outcome of one bounded dropped-mapping purge attempt. */
public enum PurgeState { SKIPPED, DEFERRED, PURGED, FAILED }
