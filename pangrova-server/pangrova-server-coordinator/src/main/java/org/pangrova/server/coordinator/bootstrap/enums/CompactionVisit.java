package org.pangrova.server.coordinator.bootstrap.enums;

/** Format-owned terminal decision for one claimed compaction owner. */
public enum CompactionVisit { OTHER, RETIRED, RETRY, COLLECT_DRAINS, DEFERRED }
