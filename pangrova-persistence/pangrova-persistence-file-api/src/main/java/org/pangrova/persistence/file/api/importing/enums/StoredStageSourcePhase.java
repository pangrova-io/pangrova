package org.pangrova.persistence.file.api.importing.enums;

/** Highest positively observed checkpoint, independent of cancellation and final job status. */
public enum StoredStageSourcePhase { DISCOVERY_PENDING, DISCOVERED, PREPARED, VERIFIED, JOINED, PUBLISHED }
