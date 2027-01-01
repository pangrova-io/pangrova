package org.pangrova.coordinator.file.importing.enums;

/** The authority that pins FILE permissions during a Stage store publication callback. */
public enum StageSubjectGuard {
    /** The caller's transaction already holds the subject publication lock. */
    PUBLICATION_TRANSACTION,
    /** The independent FILE authority must pin its current observation for this callback. */
    FILE_AUTHORITY
}
