package org.pangrova.generation.api.enums;

/** Durable lifecycle phase of one original multipart upload journal row. */
public enum MultipartPhase {
    RESERVED, INITIATING, UPLOADING, PART_ISSUED, COMPLETING, COMPLETED, ABORTING, ABORTED
}
