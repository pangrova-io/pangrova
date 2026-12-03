package org.pangrova.common.enums;

/** Public Stage import lifecycle observation. */
public enum StageImportState {
    DISCOVERING, PREPARING, WRITING, CANCEL_REQUESTED, PUBLISHED, ABORTED, FAILED
}
