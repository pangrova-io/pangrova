package org.pangrova.streaming.api.enums;

/** The source's explicit first-position decision, never a subsequent reset of a checkpoint. */
public enum CdcInitialPositionOrigin {
    EARLIEST, LATEST, GROUP_COMMITTED
}
