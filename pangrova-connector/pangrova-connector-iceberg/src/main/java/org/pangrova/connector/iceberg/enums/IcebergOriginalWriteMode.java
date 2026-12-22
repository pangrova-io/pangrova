package org.pangrova.connector.iceberg.enums;

/** Requested mutation of an original Iceberg table publication. */
public enum IcebergOriginalWriteMode {
    APPEND, OVERWRITE, CDC
}
