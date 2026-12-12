package org.pangrova.protocol.catalog.enums;

/** Physical output slot of an issued Iceberg CDC write. */
public enum IcebergCdcSlotKind {
    DATA, POSITION_DELETE
}
