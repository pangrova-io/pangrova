package org.pangrova.connector.paimon.enums;

/** Only metadata derived from the exact accepted append/schema/manifest subset is qualified. */
public enum PaimonSystemTableView {
    SNAPSHOTS, SCHEMAS, OPTIONS, MANIFESTS, FILES, PARTITIONS
}
