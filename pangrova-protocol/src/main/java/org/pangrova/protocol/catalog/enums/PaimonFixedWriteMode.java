package org.pangrova.protocol.catalog.enums;

/** Mutation supported by fixed-bucket Paimon output issuance. */
public enum PaimonFixedWriteMode {
    APPEND, PRIMARY_KEY_INSERT, PRIMARY_KEY_DELETE, PRIMARY_KEY_MERGE
}
