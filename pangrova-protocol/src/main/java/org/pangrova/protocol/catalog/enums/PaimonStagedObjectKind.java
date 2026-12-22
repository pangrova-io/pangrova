package org.pangrova.protocol.catalog.enums;

/** Physical effect of a staged Paimon object. */
public enum PaimonStagedObjectKind {
    ORDINARY, MOW_DELETION_VECTOR, LOOKUP_DATA, LOOKUP_CHANGELOG, LOOKUP_DELETION_VECTOR
}
