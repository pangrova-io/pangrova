package org.pangrova.connector.paimon.enums;

/** Physical bucket layout required by a retained primary-key scan. */
public enum PaimonMergeLayout {
    FIXED,
    DYNAMIC,
    LOOKUP
}
