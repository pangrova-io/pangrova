package org.pangrova.connector.paimon.enums;

/** Internally provisioned exact roles; never selected from a task request or catalog option. */
public enum PaimonRetainedCompactionCohort {
    ORIGINAL,
    FIXED_MOW,
    DYNAMIC_HASH,
    LOOKUP_MOR
}
