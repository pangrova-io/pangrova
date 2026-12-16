package org.pangrova.connector.paimon;

/** Internally provisioned exact roles; never selected from a task request or catalog option. */
enum PaimonRetainedCompactionCohort {
    ORIGINAL,
    FIXED_MOW,
    DYNAMIC_HASH,
    LOOKUP_MOR
}
