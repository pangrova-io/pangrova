package org.pangrova.protocol.catalog.enums;

/** Bounded Paimon stage exchange operation. */
public enum PaimonStageOperation {
    OPEN, ACTIVE, MEMBERS, BEGIN, RESERVE, START, ACKNOWLEDGE, OBSERVED, CONFIRM, SEAL, RESERVE_MOW_INDEX, MEMBER,
    RESERVE_LOOKUP_OUTPUT
}
