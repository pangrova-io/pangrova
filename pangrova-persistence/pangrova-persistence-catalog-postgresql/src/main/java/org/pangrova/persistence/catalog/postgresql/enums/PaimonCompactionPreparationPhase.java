package org.pangrova.persistence.catalog.postgresql.enums;

/** Durable preparation observed when recovering a Paimon compaction run. */
public enum PaimonCompactionPreparationPhase {
    SEALED, ABANDONED_START, UNTOUCHED, PENDING
}
