package org.pangrova.persistence.ai.postgresql.enums;

/** Purpose of durable Dataset admission; only metadata qualification has no data route. */
public enum TrainingReadLeasePurpose { PUBLIC, QUALIFICATION, MATERIALIZED_QUALIFICATION }
