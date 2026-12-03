package org.pangrova.persistence.ai.postgresql.enums;

/** PostgreSQL row-lock scope for observing Dataset read leases. */
public enum TrainingReadLock { NONE, UPDATE, SHARE }
