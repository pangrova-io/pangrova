package org.pangrova.connector.api.enums;

import java.util.UUID;

/** Typed canonical literal in a partition maintenance predicate. */
public enum PartitionLiteralKind { NULL, STRING, BOOLEAN, INTEGER, DECIMAL, DATE, UUID, TIMESTAMP }
