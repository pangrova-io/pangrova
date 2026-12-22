package org.pangrova.protocol.catalog.enums;

/** One event kind inside one immutable Paimon SDK changelog; not an acknowledgement or mutation grant. */
public enum PaimonLookupChangeKind { INSERT, UPDATE_BEFORE, UPDATE_AFTER, DELETE }
