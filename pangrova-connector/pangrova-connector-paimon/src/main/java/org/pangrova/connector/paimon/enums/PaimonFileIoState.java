package org.pangrova.connector.paimon.enums;

/** Lifecycle of the shared Paimon FileIO owner. */
public enum PaimonFileIoState { OPEN, DRAINING, CLOSED, FAILED }
