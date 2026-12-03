package org.pangrova.filesystem.api.enums;

/** ABORTED closes only the incomplete upload ID; it never asserts object absence or deletion. */
public enum ManagedMultipartDisposition { OWN_COMPLETED, EXISTING, ABORTED }
