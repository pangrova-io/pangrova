package org.pangrova.ai.control.enums;

/** Retrying a revocation of an uncertain acquisition must never become a confirmed unpin. */
public enum TrainingDatasetReleaseAction { UNPIN_CONFIRMED, REVOKE_UNCERTAIN }
