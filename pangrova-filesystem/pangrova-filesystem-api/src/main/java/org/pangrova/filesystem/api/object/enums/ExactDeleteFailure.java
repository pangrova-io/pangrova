package org.pangrova.filesystem.api.object.enums;

/** Failure classification belongs solely to the provider that issued the exact deletion. */
public enum ExactDeleteFailure {
    EXACT_ABSENCE, AMBIGUOUS, TERMINAL
}
