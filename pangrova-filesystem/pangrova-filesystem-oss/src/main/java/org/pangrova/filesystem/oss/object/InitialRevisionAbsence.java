package org.pangrova.filesystem.oss.object;

import org.pangrova.common.enums.ExactObjectAbsenceReason;

import java.io.IOException;

/** Signals that the original OSS revision was observed absent before verification. */
final class InitialRevisionAbsence extends IOException {
    private static final long serialVersionUID = 1L;
    private final ExactObjectAbsenceReason reason;

    InitialRevisionAbsence(ExactObjectAbsenceReason reason) {
        super("Original OSS revision was absent before verification");
        this.reason = reason;
    }

    ExactObjectAbsenceReason reason() {
        return reason;
    }
}
