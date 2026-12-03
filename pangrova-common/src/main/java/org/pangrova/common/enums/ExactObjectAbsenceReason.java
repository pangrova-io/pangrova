package org.pangrova.common.enums;

import java.util.Optional;

/** Only an explicit provider error from an exact-version GET supplies an absence reason. */
public enum ExactObjectAbsenceReason {
    NO_SUCH_VERSION,
    NO_SUCH_KEY;

    public static Optional<ExactObjectAbsenceReason> fromProviderCode(String code) {
        if ("NoSuchVersion".equals(code)) return Optional.of(NO_SUCH_VERSION);
        if ("NoSuchKey".equals(code)) return Optional.of(NO_SUCH_KEY);
        return Optional.empty();
    }
}
