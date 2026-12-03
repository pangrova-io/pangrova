package org.pangrova.connector.api.enums;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;

/** Canonical scalar text is deliberately not executable SQL. */
public enum AffectedKeyScalarType {
    BOOLEAN, INTEGER, LONG, STRING, DATE;

    /** Checks that this typed value has its canonical scalar representation. */
    public void requireCanonical(String text) {
        if (text == null) return;
        try {
            String canonical = switch (this) {
                case BOOLEAN -> {
                    if (!text.equals("true") && !text.equals("false")) {
                        throw new IllegalArgumentException("Invalid boolean key");
                    }
                    yield text;
                }
                case INTEGER -> Integer.toString(Integer.parseInt(text));
                case LONG -> Long.toString(Long.parseLong(text));
                case STRING -> {
                    if (!StandardCharsets.UTF_8.newEncoder().canEncode(text) || text.indexOf(0) >= 0) {
                        throw new IllegalArgumentException("Invalid UTF-8 scalar key");
                    }
                    yield text;
                }
                case DATE -> LocalDate.parse(text).toString();
            };
            if (!canonical.equals(text)) throw new IllegalArgumentException("Non-canonical key value");
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("Invalid canonical affected-key scalar", invalid);
        }
    }
}
