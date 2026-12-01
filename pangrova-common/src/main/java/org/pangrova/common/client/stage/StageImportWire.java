package org.pangrova.common.client.stage;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/** Shared local Stage request/receipt shape validation; the server remains the authority. */
final class StageImportWire {
    private static final int MAX_TEXT_BYTES = 4096;

    private StageImportWire() {}

    static boolean boundedText(String value) {
        return value != null && !value.isBlank() && value.length() <= MAX_TEXT_BYTES
                && value.getBytes(StandardCharsets.UTF_8).length <= MAX_TEXT_BYTES
                && value.codePoints().noneMatch(Character::isISOControl);
    }

    static Map<String, Object> object(Object value) {
        if (!(value instanceof Map<?, ?> fields)) throw invalid();
        var result = new HashMap<String, Object>();
        fields.forEach((key, field) -> result.put(text(key), field));
        return result;
    }

    static UUID uuid(Object value) {
        String text = text(value);
        UUID id = UUID.fromString(text);
        if (!id.toString().equals(text)) throw invalid();
        return id;
    }

    static String text(Object value) {
        if (!(value instanceof String text)) throw invalid();
        return text;
    }

    static String optionalText(Object value) {
        return value == null ? null : text(value);
    }

    static int exactInt(Object value) {
        long integer = exactLong(value);
        if (integer < Integer.MIN_VALUE || integer > Integer.MAX_VALUE) throw invalid();
        return (int) integer;
    }

    static long exactLong(Object value) {
        if (value instanceof Integer integer) return integer.longValue();
        if (value instanceof Long integer) return integer;
        throw invalid();
    }

    static Long optionalLong(Object value) {
        return value == null ? null : exactLong(value);
    }

    static Integer optionalInt(Object value) {
        return value == null ? null : exactInt(value);
    }

    static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid Stage import receipt");
    }
}
