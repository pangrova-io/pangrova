package org.pangrova.common.client.query;

import org.pangrova.common.api.annotation.Experimental;

import java.time.ZoneId;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** The qualified durable SQL session defaults; arbitrary query or internal authority flags are not persisted. */
@Experimental
public final class SqlSessionProperties {
    private static final int MAX_VALUE_CHARS = 256;

    private SqlSessionProperties() {}

    /** Recognizes the exact canonical durable property keys. */
    public static boolean isDurable(String key) {
        return switch (key) {
            case "catalog", "schema", "timezone", "locale" -> true;
            default -> false;
        };
    }

    public static String canonicalName(String name) {
        String canonical = Objects.requireNonNull(name, "property name").toLowerCase(Locale.ROOT);
        if (!isDurable(canonical)) throw new IllegalArgumentException("Unsupported durable SQL session property");
        return canonical;
    }

    /** Validates an assignment value against its supported durable property. */
    public static String requireValue(String canonicalName, String value) {
        Objects.requireNonNull(value, "property value");
        if (value.isBlank() || value.length() > MAX_VALUE_CHARS
                || value.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid durable SQL session property value");
        }
        switch (canonicalName(canonicalName)) {
            case "timezone" -> ZoneId.of(value);
            case "locale" -> new Locale.Builder().setLanguageTag(value).build();
            default -> { }
        }
        return value;
    }

    /** Map keys must already be canonical. Do not silently merge case aliases. */
    public static Map<String, String> copy(Map<String, String> properties) {
        Objects.requireNonNull(properties, "properties");
        Map<String, String> result = new TreeMap<>();
        properties.forEach((key, value) -> {
            if (!key.equals(canonicalName(key))) {
                throw new IllegalArgumentException("Durable SQL session properties require canonical keys");
            }
            result.put(key, requireValue(key, value));
        });
        return Map.copyOf(result);
    }
}
