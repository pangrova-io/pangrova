package org.pangrova.connector.api.enums;

import java.util.Locale;
import java.util.Map;

/**
 * Canonical table-format identity for every connector admitted by the engine.
 * All format routing, admission and capability decisions must go through this enum;
 * raw string comparisons against format or connector identifiers are forbidden.
 */
public enum ConnectorFormat {
    ICEBERG("iceberg"),
    PAIMON("paimon"),
    LANCE("lance");

    private static final Map<String, ConnectorFormat> BY_FORMAT = Map.of(
            "ICEBERG", ICEBERG, "PAIMON", PAIMON, "LANCE", LANCE);
    private static final Map<String, ConnectorFormat> BY_CONNECTOR = Map.of(
            "iceberg", ICEBERG, "paimon", PAIMON, "lance", LANCE);

    private final String connectorId;

    ConnectorFormat(String connectorId) {
        this.connectorId = connectorId;
    }

    public String connectorId() {
        return connectorId;
    }

    public String formatName() {
        return name();
    }

    /**
     * Resolves the canonical format from its upper-case format name.
     *
     * @param format upper-case format name (e.g. {@code "ICEBERG"})
     * @return matching format
     * @throws IllegalArgumentException if the format is not admitted
     */
    public static ConnectorFormat fromFormatName(String format) {
        var resolved = BY_FORMAT.get(format);
        if (resolved == null) {
            throw new IllegalArgumentException("Unsupported connector format: " + format);
        }
        return resolved;
    }

    /**
     * Resolves the canonical format from its lower-case connector identifier.
     *
     * @param connectorId lower-case connector identifier (e.g. {@code "iceberg"})
     * @return matching format
     * @throws IllegalArgumentException if the connector is not admitted
     */
    public static ConnectorFormat fromConnectorId(String connectorId) {
        var resolved = BY_CONNECTOR.get(connectorId);
        if (resolved == null) {
            throw new IllegalArgumentException("Unsupported connector identifier: " + connectorId);
        }
        return resolved;
    }

    public static boolean isSupportedFormat(String format) {
        return BY_FORMAT.containsKey(format);
    }

    public static boolean isSupportedConnector(String connectorId) {
        return BY_CONNECTOR.containsKey(connectorId);
    }

    /**
     * Case-insensitive format or connector identifier resolution.
     *
     * @param value format or connector identifier in any case
     * @return matching format
     * @throws IllegalArgumentException if the value is null or not admitted
     */
    public static ConnectorFormat parseLenient(String value) {
        if (value == null) {
            throw new IllegalArgumentException("Missing connector format");
        }
        var upper = value.toUpperCase(Locale.ROOT);
        var resolved = BY_FORMAT.get(upper);
        if (resolved != null) {
            return resolved;
        }
        var lower = value.toLowerCase(Locale.ROOT);
        resolved = BY_CONNECTOR.get(lower);
        if (resolved != null) {
            return resolved;
        }
        throw new IllegalArgumentException("Unsupported connector format: " + value);
    }
}
