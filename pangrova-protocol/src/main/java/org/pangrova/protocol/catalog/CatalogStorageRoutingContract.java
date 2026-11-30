package org.pangrova.protocol.catalog;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** The routing part of a native storage deployment is immutable, not a secret-resolution result. */
public final class CatalogStorageRoutingContract {
    private static final int MAX_ROUTE_LENGTH = 8192;
    private static final String PREFIX = "native.storage.s3.";
    private static final List<String> ROUTING = List.of("endpoint", "region", "path-style-access", "tls-enabled");
    private static final Set<String> NATIVE = Set.of("lance", "paimon");

    private CatalogStorageRoutingContract() {}

    /** Before secret resolution: do not bind a mutable secret reference as a storage route. */
    public static void validateRaw(String provider, Map<String, String> raw) {
        if (!NATIVE.contains(provider) && !"iceberg".equals(provider)) {
            return;
        }
        String warehouse = raw.getOrDefault("warehouse", "");
        boolean s3 = warehouse.startsWith("s3://");
        if (NATIVE.contains(provider) || s3 || raw.keySet().stream().anyMatch(key -> key.startsWith(PREFIX))) {
            requireLiteral(warehouse, "warehouse");
        }
        if (s3) {
            requireS3Routing(raw);
        }
    }

    /** Preserve legacy local Iceberg secret templates, but never allow resolution to create a hidden S3 route. */
    public static void validateResolved(String provider, Map<String, String> raw, Map<String, String> resolved) {
        validateRaw(provider, raw);
        if (!NATIVE.contains(provider) && !"iceberg".equals(provider)) {
            return;
        }
        if (resolved.getOrDefault("warehouse", "").startsWith("s3://")) {
            if (!resolved.get("warehouse").equals(raw.get("warehouse"))) {
                throw new IllegalArgumentException("S3 warehouse must be an explicit immutable catalog route");
            }
            requireS3Routing(raw);
            for (String property : ROUTING) {
                if (!raw.get(PREFIX + property).equals(resolved.get(PREFIX + property))) {
                    throw new IllegalArgumentException("S3 routing must match the immutable descriptor");
                }
            }
        }
    }

    /** Common literal validation used by catalog creation, Worker admission and Training Dataset. */
    public static void requireS3Routing(Map<String, String> properties) {
        for (String setting : ROUTING) {
            requireLiteral(properties.get(PREFIX + setting), PREFIX + setting);
        }
        var endpoint = URI.create(properties.get(PREFIX + "endpoint"));
        String tls = properties.get(PREFIX + "tls-enabled");
        String pathStyle = properties.get(PREFIX + "path-style-access");
        if (!Set.of("true", "false").contains(tls) || !Set.of("true", "false").contains(pathStyle)
                || !("true".equals(tls) ? "https" : "http").equals(endpoint.getScheme())
                || endpoint.getHost() == null || endpoint.getUserInfo() != null
                || endpoint.getQuery() != null || endpoint.getFragment() != null
                || (endpoint.getPath() != null && !Set.of("", "/").contains(endpoint.getPath()))) {
            throw new IllegalArgumentException("Invalid immutable native S3 routing");
        }
    }

    private static void requireLiteral(String value, String name) {
        if (value == null || value.isBlank() || value.contains("${") || value.length() > MAX_ROUTE_LENGTH) {
            throw new IllegalArgumentException("Storage routing setting must be an immutable literal: " + name);
        }
    }
}
