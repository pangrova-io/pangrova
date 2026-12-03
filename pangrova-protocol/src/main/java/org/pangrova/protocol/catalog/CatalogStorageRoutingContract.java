package org.pangrova.protocol.catalog;

import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.v2.OssExecutionSettings;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** The routing part of a native storage deployment is immutable, not a secret-resolution result. */
public final class CatalogStorageRoutingContract {
    private static final int MAX_ROUTE_LENGTH = 8192;
    private static final String S3_PREFIX = "native.storage.s3.";
    private static final String OSS_PREFIX = "native.storage.oss.";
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
        boolean oss = warehouse.startsWith("oss://");
        if (NATIVE.contains(provider) || s3 || oss || hasSettings(raw, S3_PREFIX) || hasSettings(raw, OSS_PREFIX)) {
            requireLiteral(warehouse, "warehouse");
        }
        if (s3) {
            requireS3Routing(raw);
        } else if (oss) {
            requireOssRouting(raw);
        } else if (hasSettings(raw, OSS_PREFIX)) {
            throw new IllegalArgumentException("OSS routing requires an explicit oss:// warehouse");
        }
    }

    /** Preserve legacy local Iceberg secret templates, but never allow resolution to create a hidden S3 route. */
    public static void validateResolved(String provider, Map<String, String> raw, Map<String, String> resolved) {
        validateRaw(provider, raw);
        if (!NATIVE.contains(provider) && !"iceberg".equals(provider)) {
            return;
        }
        String warehouse = resolved.getOrDefault("warehouse", "");
        String rawWarehouse = raw.getOrDefault("warehouse", "");
        if (rawWarehouse.startsWith("s3://") || warehouse.startsWith("s3://")) {
            requireResolvedRoute(raw, resolved, S3_PREFIX, "S3");
        } else if (rawWarehouse.startsWith("oss://") || warehouse.startsWith("oss://")) {
            requireResolvedRoute(raw, resolved, OSS_PREFIX, "OSS");
        }
    }

    private static void requireResolvedRoute(Map<String, String> raw, Map<String, String> resolved,
            String prefix, String provider) {
        if (!java.util.Objects.equals(resolved.get("warehouse"), raw.get("warehouse"))) {
            throw new IllegalArgumentException(provider + " warehouse must be an explicit immutable catalog route");
        }
        if (S3_PREFIX.equals(prefix)) {
            requireS3Routing(raw);
            rejectSettings(resolved, OSS_PREFIX, "S3");
            if (resolved.containsKey(S3_PREFIX + StorageAddressingMode.OPTION)) {
                throw new IllegalArgumentException("Native S3 addressing must match the immutable descriptor");
            }
        } else {
            requireOssRouting(raw);
            rejectSettings(resolved, S3_PREFIX, "OSS");
            String mode = OSS_PREFIX + StorageAddressingMode.OPTION;
            if (!java.util.Objects.equals(raw.get(mode), resolved.get(mode))) {
                throw new IllegalArgumentException("OSS addressing must match the immutable descriptor");
            }
        }
        for (String property : ROUTING) {
            if (!raw.get(prefix + property).equals(resolved.get(prefix + property))) {
                throw new IllegalArgumentException(provider + " routing must match the immutable descriptor");
            }
        }
    }

    /** Common literal validation used by catalog creation, Worker admission and Training Dataset. */
    public static void requireS3Routing(Map<String, String> properties) {
        rejectSettings(properties, OSS_PREFIX, "S3");
        requireRouting(properties, S3_PREFIX, "S3");
        if (properties.containsKey(S3_PREFIX + StorageAddressingMode.OPTION)) {
            throw new IllegalArgumentException("Native S3 uses its existing explicit path-style flag");
        }
    }

    /** OSS is a distinct provider, not an alias for an S3 endpoint or credential namespace. */
    public static void requireOssRouting(Map<String, String> properties) {
        rejectSettings(properties, S3_PREFIX, "OSS");
        requireRouting(properties, OSS_PREFIX, "OSS");
        ossAddressing(properties);
    }

    /** Validate the immutable raw addressing mode without resolving a credential. */
    public static StorageAddressingMode ossAddressing(Map<String, String> properties) {
        String explicit = properties.get(OSS_PREFIX + StorageAddressingMode.OPTION);
        if (explicit != null) requireLiteral(explicit, OSS_PREFIX + StorageAddressingMode.OPTION);
        String path = properties.get(OSS_PREFIX + "path-style-access");
        if (!"true".equals(path) && !"false".equals(path)) {
            throw new IllegalArgumentException("OSS requires its explicit path-style flag");
        }
        var mode = StorageAddressingMode.resolve(StorageType.OSS, Boolean.parseBoolean(path), explicit);
        if (mode == StorageAddressingMode.CNAME) {
            String endpoint = properties.get(OSS_PREFIX + "endpoint");
            requireLiteral(endpoint, OSS_PREFIX + "endpoint");
            if (!"true".equals(properties.get(OSS_PREFIX + "tls-enabled"))) {
                throw new IllegalArgumentException("OSS CNAME requires TLS");
            }
            mode.requireOrigin(URI.create(endpoint));
        }
        return mode;
    }

    /** Decode both old and explicit-mode authorities; inconsistent fields fail closed. */
    public static StorageAddressingMode ossAddressing(OssExecutionSettings settings) {
        if (!settings.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Unknown OSS routing fields");
        }
        String explicit = switch (settings.getAddressingMode()) {
            case ADDRESSING_MODE_UNSPECIFIED -> null;
            case ADDRESSING_MODE_VIRTUAL_HOSTED -> StorageAddressingMode.VIRTUAL_HOSTED.literal();
            case ADDRESSING_MODE_PATH_STYLE -> StorageAddressingMode.PATH_STYLE.literal();
            case ADDRESSING_MODE_CNAME -> StorageAddressingMode.CNAME.literal();
            case UNRECOGNIZED -> throw new IllegalArgumentException("Unknown OSS addressing mode");
        };
        var mode = StorageAddressingMode.resolve(StorageType.OSS, settings.getPathStyleAccess(), explicit);
        if (mode == StorageAddressingMode.CNAME) {
            if (!settings.getTlsEnabled()) throw new IllegalArgumentException("OSS CNAME requires TLS");
            mode.requireOrigin(URI.create(settings.getEndpoint()));
        }
        return mode;
    }

    /** Encode an explicitly admitted mode without changing the legacy boolean interpretation. */
    public static OssExecutionSettings.AddressingMode wireAddressing(StorageAddressingMode mode) {
        return switch (mode) {
            case VIRTUAL_HOSTED -> OssExecutionSettings.AddressingMode.ADDRESSING_MODE_VIRTUAL_HOSTED;
            case PATH_STYLE -> OssExecutionSettings.AddressingMode.ADDRESSING_MODE_PATH_STYLE;
            case CNAME -> OssExecutionSettings.AddressingMode.ADDRESSING_MODE_CNAME;
        };
    }

    private static void requireRouting(Map<String, String> properties, String prefix, String provider) {
        for (String setting : ROUTING) {
            requireLiteral(properties.get(prefix + setting), prefix + setting);
        }
        var endpoint = URI.create(properties.get(prefix + "endpoint"));
        String tls = properties.get(prefix + "tls-enabled");
        String pathStyle = properties.get(prefix + "path-style-access");
        if (!Set.of("true", "false").contains(tls) || !Set.of("true", "false").contains(pathStyle)
                || !("true".equals(tls) ? "https" : "http").equals(endpoint.getScheme())
                || endpoint.getHost() == null || endpoint.getUserInfo() != null
                || endpoint.getQuery() != null || endpoint.getFragment() != null
                || (endpoint.getPath() != null && !Set.of("", "/").contains(endpoint.getPath()))) {
            throw new IllegalArgumentException("Invalid immutable native " + provider + " routing");
        }
    }

    private static boolean hasSettings(Map<String, String> properties, String prefix) {
        return properties.keySet().stream().anyMatch(key -> key.startsWith(prefix));
    }

    private static void rejectSettings(Map<String, String> properties, String prefix, String provider) {
        if (hasSettings(properties, prefix)) {
            throw new IllegalArgumentException(provider + " routing must not carry another provider's settings");
        }
    }

    private static void requireLiteral(String value, String name) {
        if (value == null || value.isBlank() || value.contains("${") || value.length() > MAX_ROUTE_LENGTH) {
            throw new IllegalArgumentException("Storage routing setting must be an immutable literal: " + name);
        }
    }
}
