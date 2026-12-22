package org.pangrova.protocol.catalog;

import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.ConnectorCatalogProperties;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.protocol.v2.OssExecutionSettings;

import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** The routing part of a native storage deployment is immutable, not a secret-resolution result. */
public final class CatalogStorageRoutingContract {
    private static final int MAX_ROUTE_LENGTH = 8192;
    private static final String S3_PREFIX = "native.storage.s3.";
    private static final String OSS_PREFIX = "native.storage.oss.";
    private static final List<String> ROUTING = List.of("endpoint", "region", "path-style-access", "tls-enabled");
    // Historical unsealed descriptors still identify the v1 matrix. New sealed
    // descriptors also match this qualified matrix; sealing is separate from
    // expanding Native capabilities or introducing another routing policy.
    private static final Map<String, ConnectorStorageContract> V1_CONTRACTS = Map.of(
            ConnectorFormat.LANCE.connectorId(), requiredContract(ConnectorFormat.LANCE),
            ConnectorFormat.PAIMON.connectorId(), requiredContract(ConnectorFormat.PAIMON),
            ConnectorFormat.ICEBERG.connectorId(), new ConnectorStorageContract(
                    ConnectorFormat.ICEBERG.connectorId(), 1, Map.of(
                            WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                            WarehouseRoute.OSS, RoutePolicy.VALIDATE_ONLY,
                            WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY)));

    private CatalogStorageRoutingContract() {}

    private static ConnectorStorageContract requiredContract(ConnectorFormat format) {
        return new ConnectorStorageContract(format.connectorId(), 1, Map.of(
                WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OSS, RoutePolicy.REQUIRE_STANDARD_BINDING,
                WarehouseRoute.OTHER, RoutePolicy.REQUIRE_STANDARD_BINDING));
    }

    private static ConnectorStorageContract v1Contract(String provider) {
        var contract = V1_CONTRACTS.get(provider);
        return contract == null ? ConnectorStorageContract.unscoped(provider) : contract;
    }

    /**
     * Qualifies an installed declaration for the existing persisted and wire identities.
     * This is not Native provider/backend qualification.
     */
    public static ConnectorStorageContract requireV1Compatible(ConnectorStorageContract installed) {
        if (!v1Contract(installed.provider()).equals(installed)) {
            throw new IllegalArgumentException(
                    "Installed connector storage declaration is not qualified for catalog identity v1: "
                            + installed.provider());
        }
        return installed;
    }

    /** Match a sealed deployment to the installed role without admitting a new Native route. */
    public static ConnectorStorageContract requireInstalledIdentity(
            ConnectorStorageContract installed, ConnectorStorageContract sealed) {
        requireV1Compatible(installed);
        if (sealed != null && !installed.equals(sealed)) {
            throw new IllegalArgumentException("Installed connector storage identity differs from sealed deployment");
        }
        return installed;
    }

    /**
     * Whether this immutable connector declaration requires a Native execution binding.
     *
     * <p>This is the shared Coordinator/Worker admission requirement, not proof that a provider
     * implementation can execute. If a binding is required, the Worker must construct and validate
     * it; an unsupported provider must never fall back merely because execution is not qualified.</p>
     *
     * @param provider the exact connector provider ID
     * @param properties immutable catalog declaration, before credential resolution
     * @return whether the current execution contract requires the binding
     */
    public static boolean requiresNativeExecutionBinding(String provider, Map<String, String> properties) {
        return requiresNativeExecutionBinding(v1Contract(provider), properties);
    }

    /** Select the required binding from the exact installed and v1-qualified SPI declaration. */
    public static boolean requiresNativeExecutionBinding(
            ConnectorStorageContract installed, Map<String, String> properties) {
        return requireV1Compatible(installed).policyFor(properties) == RoutePolicy.REQUIRE_STANDARD_BINDING;
    }

    /** Legacy immutable descriptor validation where a role inventory is not yet available. */
    public static void validateRaw(String provider, Map<String, String> raw) {
        validateRaw(v1Contract(provider), raw);
    }

    /** Before secret resolution: do not bind a mutable secret reference as a storage route. */
    public static void validateRaw(ConnectorStorageContract installed, Map<String, String> raw) {
        var policy = requireV1Compatible(installed).policyFor(raw);
        if (policy == RoutePolicy.OUTSIDE_STANDARD_ROUTING) {
            return;
        }
        String warehouse = raw.getOrDefault("warehouse", "");
        boolean s3 = warehouse.startsWith("s3://");
        boolean oss = warehouse.startsWith("oss://");
        if (policy == RoutePolicy.REQUIRE_STANDARD_BINDING || oss
                || hasSettings(raw, S3_PREFIX) || hasSettings(raw, OSS_PREFIX)) {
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

    /** Legacy immutable descriptor validation where a role inventory is not yet available. */
    public static void validateResolved(String provider, Map<String, String> raw, Map<String, String> resolved) {
        validateResolved(v1Contract(provider), raw, resolved);
    }

    /** Preserve legacy local Iceberg secret templates, but never allow resolution to create a hidden S3 route. */
    public static void validateResolved(
            ConnectorStorageContract installed, Map<String, String> raw, Map<String, String> resolved) {
        validateRaw(installed, raw);
        if (installed.policyFor(raw) == RoutePolicy.OUTSIDE_STANDARD_ROUTING) {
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

    /** Validate literal external OSS routing, independently of managed settings or credentials. */
    public static ExternalOssMetadataRoute externalOssMetadataRoute(Map<String, String> catalog) {
        var literals = new HashMap<String, String>();
        for (String property : ROUTING) {
            literals.put(OSS_PREFIX + property, catalog.get(ConnectorCatalogProperties.EXTERNAL_OSS_PREFIX + property));
        }
        String addressing = catalog.get(ConnectorCatalogProperties.EXTERNAL_OSS_PREFIX + StorageAddressingMode.OPTION);
        if (addressing != null) literals.put(OSS_PREFIX + StorageAddressingMode.OPTION, addressing);
        requireOssRouting(literals);
        return new ExternalOssMetadataRoute(literals.get(OSS_PREFIX + "endpoint"),
                literals.get(OSS_PREFIX + "region"), ossAddressing(literals));
    }

    /** Select only the explicit tenant secret references belonging to the external OSS reader. */
    public static Map<String, String> externalOssCredentialReferences(Map<String, String> declaration) {
        var references = new HashMap<String, String>();
        references.put("access-key-id", externalOssCredentialReference(
                declaration.get(ConnectorCatalogProperties.EXTERNAL_OSS_ACCESS_KEY)));
        references.put("secret-access-key", externalOssCredentialReference(
                declaration.get(ConnectorCatalogProperties.EXTERNAL_OSS_SECRET_KEY)));
        String token = declaration.getOrDefault(ConnectorCatalogProperties.EXTERNAL_OSS_SECURITY_TOKEN, "");
        if (!token.isEmpty()) references.put("session-token", externalOssCredentialReference(token));
        return Map.copyOf(references);
    }

    private static String externalOssCredentialReference(String value) {
        if (value == null || !value.matches("\\$\\{[A-Z]+:[^{}]+\\}")) {
            throw new IllegalArgumentException("External OSS metadata requires its original tenant secret reference");
        }
        return value;
    }

    public record ExternalOssMetadataRoute(String endpoint, String region, StorageAddressingMode addressing) {
        public Map<String, String> options() {
            return Map.of("path-style-access", Boolean.toString(addressing.pathStyle()),
                    StorageAddressingMode.OPTION, addressing.literal());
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

    /** Canonical non-secret options for an ordinary file PUT, shared by Catalog and Worker. */
    public static Map<String, String> ordinaryOssWriteOptions(Map<String, String> raw) {
        return originalOssEncryptionOptions(raw);
    }

    /**
     * Original immutable catalog encryption and addressing projection. It grants neither read nor write.
     * Independent original provider owners must still establish their own scope and admission.
     */
    @org.pangrova.common.api.annotation.Internal
    public static Map<String, String> originalOssEncryptionOptions(Map<String, String> raw) {
        requireOssRouting(raw);
        var mode = ossAddressing(raw);
        String algorithm = raw.get(OSS_PREFIX + "sse-type");
        String key = raw.getOrDefault(OSS_PREFIX + "sse-kms-key-id", "");
        if ("KMS".equals(algorithm)) {
            requireLiteral(key, "sse-kms-key-id");
            if (key.chars().anyMatch(c -> Character.isWhitespace(c) || Character.isISOControl(c))) {
                throw new IllegalArgumentException("Invalid ordinary OSS KMS key identifier");
            }
        } else if (!"AES256".equals(algorithm) || !key.isEmpty()) {
            throw new IllegalArgumentException("Ordinary OSS write requires the explicit original encryption policy");
        }
        return Map.of("path-style-access", Boolean.toString(mode.pathStyle()), StorageAddressingMode.OPTION,
                mode.literal(), "sse-type", algorithm, "sse-kms-key-id", key);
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
