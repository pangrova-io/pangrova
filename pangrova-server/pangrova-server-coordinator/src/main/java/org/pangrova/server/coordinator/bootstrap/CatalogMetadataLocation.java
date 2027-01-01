package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.util.HashMap;
import java.util.Map;

/** Shared literal and scoped credential projection only. The registration authorities remain independent. */
final class CatalogMetadataLocation {
    private CatalogMetadataLocation() {}

    static ObjectLocation oss(Map<String, String> properties, SecretResolver secrets, String tenant,
            String root, String profile) {
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(properties);
        var credentials = new HashMap<String, String>();
        CatalogStorageRoutingContract.externalOssCredentialReferences(properties)
                .forEach((name, reference) -> credentials.put(name, secret(secrets, reference, tenant)));
        return ObjectLocation.forRoot(profile, StorageType.OSS, root,
                route.endpoint(), route.region(), credentials, route.options());
    }

    /** Native managed route only. External registration credentials and routing are never consulted. */
    static ObjectLocation managedIceberg(Map<String, String> properties, SecretResolver secrets, String tenant,
            String root, String profile, boolean newOutput) {
        var provider = StorageObjectScope.requireRemoteProvider(root);
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        StorageObjectScope.directory(scheme, properties.get("warehouse"), root);
        if (provider == StorageType.S3) return s3(properties, secrets, tenant, root, profile);
        CatalogStorageRoutingContract.requireOssRouting(properties);
        String prefix = "native.storage.oss.";
        var addressing = CatalogStorageRoutingContract.ossAddressing(properties);
        var options = newOutput || properties.containsKey(prefix + "sse-type")
                || properties.containsKey(prefix + "sse-kms-key-id")
                ? CatalogStorageRoutingContract.originalOssEncryptionOptions(properties)
                : Map.of("path-style-access", Boolean.toString(addressing.pathStyle()),
                        org.pangrova.common.enums.StorageAddressingMode.OPTION, addressing.literal());
        return ObjectLocation.forRoot(profile, provider, root, properties.get(prefix + "endpoint"),
                properties.get(prefix + "region"), credentials(properties, prefix, secrets, tenant), options);
    }

    static ObjectLocation s3(Map<String, String> properties, SecretResolver secrets, String tenant,
            String root, String profile) {
        CatalogStorageRoutingContract.requireS3Routing(properties);
        String prefix = "native.storage.s3.";
        return ObjectLocation.forRoot(profile, StorageType.S3, root,
                properties.get(prefix + "endpoint"), properties.get(prefix + "region"),
                credentials(properties, prefix, secrets, tenant),
                Map.of("path-style-access", properties.get(prefix + "path-style-access")));
    }

    private static Map<String, String> credentials(Map<String, String> properties, String prefix,
            SecretResolver secrets, String tenant) {
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", secret(secrets, properties.get(prefix + "access-key"), tenant));
        credentials.put("secret-access-key", secret(secrets, properties.get(prefix + "secret-key"), tenant));
        String token = properties.getOrDefault(prefix + "security-token", "");
        if (!token.isEmpty()) credentials.put("session-token", secret(secrets, token, tenant));
        return credentials;
    }

    private static String secret(SecretResolver secrets, String reference, String tenant) {
        String value = SecretTemplates.resolve(secrets, reference, tenant);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Catalog metadata requires its original configured credentials");
        }
        return value;
    }
}
