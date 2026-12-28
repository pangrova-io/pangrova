package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StorageType;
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

    static ObjectLocation s3(Map<String, String> properties, SecretResolver secrets, String tenant,
            String root, String profile) {
        CatalogStorageRoutingContract.requireS3Routing(properties);
        String prefix = "native.storage.s3.";
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", secret(secrets, properties.get(prefix + "access-key"), tenant));
        credentials.put("secret-access-key", secret(secrets, properties.get(prefix + "secret-key"), tenant));
        String token = properties.getOrDefault(prefix + "security-token", "");
        if (!token.isEmpty()) credentials.put("session-token", secret(secrets, token, tenant));
        return ObjectLocation.forRoot(profile, StorageType.S3, root,
                properties.get(prefix + "endpoint"), properties.get(prefix + "region"), credentials,
                Map.of("path-style-access", properties.get(prefix + "path-style-access")));
    }

    private static String secret(SecretResolver secrets, String reference, String tenant) {
        String value = SecretTemplates.resolve(secrets, reference, tenant);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Catalog metadata requires its original configured credentials");
        }
        return value;
    }
}
