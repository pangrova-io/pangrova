package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.util.HashMap;
import java.util.Map;

/** Shared literal and scoped credential projection only. The two registration authorities remain independent. */
final class ExternalOssMetadataLocation {
    private ExternalOssMetadataLocation() {}

    static ObjectLocation forRoot(Map<String, String> properties, SecretResolver secrets, String tenant,
            String root, String profile) {
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(properties);
        var credentials = new HashMap<String, String>();
        CatalogStorageRoutingContract.externalOssCredentialReferences(properties)
                .forEach((name, reference) -> credentials.put(name, secret(secrets, reference, tenant)));
        return ObjectLocation.forRoot(profile, StorageType.OSS, root,
                route.endpoint(), route.region(), credentials, route.options());
    }

    private static String secret(SecretResolver secrets, String reference, String tenant) {
        String value = SecretTemplates.resolve(secrets, reference, tenant);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("External metadata requires its original configured credentials");
        }
        return value;
    }
}
