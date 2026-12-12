package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ConnectorCatalogProperties;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

/** Shared literal and scoped credential projection only. The two registration authorities remain independent. */
final class ExternalOssMetadataLocation {
    private static final Pattern EXPLICIT_REFERENCE = Pattern.compile("\\$\\{[A-Z]+:[^{}]+\\}");

    private ExternalOssMetadataLocation() {}

    static ObjectLocation forRoot(Map<String, String> properties, SecretResolver secrets, String tenant,
            String root, String profile) {
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(properties);
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", secret(secrets, properties.get(
                ConnectorCatalogProperties.EXTERNAL_OSS_ACCESS_KEY), tenant));
        credentials.put("secret-access-key", secret(secrets, properties.get(
                ConnectorCatalogProperties.EXTERNAL_OSS_SECRET_KEY), tenant));
        String token = properties.getOrDefault(ConnectorCatalogProperties.EXTERNAL_OSS_SECURITY_TOKEN, "");
        if (!token.isEmpty()) credentials.put("session-token", secret(secrets, token, tenant));
        return ObjectLocation.forRoot(profile, StorageType.OSS, root,
                route.endpoint(), route.region(), credentials, route.options());
    }

    private static String secret(SecretResolver secrets, String reference, String tenant) {
        if (reference == null || !EXPLICIT_REFERENCE.matcher(reference).matches()) {
            throw new IllegalArgumentException("External OSS metadata requires its original tenant secret reference");
        }
        String value = SecretTemplates.resolve(secrets, reference, tenant);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("External metadata requires its original configured credentials");
        }
        return value;
    }
}
