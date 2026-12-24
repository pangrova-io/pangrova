package org.pangrova.server.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.util.Map;
import java.util.Objects;

/** Shared pure original generated artifact geometry; does not grant any read or write role. */
record GeneratedValuesStorageGeometry(String tenant, String root, StorageType provider, String endpoint,
        String region, Map<String, String> routingOptions, CatalogExecutionBinding catalog) {
    GeneratedValuesStorageGeometry {
        if (tenant == null || tenant.isBlank() || root == null || root.endsWith("/")) {
            throw new IllegalArgumentException("Generated values require exact tenant and canonical storage root");
        }
        catalog = Objects.requireNonNull(catalog).toBuilder().build();
        routingOptions = Map.copyOf(routingOptions);
        var route = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, provider,
                root, endpoint, region, Map.of(), routingOptions);
        ArtifactStorageAuthorityContract.qualifiedVersionProvider(
                VersionedArtifactOutputGeometry.buildAuthority(provider, catalog, root, route.revisionScopeSha256()))
                .orElseThrow();
    }

    String scopeSha256() {
        return location(root, Map.of()).revisionScopeSha256();
    }

    ArtifactStorageAuthority authorityFor(String artifactId, String generation) {
        if (artifactId == null || !artifactId.matches("generated-values-[0-9a-f]{64}")
                || !Sha256Digests.isSha256Hex(generation)) {
            throw new IllegalArgumentException("Generated output requires original generation identity");
        }
        String uri = root + "/v2/tenants/" + Sha256Digests.sha256Hex(tenant).substring(0, 32)
                + "/artifacts/" + artifactId + "/generation-" + generation;
        return VersionedArtifactOutputGeometry.buildAuthority(
                provider, catalog, uri, location(uri, Map.of()).revisionScopeSha256());
    }

    ObjectLocation location(String uri, Map<String, String> credentials) {
        return ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                provider, uri, endpoint, region, credentials, routingOptions);
    }
}
