package org.pangrova.server.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Signed non-secret generated output geometry; it grants no index or serving authority. */
public record GeneratedValuesOutputConfiguration(String workerId, String tenant, String root,
        StorageType provider, String endpoint, String region, Map<String, String> routingOptions,
        CatalogExecutionBinding catalog, long writeBytes) {
    public GeneratedValuesOutputConfiguration {
        if (workerId == null || !workerId.matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
                || tenant == null || tenant.isBlank() || root == null || root.endsWith("/")
                || writeBytes <= 0 || writeBytes > 2 * ArtifactStorageAuthorityContract.MAX_VERSIONED_OBJECT_BYTES) {
            throw new IllegalArgumentException(
                    "Generated output requires exact tenant, Worker, root and bounded bytes");
        }
        catalog = Objects.requireNonNull(catalog).toBuilder().build();
        routingOptions = Map.copyOf(routingOptions);
        var location = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, provider,
                root, endpoint, region, Map.of(), routingOptions);
        ArtifactStorageAuthorityContract.qualifiedVersionProvider(
                VersionedArtifactOutputGeometry.buildAuthority(provider, catalog, root, location.revisionScopeSha256()))
                .orElseThrow();
    }

    @Override
    public CatalogExecutionBinding catalog() {
        return catalog.toBuilder().build();
    }

    public record Settings(String workerId, String tenant, String root, StorageType provider, String endpoint,
            String region, Map<String, String> routingOptions, byte[] catalogBinding, long writeBytes) {
        public Settings {
            routingOptions = Map.copyOf(routingOptions);
            catalogBinding = Objects.requireNonNull(catalogBinding).clone();
        }

        @Override
        public Map<String, String> routingOptions() {
            return Map.copyOf(routingOptions);
        }

        @Override
        public byte[] catalogBinding() {
            return catalogBinding.clone();
        }
    }

    /** Strict existing bounded settings parser, with a distinct deployment schema. */
    public static GeneratedValuesOutputConfiguration read(Path path) throws IOException {
        var settings = NativeIndexDeploymentInputs.readTypedSettings(path, Settings.class);
        return new GeneratedValuesOutputConfiguration(settings.workerId(), settings.tenant(), settings.root(),
                settings.provider(), settings.endpoint(), settings.region(), settings.routingOptions(),
                CatalogExecutionBinding.parseFrom(settings.catalogBinding()), settings.writeBytes());
    }

    /** Hash independent Worker geometry under a different role domain. */
    public String sha256() {
        var digest = Sha256Digests.sha256();
        for (String field : List.of("pangrova.generated-values.output-configuration.v1", workerId, tenant, root,
                location(root).revisionScopeSha256(), Sha256Digests.sha256Hex(catalog.toByteArray()),
                Long.toString(writeBytes))) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Rebuild the one original source-map generation URI; no arbitrary subdirectory or attempt accepted. */
    public ArtifactStorageAuthority authorityFor(String artifactId, String generation) {
        if (artifactId == null || !artifactId.matches("generated-values-[0-9a-f]{64}")
                || !Sha256Digests.isSha256Hex(generation)) {
            throw new IllegalArgumentException("Generated output requires original generation identity");
        }
        String uri = root + "/v2/tenants/" + Sha256Digests.sha256Hex(tenant).substring(0, 32)
                + "/artifacts/" + artifactId + "/generation-" + generation;
        return VersionedArtifactOutputGeometry.buildAuthority(
                provider, catalog, uri, location(uri).revisionScopeSha256());
    }

    private ObjectLocation location(String uri) {
        return ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                provider, uri, endpoint, region, Map.of(), routingOptions);
    }
}
