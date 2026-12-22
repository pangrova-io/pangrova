package org.pangrova.server.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Non-secret deployment configuration shared by the trusted Coordinator and Worker owners. */
public record NativeIndexOutputConfiguration(
        String tenant, String root, StorageType provider, String endpoint, String region,
        Map<String, String> routingOptions, CatalogExecutionBinding catalog, long readBytes, long writeBytes) {
    public NativeIndexOutputConfiguration {
        if (tenant == null || tenant.isBlank() || root == null || root.endsWith("/")
                || readBytes <= 0 || writeBytes <= 0) {
            throw new IllegalArgumentException("Native index requires explicit tenant, root and transfer budget");
        }
        catalog = Objects.requireNonNull(catalog).toBuilder().build();
        routingOptions = Map.copyOf(routingOptions);
        var location = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, provider,
                root, endpoint, region, Map.of(), routingOptions);
        var candidate = buildAuthority(provider, catalog, root, location.revisionScopeSha256());
        ArtifactStorageAuthorityContract.qualifiedVersionProvider(candidate).orElseThrow();
    }

    @Override
    public CatalogExecutionBinding catalog() {
        return catalog.toBuilder().build();
    }

    /** Fingerprint the frozen non-secret catalog, storage route and budgets. */
    public String sha256() {
        var digest = Sha256Digests.sha256();
        for (String field : List.of("pangrova.native-index.output-configuration.v1", tenant, root,
                location(root).revisionScopeSha256(), Sha256Digests.sha256Hex(catalog.toByteArray()),
                Long.toString(readBytes), Long.toString(writeBytes))) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private ObjectLocation location(String uri) {
        return ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                provider, uri, endpoint, region, Map.of(), routingOptions);
    }

    /** Produces an exact authority only below this independently qualified root. */
    public ArtifactStorageAuthority authorityFor(String uri) {
        if (!uri.startsWith(root + "/")) {
            throw new IllegalArgumentException("Native index output escapes the qualified deployment root");
        }
        return buildAuthority(provider, catalog, uri, location(uri).revisionScopeSha256());
    }

    private static ArtifactStorageAuthority buildAuthority(StorageType provider,
            CatalogExecutionBinding catalog, String uri, String revisionScope) {
        var result = ArtifactStorageAuthority.newBuilder().setCatalog(catalog)
                .setRootUri(uri).setRequireS3Version(provider == StorageType.S3)
                .setExactRevisionScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(revisionScope)));
        if (provider == StorageType.OSS) {
            result.setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        }
        return result.build();
    }
}
