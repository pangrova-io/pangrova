package org.pangrova.server.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;

import java.util.HexFormat;

/** Role-neutral exact revision geometry. It cannot verify or grant any signed deployment role. */
final class VersionedArtifactOutputGeometry {
    private VersionedArtifactOutputGeometry() {}

    static ArtifactStorageAuthority buildAuthority(StorageType provider,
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
