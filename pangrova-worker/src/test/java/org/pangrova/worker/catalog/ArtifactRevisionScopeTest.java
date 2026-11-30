package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.S3ExecutionSettings;

import java.util.HexFormat;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ArtifactRevisionScopeTest {
    @Test
    void scopeMustMatchActualWorkerProviderEndpointRegionAndPathStyle() {
        String root = "s3://bucket/warehouse/generation/";
        var settings = S3ExecutionSettings.newBuilder().setEndpoint("https://localhost:9000")
                .setRegion("us-east-1").setPathStyleAccess(true).setTlsEnabled(true).build();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogIncarnationId("fixture").setCatalogRevision(1).setConfigurationFingerprint(
                        Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                                .setDigest(ByteString.copyFrom(new byte[32]))).build();
        var actual = ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog).setS3(settings).build();
        var location = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, StorageType.S3,
                root, settings.getEndpoint(), settings.getRegion(), Map.of(), Map.of("path-style-access", "true"));
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root).setRequireS3Version(true)
                .setExactRevisionScopeSha256(ByteString.copyFrom(
                        HexFormat.of().parseHex(location.revisionScopeSha256()))).build();
        assertDoesNotThrow(() -> WorkerNativeStorageTasks.requireRevisionScope(authority, actual));
        var changed = actual.toBuilder().setS3(settings.toBuilder().setEndpoint("https://other:9000")).build();
        assertThrows(SecurityException.class, () -> WorkerNativeStorageTasks.requireRevisionScope(authority, changed));
        var otherRegion = actual.toBuilder().setS3(settings.toBuilder().setRegion("us-west-1")).build();
        assertThrows(SecurityException.class, () -> WorkerNativeStorageTasks.requireRevisionScope(
                authority, otherRegion));
        var virtualHost = actual.toBuilder().setS3(settings.toBuilder().setPathStyleAccess(false)).build();
        assertThrows(SecurityException.class, () -> WorkerNativeStorageTasks.requireRevisionScope(
                authority, virtualHost));
        assertThrows(SecurityException.class, () -> WorkerNativeStorageTasks.requireRevisionScope(
                authority, actual.toBuilder().clearS3().build()));
    }
}
