package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.S3ExecutionSettings;

import java.util.Map;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ManagedSourceRevisionScopeTest {
    @Test
    void sharedRouteGoldenAndCanonicalSourceReadRefRejectSubstitution() {
        String root = "s3://bucket/warehouse/table.lance";
        String expected = "56aaf95b6811e83b88dbb1dad273dca29b8f865825ea433be3049c6b9a46804c";
        var settings = S3ExecutionSettings.newBuilder().setEndpoint("https://localhost:9000")
                .setRegion("us-east-1").setPathStyleAccess(true).setTlsEnabled(true).build();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("instance").setCatalogRevision(2)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        var actual = ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog).setS3(settings).build();
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3,
                root, settings.getEndpoint(), settings.getRegion(), Map.of(), Map.of("path-style-access", "true"));
        assertEquals(expected, location.revisionScopeSha256());
        String membership = "a".repeat(64);
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "instance", 2),
                "tenant", "table", 1, root, 1, "_pangrova/prepared/" + membership + ".manifest",
                new byte[32], new byte[32], 7, "V2", membership, 1, expected);
        var ref = SourceSnapshotCodec.encode(source, catalog);
        assertEquals(expected, SourceSnapshotCodec.decode(ref, catalog).exactRevisionScopeSha256());
        WorkerStorageRevisionScope.requireSourceSnapshot(ref, actual);
        var changed = actual.toBuilder().setS3(settings.toBuilder().setRegion("us-west-1")).build();
        assertThrows(SecurityException.class, () -> WorkerStorageRevisionScope.requireSourceSnapshot(ref, changed));
        var moved = ref.toBuilder().setDatasetUri(root + "-other").build();
        assertThrows(SecurityException.class, () -> WorkerStorageRevisionScope.requireSourceSnapshot(moved, actual));
        assertThrows(IllegalArgumentException.class, () -> SourceSnapshotCodec.decode(
                ref.toBuilder().setExactRevisionScopeSha256(ByteString.copyFromUtf8("partial")).build(), catalog));
        assertEquals("", SourceSnapshotCodec.decode(ref.toBuilder().clearExactRevisionScopeSha256().build(),
                catalog).exactRevisionScopeSha256());
        assertEquals(expected, HexFormat.of().formatHex(ref.getExactRevisionScopeSha256().toByteArray()));
    }
}
