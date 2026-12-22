package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.indexing.storage.NativeIndexArtifactLayout;

/** Admission for metadata tests with the fixture’s versioned staging root. */
public final class NativeIndexOutputFixture {
    public static final String ROOT = "s3://warehouse/managed/publications/indexes";

    private NativeIndexOutputFixture() {}

    public static DurableIndexBuildService.AdmittedIndexOutput admit(String tenant,
            NativeIndexArtifactLayout.AttemptIdentity attempt) {
        if (!attempt.jobId().startsWith("index-build:tenant-" + Sha256Digests.sha256Hex(tenant).substring(0, 32) + ":")) {
            throw new IllegalArgumentException("Attempt must belong to the admitted tenant");
        }
        var path = new NativeIndexArtifactLayout(ROOT).stagingUri(attempt);
        return new DurableIndexBuildService.AdmittedIndexOutput(storageAuthority(path), 1L << 30, 1L << 30);
    }

    public static org.pangrova.protocol.v2.ArtifactStorageAuthority storageAuthority(String stagingUri) {
        var checksum = org.pangrova.protocol.v2.Checksum.newBuilder()
                .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(com.google.protobuf.ByteString.copyFrom(new byte[32]));
        var catalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName("catalog").setCatalogIncarnationId("instance-a").setCatalogRevision(7)
                .setConnectorProvider("iceberg").setConfigurationFingerprint(checksum);
        return org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder().setCatalog(catalog)
                .setRootUri(stagingUri).setRequireS3Version(true)
                .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of()
                        .parseHex(org.pangrova.metadata.testinfra.VersionedIndexReportFixture.SCOPE))).build();
    }
}
