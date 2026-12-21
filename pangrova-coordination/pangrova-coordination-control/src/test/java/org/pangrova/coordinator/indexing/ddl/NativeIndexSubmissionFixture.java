package org.pangrova.coordinator.indexing.ddl;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;

/** Builds metadata-only submissions through the current versioned output contract. */
final class NativeIndexSubmissionFixture {
    private static final long READ_BYTES = 1024;
    private static final long WRITE_BYTES = 2048;

    private NativeIndexSubmissionFixture() {}

    static DurableIndexBuildSubmission create(DurableIndexBuildSubmission.Definition definition) {
        var identity = ByteString.copyFrom(new byte[32]);
        var fingerprint = Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(identity).build();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(definition.table().catalog())
                .setCatalogIncarnationId("versioned-output-fixture").setCatalogRevision(1)
                .setConnectorProvider("iceberg").setConfigurationFingerprint(fingerprint).build();
        var output = ArtifactStorageAuthority.newBuilder().setCatalog(catalog)
                .setRootUri(definition.stagingUri()).setRequireS3Version(true).setExactRevisionScopeSha256(identity)
                .build();
        return DurableIndexBuildSubmission.create(definition,
                new DurableIndexBuildSubmission.VersionedOutput(output, READ_BYTES, WRITE_BYTES));
    }
}
