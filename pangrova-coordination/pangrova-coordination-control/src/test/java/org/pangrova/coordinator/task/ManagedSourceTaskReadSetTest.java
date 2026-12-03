package org.pangrova.coordinator.task;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManagedSourceTaskReadSetTest {
    @Test
    void exactNetworkSplitEvidenceDeduplicatesMembershipAndRejectsDifferentTenantOrManifest() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        String member = "a".repeat(64);
        var reference = SourceSnapshotCodec.encode(new AcceptedSourceSnapshot(
                new SourceCatalogDeployment("catalog", "incarnation", 1), "tenant", "table", 1,
                "/tmp/dataset", 1, "_pangrova/prepared/" + member + ".manifest",
                new byte[32], new byte[32], 1024, "V2", member, 1), catalog);
        var split = DataSplit.newBuilder().setCatalog(catalog).setSplitId("first").setFileDetail(
                FileSplitDetail.newBuilder().setScanPartition(
                        ScanPartitionDetail.newBuilder().setAcceptedSnapshot(reference))).build();
        var request = TaskRequest.newBuilder().setAttempt(TaskAttemptId.newBuilder().setTaskId("task"))
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant"))
                .addSplits(split).addSplits(split.toBuilder().setSplitId("second")).build();
        var actual = CoordinatorTaskTracker.managedSourceReads(request);
        assertThat(actual.memberships()).hasSize(1);
        assertThat(actual.memberships().get(0).fingerprint()).isEqualTo(member);
        assertThat(actual.attemptSha256()).isEqualTo(Sha256Digests.sha256Hex(request.getAttempt().toByteArray()));
        assertThat(CoordinatorTaskTracker.managedSourceReads(request.toBuilder().clearSplits().build())).isNull();
        var write = TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder().setOutputBinding(
                WriteOutputBinding.newBuilder().setLance(
                        LanceWriteBinding.newBuilder().setCatalog(catalog).setBaseSnapshot(reference))));
        var writeOnly = request.toBuilder().clearSplits().setExecutionOptions(write).build();
        assertThat(CoordinatorTaskTracker.managedSourceReads(writeOnly).memberships()).containsExactly(
                actual.memberships().get(0));
        assertThat(CoordinatorTaskTracker.managedSourceReads(request.toBuilder().setExecutionOptions(write).build())
                .memberships()).containsExactly(actual.memberships().get(0));
        assertThatThrownBy(() -> CoordinatorTaskTracker.managedSourceReads(request.toBuilder()
                .setSecurity(SecurityContext.newBuilder().setTenantId("other")).build()))
                .isInstanceOf(IllegalArgumentException.class);
        var altered = reference.toBuilder().setManifestSha256(reference.getManifestSha256().toBuilder()
                .setDigest(ByteString.copyFrom(new byte[]{1, 2}))).build();
        assertThatThrownBy(() -> CoordinatorTaskTracker.managedSourceReads(request.toBuilder().addSplits(
                split.toBuilder().setFileDetail(FileSplitDetail.newBuilder().setScanPartition(
                        ScanPartitionDetail.newBuilder().setAcceptedSnapshot(altered)))).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
