package org.pangrova.protocol.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.DistributedWriteFragment;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SourceWinnerChecksumsTest {
    private static final String DATASET = "s3://bucket/warehouse/table.lance";
    private static final String HASH = "c".repeat(64);
    private static final String PATH = "_pangrova/staging/transaction-" + HASH + ".pb";

    @Test
    void originalDurableFragmentMustJoinExactVersionedNativeInventoryWithoutChangingLegacyProof() {
        var page = page(new SourceObjectPage.ObjectReference(PATH, 19, SourceObjectPurpose.WINNER_SIDECAR, "original"));
        var verified = SourceWinnerChecksums.from(request("original")).admit(page);
        assertThat(verified.sha256()).isEqualTo(page.sha256());
        assertThat(verified.objects()).singleElement().satisfies(object -> {
            assertThat(object.winnerChecksumSha256()).isEqualTo(HASH);
            assertThat(object.s3VersionId()).isEqualTo("original");
        });
        assertThatThrownBy(() -> SourceWinnerChecksums.from(request("original")).admit(page(
                new SourceObjectPage.ObjectReference(PATH, 19, SourceObjectPurpose.WINNER_SIDECAR, "replacement"))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceWinnerChecksums.from(request("original")).admit(page(
                new SourceObjectPage.ObjectReference(PATH, 20, SourceObjectPurpose.WINNER_SIDECAR, "original"))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceWinnerChecksums.from(request("original")).admit(page(
                new SourceObjectPage.ObjectReference("data/file.lance", 19, SourceObjectPurpose.SOURCE))))
                .hasMessageContaining("omitted");
        var unknown = SourceWinnerChecksums.from(request("")).admit(page(
                new SourceObjectPage.ObjectReference(PATH, 19, SourceObjectPurpose.WINNER_SIDECAR)));
        assertThat(unknown.objects().get(0).winnerChecksumSha256()).isEmpty();
    }

    private static SourceObjectPage page(SourceObjectPage.ObjectReference object) {
        return new SourceObjectPage(0, "", List.of(object), SourceObjectPage.digest(List.of(object)), true);
    }

    private static PrepareDistributedWriteRequest request(String version) {
        var attempt = TaskAttemptId.newBuilder().setTaskId("task").build();
        var ref = LanceTransactionReference.newBuilder().setRelativeObjectKey(PATH).setSizeBytes(19)
                .setSha256(org.pangrova.protocol.v2.Checksum.newBuilder()
                        .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(HASH))))
                .setS3VersionId(version).setTenantId("tenant").setTaskAttempt(attempt).build();
        var fragment = LanceWriteFragment.newBuilder().setDatasetUri(DATASET).setTaskAttempt(attempt)
                .setTransaction(ref).build().toByteArray();
        return PrepareDistributedWriteRequest.newBuilder()
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant"))
                .setOutputBinding(WriteOutputBinding.newBuilder().setLance(LanceWriteBinding.newBuilder()
                        .setDatasetUri(DATASET)))
                .addFragments(DistributedWriteFragment.newBuilder().setTaskAttempt(attempt)
                        .setCommitMetadata(ByteString.copyFrom(fragment)).setSha256(ProtocolChecksums.sha256(fragment)))
                .build();
    }
}
