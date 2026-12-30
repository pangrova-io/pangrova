package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonEmptyAppendReceiptTest {
    @Test
    void canonicalOriginalAppendLayoutsAcrossProvidersAndParents() {
        for (String provider : List.of("s3", "oss")) {
            for (long snapshot : new long[]{-1, 42}) {
                verifyOriginalLayouts(provider, snapshot);
            }
        }
    }

    private static void verifyOriginalLayouts(String provider, long snapshot) {
        var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_WRITE,
                new byte[]{1}).build();
        var attempt = request.getAttempt().toBuilder().setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                .setIncarnationId("00000000-0000-0000-0000-000000000002"));
        var seal = TaskAdmissionSealRequest.newBuilder().setProtocol(request.getProtocol()).setAttempt(attempt)
                .setDeadlineEpochMs(1770000000000L)
                .setCanonicalRequestChecksum(ProtocolChecksums.sha256(new byte[]{1, 2, 3})).build();
        var root = new PaimonRetainedPublication.Root(
                new SourceCatalogDeployment("lake", "00000000-0000-0000-0000-000000000003", 1), "tenant",
                UUID.fromString("00000000-0000-0000-0000-000000000004"), "main", "db", "docs",
                new CatalogObjectMembership.Scope("a".repeat(64), provider + "://fixture-bucket/wh/docs"),
                0, "b".repeat(64));
        var parent = UUID.fromString("00000000-0000-0000-0000-000000000005");
        var original = new PaimonIssuedWrite(seal, root, parent, snapshot, "c".repeat(64),
                "data-pg-00000000-0000-0000-0000-000000000006-");
        var plan = new PaimonStagedObject.Plan(root, parent, Math.max(0, snapshot), "d".repeat(64));

        byte[] single = PaimonEmptyAppendReceipt.issued(original).encode();
        var decoded = PaimonEmptyAppendReceipt.decode(single);
        assertThat(decoded.fixed()).isFalse();
        assertThat(decoded.seal()).isEqualTo(seal);
        assertThat(decoded.parentRevision()).isEqualTo(parent);
        assertThat(decoded.restoreSingle(plan, original.outputHandleSha256())).isEqualTo(original);
        assertThat(decoded.encode()).containsExactly(single);
        assertThat(PaimonEmptyAppendReceipt.cohort(List.of(single), parent)).containsExactly(single);
        var nextSeal = seal.toBuilder().setAttempt(attempt.clone().setTaskId("second").setPartitionId(
                attempt.getPartitionId() + 1)).setCanonicalRequestChecksum(ProtocolChecksums.sha256(new byte[]{4})).build();
        var second = new PaimonIssuedWrite(nextSeal, root, parent, snapshot, original.outputHandleSha256(),
                "data-pg-00000000-0000-0000-0000-000000000007-");
        var other = PaimonEmptyAppendReceipt.issued(second).encode();
        var ordered = PaimonEmptyAppendReceipt.cohort(List.of(single, other), parent);
        assertThat(ordered).startsWith((byte) 'P', (byte) 'P', (byte) 'C', (byte) '2', (byte) 2);
        assertThat(PaimonEmptyAppendReceipt.cohort(List.of(other, single), parent)).containsExactly(ordered);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonEmptyAppendReceipt.cohort(List.of(single, single),
                parent)).isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonEmptyAppendReceipt.cohort(List.of(single, other),
                UUID.randomUUID())).isInstanceOf(IllegalArgumentException.class);
        for (var mode : List.of(PaimonFixedWriteMode.APPEND,
                PaimonFixedWriteMode.PRIMARY_KEY_INSERT)) {
            var issued = new PaimonFixedIssuedOutputs(original, "e".repeat(64), 2, 2, mode);
            byte[] fixed = PaimonEmptyAppendReceipt.issued(issued).encode();
            var restored = PaimonEmptyAppendReceipt.decode(fixed);
            assertThat(restored.fixed()).isTrue();
            assertThat(restored.seal()).isEqualTo(seal);
            assertThat(restored.restoreFixed(plan, original.outputHandleSha256())).isEqualTo(issued);
            assertThat(restored.encode()).containsExactly(fixed);
            var secondFixed = PaimonEmptyAppendReceipt.issued(new PaimonFixedIssuedOutputs(
                    second, "e".repeat(64), 2, 2, mode)).encode();
            if (mode == PaimonFixedWriteMode.APPEND) {
                assertThat(PaimonEmptyAppendReceipt.cohort(List.of(fixed, secondFixed), parent))
                        .startsWith((byte) 'P', (byte) 'P', (byte) 'C', (byte) '2');
            } else {
                org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        PaimonEmptyAppendReceipt.cohort(List.of(fixed, secondFixed), parent))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonEmptyAppendReceipt.cohort(
                    List.of(fixed, other), parent)).isInstanceOf(IllegalArgumentException.class);
        }
    }
}
