package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OrdinaryDatasetFileIssuance;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256;
import static org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND;

/** Accepted ordinary INSERT redo exposes only its bounded, single-winner original sidecars. */
class LanceOrdinaryInsertRedoTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String QUERY = "ordinary-insert-query";
    private static final String OWNER = "coordinator";
    private static final String INCARNATION = "process";
    private static final String TENANT = "tenant";
    private static final String WRITE_ID = "write-id";
    private static final String GENERATION = "generation";
    private static final String STAGING = "warehouse/table/_pangrova/staging";
    private static final String SIDECAR = "11".repeat(32);
    private static final byte[] SCHEMA = HexFormat.of().parseHex("ab".repeat(32));
    private static final String SCOPE = "cd".repeat(32);

    @Test
    void acceptedOrdinaryInsertRedoRetainsOnlyItsExactOriginalWinners() {
        var first = attempt("task-1");
        var second = attempt("task-2");
        var single = LanceOrdinaryTerminalWinners.originalSidecars(
                intent(List.of(fragment(first, "sidecar-a"))));
        assertThat(single).singleElement()
                .satisfies(sidecar -> assertThat(sidecar.attempt().getTaskId()).isEqualTo("task-1"));
        var intent = intent(List.of(fragment(first, "sidecar-a"), fragment(second, "sidecar-b")));
        var sidecars = LanceOrdinaryTerminalWinners.originalSidecars(intent);
        assertThat(sidecars).hasSize(2);
        assertThat(sidecars).extracting(sidecar -> sidecar.attempt().getTaskId())
                .containsExactly("task-1", "task-2");
        assertThat(sidecars).allSatisfy(sidecar -> {
            assertThat(sidecar.rows()).isEqualTo(3);
            assertThat(sidecar.object().uri()).startsWith(ROOT + "/").endsWith(".pb");
            assertThat(sidecar.object().revision().provider()).isEqualTo(StorageType.S3);
            assertThat(sidecar.object().revision().scopeSha256()).isEqualTo(SCOPE);
        });
    }

    @Test
    void acceptedOrdinaryInsertRedoRefusesDuplicateWinnersOtherModesAndOtherAttempts() throws Exception {
        var first = attempt("task-1");
        assertThatThrownBy(() -> LanceOrdinaryTerminalWinners.originalSidecars(
                intent(List.of(fragment(first, "sidecar-a"), fragment(first, "sidecar-b")))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate elected original winner or sidecar");
        assertThatThrownBy(() -> LanceOrdinaryTerminalWinners.originalSidecars(
                intent(List.of(fragment(first, "sidecar-a"), fragment(attempt("task-2"), "sidecar-a")))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate elected original winner or sidecar");
        var update = new LanceOrdinaryTerminalWinners.Intent(QUERY, TENANT, "lake", "db.table", OWNER, INCARNATION, 7L,
                "UPDATE", 1L, bindingBytes(), List.of(fragment(first, "sidecar-a")));
        assertThatThrownBy(() -> LanceOrdinaryTerminalWinners.originalSidecars(update))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Expected a bounded original ordinary INSERT cohort");
        var altered = fragment(first, "sidecar-a");
        var changed = LanceWriteFragment.parseFrom(altered).toBuilder().setWriteId("another");
        assertThatThrownBy(() -> LanceOrdinaryTerminalWinners.originalSidecars(intent(List.of(changed.build().toByteArray()))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Ordinary winner differs from its durable original write");
    }

    private static LanceOrdinaryTerminalWinners.Intent intent(List<byte[]> fragments) {
        return new LanceOrdinaryTerminalWinners.Intent(QUERY, TENANT, "lake", "db.table", OWNER, INCARNATION, 7L,
                "INSERT", 1L, bindingBytes(), fragments);
    }

    private static byte[] bindingBytes() {
        return org.pangrova.protocol.v2.WriteOutputBinding.newBuilder().setLance(binding()).build().toByteArray();
    }

    private static LanceWriteBinding binding() {
        return LanceWriteBinding.newBuilder()
                .setDatasetUri(ROOT)
                .setOperation(LANCE_WRITE_OPERATION_APPEND)
                .setExpectedReadVersion(1)
                .setWriteId(WRITE_ID)
                .setGeneration(GENERATION)
                .setAllocationStagingPrefix(STAGING)
                .setSchemaFenceSha256(Checksum.newBuilder().setAlgorithm(ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(SCHEMA)))
                .setOrdinaryFile(OrdinaryDatasetFileIssuance.newBuilder()
                        .setMaximumFileBytes(4096)
                        .setMaximumTransactionBytes(1024)
                        .setWriterCacheBytes(512))
                .build();
    }

    private static TaskAttemptId attempt(String taskId) {
        return TaskAttemptId.newBuilder()
                .setQueryOrJobId(QUERY)
                .setTaskId(taskId)
                .setStageId(0)
                .setPartitionId(0)
                .setControlEpoch(1)
                .setFencingToken(7)
                .setPlanEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(OWNER).setOwnerIncarnation(INCARNATION).setFencingToken(7))
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("domain").setIncarnationId("worker-incarnation"))
                .build();
    }

    private static byte[] fragment(TaskAttemptId attempt, String digestHex) {
        var digest = HexFormat.of().parseHex(digestHex.equals("sidecar-a") ? SIDECAR : digestHex.equals("sidecar-b")
                ? "22".repeat(32) : digestHex);
        var revision = new ExactObjectRevision(StorageType.S3, SCOPE, "warehouse/table/" + digestHex,
                "version-" + digestHex, 64);
        var relative = org.pangrova.protocol.catalog.NativeWriteBinder.attemptPrefix(STAGING, attempt)
                + "/transaction-" + HexFormat.of().formatHex(digest) + ".pb";
        return LanceWriteFragment.newBuilder()
                .setContractVersion(2)
                .setDatasetUri(ROOT)
                .setWriteId(WRITE_ID)
                .setTaskAttempt(attempt)
                .setOperation(LANCE_WRITE_OPERATION_APPEND)
                .setReadVersion(1)
                .setSchemaFenceSha256(ByteString.copyFrom(SCHEMA))
                .setRowsWritten(3)
                .setInputBytes(40)
                .setTransaction(LanceTransactionReference.newBuilder()
                        .setRelativeObjectKey(relative)
                        .setGeneration(GENERATION)
                        .setSizeBytes(revision.sizeBytes())
                        .setSha256(Checksum.newBuilder().setAlgorithm(ALGORITHM_SHA256)
                                .setDigest(ByteString.copyFrom(digest)))
                        .setTenantId(TENANT)
                        .setWriteId(WRITE_ID)
                        .setTaskAttempt(attempt)
                        .setExactRevision(ObjectRevisionCodec.encode(revision)))
                .build().toByteArray();
    }
}
