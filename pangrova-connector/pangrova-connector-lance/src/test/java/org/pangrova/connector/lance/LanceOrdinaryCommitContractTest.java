package org.pangrova.connector.lance;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.types.enums.PangrovaType;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original ordinary commit fences: one finite winner cohort, exact sidecar receipts and idempotent replay. */
class LanceOrdinaryCommitContractTest {
    private static final String ROOT = "s3://warehouse/records.lance";
    private static final UUID TABLE_ID = UUID.fromString("01010101-0101-4101-8101-010101010101");
    private static final byte[] SCHEMA = HexFormat.of().parseHex("11".repeat(32));
    private static final byte[] MANIFEST = HexFormat.of().parseHex("22".repeat(32));
    private static final String SCOPE = "ab".repeat(32);
    private static final String MEMBERSHIP = "cd".repeat(32);
    private static final String MANIFEST_RELATIVE = "_pangrova/prepared/" + MEMBERSHIP + ".manifest";
    private static final NativeDatasetFileLimits LIMITS = new NativeDatasetFileLimits(65536, 1024, 8192);
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setConnectorProvider("lance").setCatalogIncarnationId("inc-lake")
            .setCatalogRevision(1).setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[] {9})).build();

    @Test
    void createAppendAndOverwriteFragmentsRequireExactFenceModeAndSidecarReceipts() throws Exception {
        for (var operation : List.of(NativeWriteOperation.CREATE, NativeWriteOperation.APPEND,
                NativeWriteOperation.OVERWRITE)) {
            var output = output(operation);
            var binding = binding(output);
            var valid = fragment(output, 0, 2, 8);
            assertThat(LanceCommitFragments.validate(output, List.of(valid), context(output, binding)))
                    .isEqualTo(new LanceCommitFragments.RowCounts(2, 0));
            var template = LanceWriteFragment.parseFrom(valid);
            var transaction = template.getTransaction();

            assertRejected(output, binding, template.toBuilder().setSchemaFenceSha256(ByteString.copyFrom(
                    HexFormat.of().parseHex("33".repeat(32)))).build().toByteArray(), "fenced winner allocation");
            assertRejected(output, binding, template.toBuilder().setOperation(mismatched(operation))
                    .build().toByteArray(), "fenced winner allocation");
            assertRejected(output, binding, template.toBuilder()
                    .setReadVersion(output.allocation().readVersion() + 1).build().toByteArray(),
                    "fenced winner allocation");
            if (output.allocation().readVersion() > 0) {
                assertRejected(output, binding, template.toBuilder()
                        .setReadVersion(output.allocation().readVersion() - 1).build().toByteArray(),
                        "fenced winner allocation");
            }
            assertRejected(output, binding, template.toBuilder()
                    .setDatasetUri("s3://warehouse/other.lance").build().toByteArray(), "fenced winner allocation");
            assertRejected(output, binding, template.toBuilder().setWriteId("other-write").build().toByteArray(),
                    "fenced winner allocation");
            assertRejected(output, binding, template.toBuilder().setContractVersion(1).build().toByteArray(),
                    "fenced winner allocation");

            assertRejected(output, binding, reference(template, transaction.toBuilder()
                    .setRelativeObjectKey("../transaction.pb").build()), "Invalid source relative object path");
            assertRejected(output, binding, reference(template, transaction.toBuilder()
                    .setRelativeObjectKey("https://attacker.invalid/transaction.pb").build()),
                    "Invalid source relative object path");
            assertRejected(output, binding, reference(template, transaction.toBuilder()
                    .setSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(HexFormat.of().parseHex("44".repeat(32)))).build()).build()),
                    "Invalid versioned winner byte checksum");
            assertRejected(output, binding, reference(template, transaction.toBuilder()
                    .setTenantId("other-tenant").build()), "reference identity");
            assertRejected(output, binding, reference(template, transaction.toBuilder()
                    .setGeneration("other-generation").build()), "reference identity");
            var wrongAttempt = TaskAttemptId.newBuilder().setQueryOrJobId("execution-1").setTaskId("other-task")
                    .setStageId(1).setPartitionId(0).setPlanEpoch(2).setControlEpoch(3).setFencingToken(4)
                    .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                            .setOwnerIncarnation("incarnation").setFencingToken(5))
                    .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                            .setAdmissionDomainId("domain").setIncarnationId("worker")).build();
            assertRejected(output, binding, reference(template, transaction.toBuilder()
                    .setTaskAttempt(wrongAttempt).build()), "reference identity");
            assertRejected(output, binding, template.toBuilder().setRowsWritten(-1).build().toByteArray(),
                    "exact original typed receipt");
            assertRejected(output, binding, template.toBuilder().setInputBytes(-1).build().toByteArray(),
                    "usage exceeds signed control-plane bounds");
            assertRejected(output, binding, template.toBuilder().setRowsWritten(0).setInputBytes(4)
                    .build().toByteArray(), "exact original typed receipt");
            assertRejected(output, binding, reference(template, transaction.toBuilder()
                    .setSizeBytes(64 * 1024 * 1024 + 1).build()), "exact original typed receipt");
            assertRejected(output, binding, new byte[] {(byte) 0xff}, "Malformed");
            assertRejected(output, binding, new byte[64 * 1024 + 1], "metadata size limit");
        }
    }

    @Test
    void finishedEmptyWriterAndMultipleWorkersMergeIntoOneDeterministicCohort() throws Exception {
        var output = output(NativeWriteOperation.CREATE);
        var binding = binding(output);
        var empty = fragment(output, 0, 0, 0);
        assertThat(LanceCommitFragments.validate(output, List.of(empty), context(output, binding)))
                .isEqualTo(new LanceCommitFragments.RowCounts(0, 0));

        var first = fragment(output, 0, 2, 8);
        var second = fragment(output, 1, 3, 12);
        var originalFirst = first.clone();
        var originalSecond = second.clone();
        assertThat(LanceCommitFragments.validate(output, List.of(first, second), context(output, binding)))
                .isEqualTo(new LanceCommitFragments.RowCounts(5, 0));
        assertThat(LanceCommitFragments.validate(output, List.of(first, second), context(output, binding)))
                .isEqualTo(new LanceCommitFragments.RowCounts(5, 0));
        assertThat(LanceCommitFragments.validate(output, List.of(second, first), context(output, binding)))
                .isEqualTo(new LanceCommitFragments.RowCounts(5, 0));
        assertThat(first).isEqualTo(originalFirst);
        assertThat(second).isEqualTo(originalSecond);
        assertThat(LanceWriteFragment.parseFrom(first).getTransaction().getRelativeObjectKey())
                .isNotEqualTo(LanceWriteFragment.parseFrom(second).getTransaction().getRelativeObjectKey());
        assertThatThrownBy(() -> LanceCommitFragments.validate(output, List.of(first, first),
                context(output, binding))).hasMessageContaining("repeat");
        var repeatedPartition = fragmentWithPartition(output, 0, "other-task");
        assertThatThrownBy(() -> LanceCommitFragments.validate(output, List.of(first, repeatedPartition),
                context(output, binding))).hasMessageContaining("repeat");
        assertThatThrownBy(() -> LanceCommitFragments.validate(output, List.of(), context(output, binding)))
                .hasMessageContaining("bounded nonempty");
        assertThatThrownBy(() -> LanceCommitFragments.validate(output, List.of(empty),
                context(output, binding(output(NativeWriteOperation.APPEND)))))
                .hasMessageContaining("durable intent");
    }

    @Test
    void staleBaseVersionsAndModeOrAllocationDriftCannotReachCommitValidation() throws Exception {
        var append = output(NativeWriteOperation.APPEND);
        var stale = fragment(append, 0, 1, 4);
        var staleFragment = LanceWriteFragment.parseFrom(stale).toBuilder().setReadVersion(2).build();
        assertThatThrownBy(() -> LanceCommitFragments.validate(append, List.of(staleFragment.toByteArray()),
                context(append, binding(append))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fenced winner allocation");

        var table = table(3);
        var accepted = accepted(table);
        assertThatThrownBy(() -> new LanceOutputHandle(table,
                new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.APPEND, 3,
                        table.schemaFence(), "write-1", "staging/write-1", "generation-1", List.of("id")),
                "INSERT", new AcceptedSourceSnapshot(accepted.deployment(), accepted.tenant(),
                        accepted.tableId(), accepted.generation(), accepted.datasetUri(), 2,
                        accepted.manifestRelativePath(), accepted.manifestSha256(), accepted.schemaSha256(),
                        accepted.manifestSize(), accepted.namingScheme(), accepted.membershipId(),
                        accepted.acceptedOriginRevision(), accepted.exactRevisionScopeSha256())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("accepted base");
        assertThatThrownBy(() -> new LanceOutputHandle(table,
                new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.APPEND, 3,
                        table.schemaFence(), "write-1", "staging/write-1", "generation-1", List.of("id")),
                "OVERWRITE", accepted))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SQL mode");
        assertThatThrownBy(() -> new LanceOutputHandle(table,
                new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.OVERWRITE, 3,
                        table.schemaFence(), "write-1", "staging/write-1", "generation-1", List.of("id")),
                "INSERT", accepted))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SQL mode");
        assertThatThrownBy(() -> new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.APPEND, 0,
                table.schemaFence(), "write-1", "staging/write-1", "generation-1", List.of("id")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version 0");
    }

    private static LanceWriteOperation mismatched(NativeWriteOperation operation) {
        return switch (operation) {
            case CREATE -> LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND;
            case APPEND -> LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE;
            case OVERWRITE -> LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND;
            default -> throw new IllegalArgumentException(operation.name());
        };
    }

    private static byte[] reference(LanceWriteFragment template, LanceTransactionReference transaction) {
        return template.toBuilder().setTransaction(transaction).build().toByteArray();
    }

    private static void assertRejected(LanceOutputHandle output, WriteOutputBinding binding, byte[] fragment,
            String message) {
        assertThatThrownBy(() -> LanceCommitFragments.validate(output, List.of(fragment),
                context(output, binding))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(message);
    }

    private static LanceOutputHandle output(NativeWriteOperation operation) {
        long version = operation == NativeWriteOperation.CREATE ? 0 : 3;
        var table = table(version);
        var allocation = new NativeWriteAllocation(table.datasetUri(), operation, version, table.schemaFence(),
                "write-1", "staging/write-1", "generation-1", List.of("id"));
        String mode = operation == NativeWriteOperation.OVERWRITE ? "OVERWRITE" : "INSERT";
        var accepted = version == 0 ? null : accepted(table);
        var baseRevision = version == 0 ? null : new ExactObjectRevision(StorageType.S3, SCOPE,
                "records.lance/" + MANIFEST_RELATIVE, "manifest-v1", 128);
        return new LanceOutputHandle(table, allocation, mode, accepted, null, baseRevision, LIMITS);
    }

    private static LanceTableHandle table(long version) {
        return new LanceTableHandle("lake", "tenant-1", new SchemaTableName("db", "records"), TABLE_ID.toString(),
                ROOT, List.of(LanceColumn.from(new ConnectorTableMetadata.Column("id", PangrovaType.INTEGER))),
                Map.of(), SCHEMA, version, version == 0 ? 1 : 4, version == 0 ? 0 : 10);
    }

    private static AcceptedSourceSnapshot accepted(LanceTableHandle table) {
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "inc-lake", 1), "tenant-1",
                table.tableId(), 1, table.datasetUri(), table.version(), MANIFEST_RELATIVE, MANIFEST, SCHEMA,
                128, "V2", MEMBERSHIP, 1, SCOPE);
    }

    private static WriteOutputBinding binding(LanceOutputHandle output) {
        var codec = new LanceOutputHandleCodec();
        byte[] bytes = codec.serialize(output);
        var lance = LanceWriteBinding.newBuilder().setCatalog(CATALOG).setDatasetUri(output.table().datasetUri())
                .setOperation(operation(output.allocation().operation()))
                .setExpectedReadVersion(output.allocation().readVersion())
                .setWriteId(output.allocation().writeId()).setGeneration(output.allocation().generation())
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setTypeUrl(codec.typeUrl())
                        .setCodecVersion(codec.codecVersion()).setPayload(ByteString.copyFrom(bytes))
                        .setPayloadChecksum(ProtocolChecksums.sha256(bytes)));
        if (output.acceptedBase() != null) {
            lance.setBaseSnapshot(SourceSnapshotCodec.encode(output.acceptedBase(), CATALOG));
        }
        var selected = lance.build();
        if (output.nativeDatasetFileLimits().isPresent()) {
            lance.setOrdinaryFile(LanceOrdinaryFilePlan.template(output.nativeDatasetFileLimits().orElseThrow(),
                    selected, output.nativeDatasetFileBaseRevision()));
        }
        return WriteOutputBinding.newBuilder().setLance(lance).build();
    }

    private static DistributedWriteCommitContext context(LanceOutputHandle output, WriteOutputBinding binding) {
        return new DistributedWriteCommitContext("execution-1", "tenant-1", output.table().version(),
                binding.toByteArray(), "a".repeat(64), "alice", LanceWriteReceiptFixtures.receipt(), null);
    }

    private static byte[] fragment(LanceOutputHandle output, int partition, long rows, long inputBytes) {
        return fragmentBytes(output, partition, "task-" + partition, rows, inputBytes);
    }

    private static byte[] fragmentWithPartition(LanceOutputHandle output, int partition, String task) {
        return fragmentBytes(output, partition, task, 2, 8);
    }

    private static byte[] fragmentBytes(LanceOutputHandle output, int partition, String task, long rows,
            long inputBytes) {
        var attempt = attempt(partition, task);
        var digest = ProtocolChecksums.sha256(new byte[] {(byte) partition});
        String digestHex = HexFormat.of().formatHex(digest.getDigest().toByteArray());
        String relative = NativeWriteBinder.attemptPrefix(output.allocation().stagingPrefix(), attempt)
                + "/transaction-" + digestHex + ".pb";
        long size = rows == 0 ? 1 : Math.max(1, inputBytes);
        var revision = new ExactObjectRevision(StorageType.S3, SCOPE, "records.lance/" + relative,
                "version-" + partition, size);
        return LanceWriteFragment.newBuilder().setContractVersion(2).setDatasetUri(output.allocation().datasetUri())
                .setWriteId(output.allocation().writeId()).setTaskAttempt(attempt)
                .setOperation(operation(output.allocation().operation()))
                .setReadVersion(output.allocation().readVersion())
                .setSchemaFenceSha256(ByteString.copyFrom(output.allocation().schemaFenceSha256()))
                .setRowsWritten(rows).setInputBytes(inputBytes)
                .setTransaction(LanceTransactionReference.newBuilder().setRelativeObjectKey(relative)
                        .setSizeBytes(size).setSha256(digest).setTenantId("tenant-1")
                        .setWriteId(output.allocation().writeId())
                        .setGeneration(output.allocation().generation()).setTaskAttempt(attempt)
                        .setExactRevision(ObjectRevisionCodec.encode(revision)))
                .build().toByteArray();
    }

    private static TaskAttemptId attempt(int partition, String task) {
        return TaskAttemptId.newBuilder().setQueryOrJobId("execution-1").setTaskId(task).setStageId(1)
                .setPartitionId(partition).setPlanEpoch(2).setControlEpoch(3).setFencingToken(4)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("incarnation").setFencingToken(5))
                .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("domain").setIncarnationId("worker"))
                .build();
    }

    private static LanceWriteOperation operation(NativeWriteOperation operation) {
        return switch (operation) {
            case CREATE -> LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE;
            case APPEND -> LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND;
            case OVERWRITE -> LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE;
            default -> throw new IllegalArgumentException(operation.name());
        };
    }
}
