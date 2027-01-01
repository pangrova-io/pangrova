package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.Plan;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.TaskSubmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationTaskContractTest {
    @Test
    void exactSourceAndPrivateOutputHaveTheirOwnSignedPurpose() throws Exception {
        var task = task();
        var approval = approval(task);
        assertThat(MaterializationTaskContract.isPrivateOutput(task)).isTrue();
        var selected = MaterializationTaskContract.selected(task, approval);
        assertThat(selected.tableUuid()).isEqualTo(new UUID(31, 41));
        assertThat(selected.baseSnapshot()).isEqualTo(-1);
        assertThat(MaterializationTaskContract.require(task, approval))
                .isEqualTo(CanonicalTaskAdmissionSeals.create(task));
        var body = SubmitTaskRequest.from(task).encode(approval);
        assertThat(SubmitTaskRequest.decode(body).taskApproval()).isEqualTo(approval);
        var issued = TaskSubmission.parseFrom(body);
        assertThat(issued.getMaterializationApproval()).isEqualTo(approval);
        assertThatThrownBy(() -> IcebergWriteTaskContract.require(task, approval))
                .isInstanceOf(IllegalArgumentException.class);
        for (var invalid : List.of(issued.toBuilder().setIcebergWriteApproval(SubmitTaskRequest.ICEBERG_WRITE_PREFIX),
                issued.toBuilder().clearMaterializationApproval().setTableFreeApproval(approval),
                issued.toBuilder().clearMaterializationApproval().setIcebergReadApproval(approval))) {
            assertThatThrownBy(() -> SubmitTaskRequest.decode(invalid.build().toByteArray()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void missingReadGrantOrInjectedLocalAuthorityCannotBeAdmitted() throws Exception {
        var task = task();
        var approval = approval(task);
        var unfunded = task.toBuilder();
        unfunded.getResourceGrantBuilder().clearObjectStoreReadBytes();
        var local = task.toBuilder();
        local.addWorkerLocalStorageBindingsBuilder().getQualifiedMaterializationReadBuilder()
                .setTaskSha256(ProtocolChecksums.sha256(task.toByteString()).getDigest());
        for (var invalid : List.of(unfunded.build(), local.build())) {
            assertThatThrownBy(() -> MaterializationTaskContract.require(invalid, approval))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void cannotSubstituteTheSourcePlanTargetOrReceipt() throws Exception {
        var task = task();
        var approval = approval(task);
        var output = task.toBuilder();
        output.getExecutionOptionsBuilder().getWriteBuilder().setTargetTable("warehouse.raw.events");
        var principal = task.toBuilder();
        principal.getSecurityBuilder().setPrincipal("other");
        var handle = task.toBuilder();
        var payload = ByteString.copyFromUtf8("new-handle");
        handle.getExecutionOptionsBuilder().getWriteBuilder().getOutputBindingBuilder().getConnectorBuilder()
                .getOutputHandleBuilder().setPayload(payload).setPayloadChecksum(ProtocolChecksums.sha256(payload));
        for (var changed : List.of(output.build(), principal.build(), task.toBuilder().clearSplits().build(),
                handle.build(), task.toBuilder().setSplits(0, IcebergReadTaskContractTest.split("other")).build(),
                IcebergWriteTaskContractTest.task(2))) {
            assertThatThrownBy(() -> MaterializationTaskContract.require(changed, approval))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (int end : List.of(4, 65, 124, 180, 225, 250)) {
            assertThatThrownBy(() -> MaterializationTaskContract.require(task, approval.substring(0, end)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void positiveDependencyClosureHasAnIndependentPinnedPurposeEvenWithoutFiles() throws Exception {
        var original = task();
        String upstream = MaterializationTaskContract.candidate("upstream");
        var names = List.of("warehouse", "__pangrova_materializations", upstream);
        var plan = Plan.parseFrom(original.getSubstraitPlan()).toBuilder();
        plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getReadBuilder().getNamedTableBuilder()
                .clearNames().addAllNames(names);
        var bytes = plan.build().toByteString();
        var writer = original.toBuilder().setSubstraitPlan(bytes).setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes));
        var split = original.getSplits(0);
        var uri = split.getOpaqueLocation();
        var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", String.join(".", names), split.getSourceSnapshot(), uri, uri, 0, split.getLength(),
                java.util.Map.of(), split.getFileDetail()));
        writer.setSplits(0, ExactSourceReadContract.attachIceberg(raw.toBuilder().setCatalog(split.getCatalog()).build(),
                ExactSourceReadContract.require(split), split.getIcebergExactTableRoot()));
        var full = writer.build();
        assertThat(MaterializationReaderTaskContract.isCandidate(full)).isFalse();
        var ordinary = full.toBuilder();
        ordinary.getExecutionOptionsBuilder().getWriteBuilder().setTargetTable("warehouse.public.out");
        assertThat(MaterializationReaderTaskContract.isCandidate(ordinary.build())).isTrue();
        assertThat(MaterializationReaderTaskContract.isCandidate(full.toBuilder()
                .setTaskKind(org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ).build())).isTrue();
        var empty = writer.clearSplits().build();
        var prefix = MaterializationTaskContract.dependencyPrefix(empty, 47);
        assertThat(MaterializationTaskContract.dependencySnapshot(empty, prefix)).isEqualTo(47);
        for (var task : List.of(full, empty)) {
            var signed = approval(task, upstream);
            assertThat(MaterializationTaskContract.dependencyInput(task, signed).pinRevision()).isEqualTo(8);
            assertThat(MaterializationTaskContract.require(task, signed)).isEqualTo(CanonicalTaskAdmissionSeals.create(task));
            var submitted = SubmitTaskRequest.decode(SubmitTaskRequest.from(task).encode(signed));
            assertThat(submitted.taskApproval()).isEqualTo(signed);
            assertThat(submitted.taskRequest()).isEqualTo(task);
        }
        assertThatThrownBy(() -> MaterializationTaskContract.require(full, approval(empty, upstream)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MaterializationTaskContract.require(empty, approval(full, upstream)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(java.util.HexFormat.of().formatHex(MaterializationTaskContract.emptyDependencyRoster(empty, prefix).toByteArray()))
                .isEqualTo("cf913fd3f2c1a49367b0a5f6b62fc2a9d1c08aafa7d2c7e74dc20b7da7c002eb");
        assertThatThrownBy(() -> MaterializationTaskContract.dependencyPrefix(empty, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MaterializationTaskContract.dependencySnapshot(full, prefix)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MaterializationTaskContract.dependencyPrefix(original.toBuilder().clearSplits().build(), 47))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MaterializationTaskContract.dependencySnapshot(empty, MaterializationEmptyTaskContract.prefix(empty)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static TaskRequest task() throws IOException {
        var original = IcebergWriteTaskContractTest.task(33);
        var split = IcebergReadTaskContractTest.split("file-3");
        var plan = Plan.parseFrom(original.getSubstraitPlan()).toBuilder();
        var root = plan.getRelationsBuilder(0).getRootBuilder().addNames("id");
        root.getInputBuilder().getReadBuilder().clearVirtualTable().getNamedTableBuilder()
                .addAllNames(List.of("warehouse", "raw", "events"));
        var bytes = plan.build().toByteString();
        var task = original.toBuilder().setSubstraitPlan(bytes)
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes)).addSplits(split);
        task.getResourceGrantBuilder().setObjectStoreReadBytes(1_048_576).setObjectStoreWriteBytes(1_048_576);
        task.getExecutionOptionsBuilder().getWriteBuilder().setTargetTable("warehouse.__pangrova_materializations."
                + MaterializationTaskContract.candidate(original.getAttempt().getQueryOrJobId()))
                .getOutputBindingBuilder().getConnectorBuilder().setCatalog(split.getCatalog());
        return task.build();
    }

    private static ByteString approval(TaskRequest task) throws IOException {
        return approval(task, null);
    }

    private static ByteString approval(TaskRequest task, String upstream) throws IOException {
        var data = new ByteArrayOutputStream();
        var out = new DataOutputStream(data);
        if (upstream == null) {
            MaterializationTaskContract.prefix(task).writeTo(out);
        } else {
            long snapshot = task.getSplitsCount() == 0 ? 47 : task.getSplits(0).getFileDetail().getIceberg().getSnapshotId();
            MaterializationTaskContract.dependencyPrefix(task, snapshot).writeTo(out);
        }
        for (long number : new long[] {2, 1, 11, 21, 3}) out.writeLong(number);
        var digest = ProtocolChecksums.sha256(new byte[32]).getDigest();
        digest.writeTo(out);
        digest.writeTo(out);
        for (var text : List.of("warehouse", "iceberg-inc", upstream == null ? "raw" : "__pangrova_materializations",
                upstream == null ? "events" : upstream)) text(out, text);
        out.writeLong(31);
        out.writeLong(41);
        digest.writeTo(out);
        ProtocolChecksums.sha256(task.getExecutionOptions().getWrite().getOutputBinding()
                .toByteString()).getDigest().writeTo(out);
        digest.writeTo(out);
        if (upstream != null) {
            digest.writeTo(out);
            out.writeLong(8);
            out.writeLong(7);
            digest.writeTo(out);
        }
        text(out, task.getSecurity().getTenantId());
        text(out, task.getSecurity().getPrincipal());
        digest.writeTo(out);
        text(out, "issuer-tail");
        return ByteString.copyFrom(data.toByteArray());
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }
}
