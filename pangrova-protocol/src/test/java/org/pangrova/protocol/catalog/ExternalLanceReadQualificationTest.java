package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceExternalManifestObservationResult;
import org.pangrova.protocol.v2.LanceExternalReadDeclaration;
import org.pangrova.protocol.v2.LanceExternalReadField;
import org.pangrova.protocol.http.TaskSubmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExternalLanceReadQualificationTest {
    private static final String ROOT = "oss://external-lance/registered";
    private static final String DATASET = ROOT + "/events.lance";
    private static final String MANIFEST = "_versions/1.manifest";
    private static final String DATA = "data/events.lance";

    @Test
    void readBindsTheExactOriginalExternalMembershipAndNeverAManagedWrite() throws Exception {
        var catalog = CatalogExecutionBinding.newBuilder().setConnectorProvider("lance").setCatalogName("lake")
                .setCatalogIncarnationId("instance").setCatalogRevision(1).build();
        var worker = worker();
        var inventory = inventory(catalog);
        var report = new ExternalLanceReadQualification.Report(inventory,
                worker.admissionDomainId(), worker.incarnationId());
        byte[] bytes = JsonMapperFactory.shared().writeValueAsBytes(report);
        var digest = Sha256Digests.sha256Hex(bytes);
        var qualification = ExternalLanceReadQualification.decode(bytes,
                Set.of("LANCE:EXTERNAL_V241_READ_V1:" + digest),
                digest, Sha256Digests.sha256Hex("native"));
        assertThatThrownBy(() -> ExternalLanceReadQualification.decode(bytes, Set.of("OSS"), digest,
                Sha256Digests.sha256Hex("native"))).isInstanceOf(IllegalArgumentException.class);

        var split = ExternalLanceReadQualification.project(qualification.split(catalog), plan().toByteString());
        assertThat(split.getFileDetail().getScanPartition().hasAcceptedSnapshot()).isFalse();
        assertThat(LanceOssSelectedPartitionContract.isCandidate(split)).isFalse();
        var request = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ).addSplits(split)
                .setSubstraitPlan(plan().toByteString());
        request.getAttemptBuilder().setWorkerExecutionIdentity(worker.toProto());
        request.getResourceGrantBuilder().setNativeMemoryBytes(1024).setObjectStoreReadBytes(96);
        request.getSecurityBuilder().setTenantId("tenant").setPrincipal("reader");
        var admitted = request.build();
        assertThat(qualification.requireTask(admitted, worker)).isEqualTo(split);
        assertThatThrownBy(() -> qualification.requireTask(admitted, worker()))
                .isInstanceOf(IllegalArgumentException.class);

        var tenant = admitted.toBuilder();
        tenant.getSecurityBuilder().setTenantId("other");
        reject(qualification, worker, tenant);
        var budget = admitted.toBuilder();
        budget.getResourceGrantBuilder().setObjectStoreReadBytes(95);
        reject(qualification, worker, budget);
        var write = admitted.toBuilder();
        write.getResourceGrantBuilder().setObjectStoreWriteBytes(1);
        reject(qualification, worker, write);
        var duplicated = admitted.toBuilder().addSplits(split);
        reject(qualification, worker, duplicated);
        var mixed = admitted.toBuilder();
        mixed.getSplitsBuilder(0).getFileDetailBuilder().getScanPartitionBuilder()
                .getAcceptedSnapshotBuilder().setVersion(1);
        reject(qualification, worker, mixed);
        var changed = admitted.toBuilder();
        changed.getSplitsBuilder(0).getFileDetailBuilder().getScanPartitionBuilder()
                .getExactReadReceiptsBuilder().getObjectsBuilder(0).getRevisionBuilder().setVersionId("other");
        reject(qualification, worker, changed);
        var projected = admitted.toBuilder();
        projected.getSplitsBuilder(0).getFileDetailBuilder().getScanPartitionBuilder()
                .getExactReadReceiptsBuilder().setPhysicalProjection(0, "unselected");
        reject(qualification, worker, projected);
    }

    private static void reject(ExternalLanceReadQualification proof, WorkerExecutionIdentity worker,
            TaskRequest.Builder request) {
        assertThatThrownBy(() -> proof.requireTask(request.build(), worker))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static WorkerExecutionIdentity worker() {
        return new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
    }

    @Test
    void approvalCannotSwitchBetweenPlainManagedAndRegisteredReads() throws Exception {
        var catalog = CatalogExecutionBinding.newBuilder().setConnectorProvider("lance").setCatalogName("lake")
                .setCatalogIncarnationId("instance").setCatalogRevision(1).build();
        var id = java.util.UUID.randomUUID();
        var role = new ExternalLanceReadQualification(inventory(catalog, id.toString()), worker(),
                Sha256Digests.sha256Hex("closure"), Sha256Digests.sha256Hex("native"));
        var split = ExternalLanceReadQualification.project(role.split(catalog), plan().toByteString());
        var input = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ).addSplits(split)
                .setSubstraitPlan(plan().toByteString());
        input.getResourceGrantBuilder().setNativeMemoryBytes(1024).setObjectStoreReadBytes(96);
        input.getSecurityBuilder().setTenantId("tenant").setPrincipal("reader");
        var task = input.build();
        var prefix = ExternalLanceReadQualification.approvalPrefix(task);
        assertThat(prefix.startsWith(SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX)).isTrue();
        var selected = prefix.substring(prefix.size() - 16).asReadOnlyByteBuffer();
        assertThat(new java.util.UUID(selected.getLong(), selected.getLong())).isEqualTo(id);
        var approval = prefix.concat(ByteString.copyFromUtf8("detached"));
        var encoded = SubmitTaskRequest.from(task).encode(approval);
        var original = TaskSubmission.parseFrom(encoded);
        assertThat(original.getExternalLanceReadApproval()).isEqualTo(approval);
        assertThat(SubmitTaskRequest.decode(encoded).taskApproval()).isEqualTo(approval);
        for (var invalid : List.of(
                original.toBuilder().setIcebergReadApproval(SubmitTaskRequest.ICEBERG_READ_PREFIX),
                original.toBuilder().setQualityReadApproval(SubmitTaskRequest.QUALITY_READ_PREFIX),
                original.toBuilder().setIcebergWriteApproval(SubmitTaskRequest.ICEBERG_WRITE_PREFIX),
                original.toBuilder().setTableFreeApproval(ByteString.copyFromUtf8("plain")),
                original.toBuilder().clearExternalLanceReadApproval().setTableFreeApproval(approval),
                original.toBuilder().setExternalLanceReadApproval(SubmitTaskRequest.QUALITY_READ_PREFIX),
                original.toBuilder().setTask(task.toBuilder().clearSplits()))) {
            assertThatThrownBy(() -> SubmitTaskRequest.decode(invalid.build().toByteArray()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> ExternalLanceReadQualification.requireApproval(task, approval))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static ExternalLanceReadQualification.Inventory inventory(CatalogExecutionBinding catalog) {
        return inventory(catalog, "registered");
    }

    private static ExternalLanceReadQualification.Inventory inventory(CatalogExecutionBinding catalog, String id) {
        String scope = Sha256Digests.sha256Hex("scope");
        var manifest = NativeDatasetReadReceiptCodec.checksum(Sha256Digests.sha256Hex("manifest"));
        var schema = NativeDatasetReadReceiptCodec.checksum(Sha256Digests.sha256Hex("schema"));
        var observed = LanceExternalManifestObservationResult.newBuilder().setVersion(1).setRowCount(1)
                .setManifestRelativePath(MANIFEST).setManifestSha256(manifest).setPhysicalSchemaSha256(schema)
                .addRequiredRelativePaths(MANIFEST).addRequiredRelativePaths(DATA)
                .setReadDeclaration(LanceExternalReadDeclaration.newBuilder().setDataRelativePath(DATA)
                        .addFields(LanceExternalReadField.newBuilder().setName("id").setSqlType("BIGINT"))).build();
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "events"));
        var row = new ExternalSourceRegistration(key, id, DATASET, 1,
                schema.getDigest().toByteArray(), manifest.getDigest().toByteArray(), observed.toByteArray(), 1);
        return new ExternalLanceReadQualification.Inventory(new SourceCatalogDeployment("lake", "instance", 1),
                Sha256Digests.sha256Hex(catalog.toByteArray()), ROOT, row, Sha256Digests.sha256Hex("evidence"),
                List.of(new Receipt(scope, DATASET + "/" + MANIFEST, "v1", 32, Sha256Digests.sha256Hex("manifest")),
                        new Receipt(scope, DATASET + "/" + DATA, "v2", 64, Sha256Digests.sha256Hex("data"))));
    }

    private static Plan plan() {
        var id = Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED));
        var schema = NamedStruct.newBuilder().addNames("id").setStruct(Type.Struct.newBuilder().addTypes(id));
        var read = ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "db", "events")));
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build()).addRelations(
                PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(Rel.newBuilder().setRead(read))
                        .addNames("id"))).build();
    }
}
