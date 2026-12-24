package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Hydrated;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ObjectRequirement;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.SelectedMembers;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LanceOssTensorSnapshotAdmission;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceOssTensorSnapshotAdmissionTest {
    @Test
    void twoExactOriginalPartitionsShareOneReadLeaseAndAggregateGrant() throws Exception {
        var task = original();
        var selected = LanceOssSelectedPartitionContract.requireTensorStage(task);
        assertThat(selected.datasetUri()).isEqualTo("oss://bucket/db/t");
        assertThat(TaskRequest.parseFrom(task.toByteArray())).isEqualTo(task);
        assertThat(CanonicalTaskAdmissionSeals.digest(task))
                .isNotEqualTo(CanonicalTaskAdmissionSeals.digest(task.toBuilder().clearLanceOssTensorSnapshot().build()));
        var shuffle = task.toBuilder();
        shuffle.getExecutionOptionsBuilder().setDirectResultOutput(false).getShuffleBuilder().setPartitionCount(2);
        assertThatThrownBy(() -> LanceOssSelectedPartitionContract.requireTensorStage(shuffle.build()))
                .isInstanceOf(IllegalArgumentException.class);
        var zero = task.toBuilder().clearSplits();
        zero.getLanceOssTensorSnapshotBuilder()
                .setSelectedSplitRosterSha256(LanceOssSelectedPartitionContract.roster(zero.getSplitsList()));
        var oversized = task.toBuilder();
        while (oversized.getSplitsCount() <= 128) {
            oversized.addSplits(task.getSplits(0));
        }
        oversized.getLanceOssTensorSnapshotBuilder()
                .setSelectedSplitRosterSha256(LanceOssSelectedPartitionContract.roster(oversized.getSplitsList()));
        var injected = task.toBuilder().addWorkerLocalStorageBindings(
                org.pangrova.protocol.v2.ObjectStoreExecutionBinding.getDefaultInstance());
        assertThatThrownBy(() -> LanceOssSelectedPartitionContract.requirePage(task))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceOssSelectedPartitionContract.requireStableTarget(task))
                .isInstanceOf(IllegalArgumentException.class);
        var duplicate = task.toBuilder().setSplits(1, task.getSplits(0));
        duplicate.getLanceOssTensorSnapshotBuilder()
                .setSelectedSplitRosterSha256(LanceOssSelectedPartitionContract.roster(duplicate.getSplitsList()));
        var firstOnly = task.toBuilder().removeSplits(1); // stale original roster
        var exact = task.toBuilder();
        exact.getResourceGrantBuilder().setObjectStoreReadBytes(25);
        assertThat(SourceSnapshotCodec.encode(LanceOssSelectedPartitionContract.requireTensorStage(exact.build()),
                task.getSplits(0).getCatalog())).isEqualTo(SourceSnapshotCodec.encode(selected, task.getSplits(0).getCatalog()));
        var low = task.toBuilder();
        low.getResourceGrantBuilder().setObjectStoreReadBytes(23);
        var wrong = task.toBuilder();
        wrong.getLanceOssTensorSnapshotBuilder().setReadLeaseId("other");
        var wrongOwner = task.toBuilder();
        wrongOwner.getLanceOssTensorSnapshotBuilder().setDatasetPinOwner(SnapshotPinOwner.forBlobRead("other").id());
        for (var bad : List.of(duplicate, firstOnly, low, wrong, wrongOwner, zero, oversized, injected,
                task.toBuilder().setTaskKind(TaskKind.TASK_KIND_WRITE), task.toBuilder().clearLanceOssTensorSnapshot())) {
            assertThatThrownBy(() -> LanceOssSelectedPartitionContract.requireTensorStage(bad.build()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static TaskRequest original() throws Exception {
        String route = Sha256Digests.sha256Hex("route");
        String root = "oss://bucket/db/t";
        String intent = Sha256Digests.sha256Hex("intent");
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        var deployment = new SourceCatalogDeployment("lake", "catalog-incarnation", 2);
        var snapshot = new AcceptedSourceSnapshot(deployment, "tenant", "table", 1, root, 3,
                manifestPath, digest("manifest"), digest("schema"), 8, "V2", intent, 2, route);
        var publication = SourceRetentionIdentity.from(snapshot);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setConnectorProvider("lance").setCatalogIncarnationId("catalog-incarnation")
                .setCatalogRevision(2).setConfigurationFingerprint(ProtocolChecksums.sha256(digest("catalog"))).build();
        var reference = SourceSnapshotCodec.encode(snapshot, catalog);
        var scope = new CatalogObjectMembership.Scope(route, root);
        var manifest = receipt(scope, manifestPath, "manifest-v1", "manifest");
        var first = receipt(scope, "data/part-a.lance", "part-v1", "part");
        var second = receipt(scope, "data/part-b.lance", "part-v2", "other");
        var complete = CatalogObjectMembership.verifyExact(scope,
                List.of(new Required(first.uri(), 4), new Required(second.uri(), 5)).iterator(),
                List.of(first, second).iterator()).digest(scope);
        var closure = new AcceptedSourceClosure(publication, manifest, 2, complete);
        var task = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ);
        for (var member : List.of(first, second)) {
            long partitionId = task.getSplitsCount() + 7L;
            var partition = ScanPartitionDetail.newBuilder().setAcceptedSnapshot(reference)
                    .setPartitionId(partitionId).setPhysicalRows(2).setManifestSha256(reference.getManifestSha256())
                    .setPhysicalSchemaSha256(reference.getPhysicalSchemaSha256()).build();
            String relative = member.uri().substring(root.length() + 1);
            long size = member.revision().sizeBytes();
            var requirements = new Requirements(publication, partitionId, 2,
                    List.of(new ObjectRequirement(relative, size)));
            var selected = CatalogObjectMembership.verifyExact(scope,
                    List.of(new Required(member.uri(), size)).iterator(), List.of(member).iterator()).digest(scope);
            var hydrated = new Hydrated(snapshot, requirements, new SelectedMembers(closure, List.of(member), selected));
            var bound = NativeDatasetReadPlanCodec.freezeProjection(
                    NativeDatasetReadReceiptCodec.bind(partition, hydrated), List.of("key"));
            String object = "table:3:" + partitionId;
            task.addSplits(DataSplit.newBuilder().setConnectorId("lance").setSourceId("lake.data.table")
                    .setSourceSnapshot("3").setDataObjectId(object).setOpaqueLocation(root).setCatalog(catalog)
                    .setSplitId(DataSplitProtoCodec.stableSplitId("lance", "lake.data.table", "3", object, root, 0, 0))
                    .setFileDetail(FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                            .setScanPartition(bound)));
        }
        var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("key")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder()
                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(io.substrait.proto.Type.newBuilder().setBinary(
                                io.substrait.proto.Type.Binary.newBuilder()
                                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE))));
        var read = io.substrait.proto.ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                        .addAllNames(List.of("lake", "data", "table")));
        var plan = io.substrait.proto.Plan.newBuilder()
                .setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                .addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(io.substrait.proto.RelRoot.newBuilder()
                        .setInput(io.substrait.proto.Rel.newBuilder().setRead(read)).addNames("key"))).build();
        task.setSubstraitPlan(plan.toByteString());
        task.getAttemptBuilder().setQueryOrJobId("read");
        task.getSecurityBuilder().setTenantId("tenant");
        task.getExecutionOptionsBuilder().setDirectResultOutput(true);
        task.getResourceGrantBuilder().setObjectStoreReadBytes(25).setNativeMemoryBytes(65536);
        task.setLanceOssTensorSnapshot(LanceOssTensorSnapshotAdmission.newBuilder()
                .setDatasetManifestSha256(ByteString.copyFrom(digest("dataset")))
                .setDatasetPinOwner(SnapshotPinOwner.forTrainingDataset(intent).id()).setReadLeaseId("read")
                .setTensorAcceptanceSha256(ByteString.copyFrom(digest("tensor"))).setSourceId("lake.data.table")
                .setSelectedSplitRosterSha256(LanceOssSelectedPartitionContract.roster(task.getSplitsList())));
        return task.build();
    }

    private static byte[] digest(String value) {
        return HexFormat.of().parseHex(Sha256Digests.sha256Hex(value));
    }

    private static ExactReceipt receipt(CatalogObjectMembership.Scope scope, String relative, String version,
            String contents) {
        var revision = new ExactObjectRevision(StorageType.OSS, scope.namespaceId(), "db/t/" + relative,
                version, contents.getBytes(StandardCharsets.UTF_8).length);
        return new ExactReceipt(scope.tableRoot() + "/" + relative, revision, Sha256Digests.sha256Hex(contents));
    }
}
