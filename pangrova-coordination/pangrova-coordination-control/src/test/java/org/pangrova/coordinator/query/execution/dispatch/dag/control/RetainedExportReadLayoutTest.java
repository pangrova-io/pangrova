package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import com.google.protobuf.ByteString;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.graph.GenerationStageGraph.StagePlan;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedExportReadLayoutTest {
    private static final String SOURCE = "lake.raw.items";
    private static final Instant NOW = Instant.parse("2026-12-10T00:00:00Z");

    @Test
    void actualExportSinkKeepsItsPhysicalReadSchemaRatherThanOutputAlias() throws Exception {
        var relational = input();
        var plan = TabularExportPlanBuilder.build(relational.toByteArray());
        var binding = binding(plan);
        var split = split(1);
        var projection = NativeDatasetReadPlanCodec.physicalExportProjection(
                Plan.parseFrom(plan.planBytes()), List.of(binding));
        assertThat(projection.requireSplit(split)).containsExactly("id", "predicate");
        var frozen = new BoundExecutionPlan(plan.planBytes(), List.of(binding));
        var stage = StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION, plan.planBytes(),
                GenerationStageTemplateCodec.freeze(frozen, List.of()), List.of(SOURCE), List.of("display"), true);
        RetainedExportReadLayout.freeze(stage, stage.planBytes()).requireLocalSplits(List.of(split, split(2)));
        assertThat(stage.planBytes()).isEqualTo(plan.planBytes());
    }

    @Test
    void oneCurrentLifecycleObservationServesAllOrdinarySourcesInTheClaimedWindow() {
        var observed = new ArrayList<GenerationJob>();
        var preparation = new DurableSourceReadPreparation(observed::add, Clock.fixed(NOW, ZoneOffset.UTC),
                (job, candidates) -> { throw new AssertionError("Ordinary local source needs no receipts"); });
        var job = job();
        var first = request(split(1));
        var second = request(split(2));
        byte[] originalFirst = first.canonicalBytes();
        byte[] originalSecond = second.canonicalBytes();
        preparation.revalidate(job, List.of(first, second));
        assertThat(observed).containsExactly(job);
        assertThat(first.canonicalBytes()).isEqualTo(originalFirst);
        assertThat(second.canonicalBytes()).isEqualTo(originalSecond);
        // Restored winners/no new local reads do not repeat connector observation.
        preparation.revalidate(job, List.of());
        preparation.revalidate(job, List.of(SubmitTaskRequest.from(TaskRequest.newBuilder()
                .setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT).setDeadlineEpochMs(NOW.plusSeconds(10).toEpochMilli())
                .build())));
        assertThat(observed).containsExactly(job);
    }

    /**
     * A retained cohort whose plan cannot be read is an evidence gap that a later pass can resolve,
     * unlike the structural absence of an exact-read Native reader. Keeping the two apart is what
     * stops the durable dispatcher from cancelling a recoverable job or retrying a hopeless one.
     */
    @Test
    void retainedCohortWithoutItsSourceProjectionStaysDeferredNotTerminal() {
        var observed = new ArrayList<GenerationJob>();
        var preparation = new DurableSourceReadPreparation(observed::add, Clock.fixed(NOW, ZoneOffset.UTC),
                (ignoredJob, ignoredCandidates) -> {
                    throw new AssertionError("Unreadable projection must not open remote receipt metadata");
                });
        var brokenPlan = SubmitTaskRequest.from(TaskRequest.newBuilder()
                .setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT)
                .setDeadlineEpochMs(NOW.plusSeconds(10).toEpochMilli())
                .setSubstraitPlan(ByteString.copyFrom(new byte[] {(byte) 0xFF, (byte) 0xFF}))
                .addSplits(exactScopeSplit(1)).build());

        assertThatThrownBy(() -> preparation.revalidate(job(), List.of(brokenPlan)))
                .isInstanceOf(GenerationSourceUnqualifiedException.class)
                .hasMessage("Retained export lacks its exact source projection");
        assertThat(observed).containsExactly(job());
    }

    private static DataSplit exactScopeSplit(int partition) {
        return DataSplit.newBuilder().setConnectorId("lance").setSourceId(SOURCE).setSourceSnapshot("1")
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake"))
                .setFileDetail(FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                        .setScanPartition(ScanPartitionDetail.newBuilder().setPartitionId(partition)
                                .setAcceptedSnapshot(AcceptedSourceSnapshotRef.newBuilder().setVersion(1)
                                        .setExactRevisionScopeSha256(ByteString.copyFromUtf8("a".repeat(32))))))
                .build();
    }

    private static Plan input() {
        var i64 = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED));
        var schema = NamedStruct.newBuilder().addAllNames(List.of("id", "predicate"))
                .setStruct(Type.Struct.newBuilder().addTypes(i64).addTypes(i64));
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "raw", "items"))));
        var project = Rel.newBuilder().setProject(ProjectRel.newBuilder().setInput(read)
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addOutputMapping(0))));
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build()).addRelations(PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().setInput(project).addNames("display"))).build();
    }

    private static OperatorBinding binding(org.pangrova.planner.generation.GenerationPlan plan) {
        return OperatorBinding.newBuilder().setPlanNodeId(plan.planNodeId()).setCapability(plan.capability())
                .setOutputArtifact(ArtifactWriteBinding.newBuilder().setFormat(plan.format())
                        .setArtifactType(GenerationOutputTypeIds.TABULAR_EXPORT)
                        .setTabularOutputSchema(org.pangrova.protocol.substrait.SubstraitRelationLayout.rootSchema(
                                input().getRelations(0).getRoot()))
                        .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT)
                        .setWorkKind(ArtifactWorkKind.ARTIFACT_WORK_KIND_RELATIONAL_PARTITION)).build();
    }

    private static DataSplit split(int partition) {
        return DataSplit.newBuilder().setConnectorId("lance").setSourceId(SOURCE).setSourceSnapshot("1")
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake"))
                .setFileDetail(FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                        .setScanPartition(ScanPartitionDetail.newBuilder().setPartitionId(partition)
                                .setAcceptedSnapshot(AcceptedSourceSnapshotRef.newBuilder().setVersion(1)))).build();
    }

    private static SubmitTaskRequest request(DataSplit split) {
        return SubmitTaskRequest.from(TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT)
                .setDeadlineEpochMs(NOW.plusSeconds(10).toEpochMilli()).addSplits(split).build());
    }

    @Test
    void typedExportRequiresExactSignedInventoryEvenForOrdinaryLocalSplits() {
        var inventory = org.pangrova.protocol.v2.CapabilityInventory.newBuilder()
                .setNativeEngineVersion("actual-test-worker").build();
        String sha = org.pangrova.common.crypto.Sha256Digests.sha256Hex(inventory.toByteArray());
        var preparation = new DurableSourceReadPreparation(ignored -> {}, Clock.fixed(NOW, ZoneOffset.UTC),
                (job, candidates) -> List.of(), job -> java.util.Optional.of(sha));
        var typed = new GenerationJob("tenant", "job", "training-dataset/test", GenerationOutputTypeIds.TABULAR_EXPORT,
                "generation", SOURCE, "1", GenerationExecutionKind.EXPORT,
                GenerationDependencySet.sourceSnapshotsWithTypedOutputSchema(
                        java.util.Map.of(SOURCE, "1"), "a".repeat(64), "c".repeat(64)),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "s3://bucket/exports", "format", 1, 0,
                "b".repeat(64), "writer", "", "job", 2, 0, GenerationJobState.RUNNING, 0, NOW, NOW, NOW);
        var request = request(split(1));
        assertThat(preparation.requiresRetainedReader(request)).isFalse();
        assertThat(preparation.workerSupport(typed, request).test(inventory)).isTrue();
        assertThat(preparation.workerSupport(typed, request).test(inventory.toBuilder()
                .setNativeEngineVersion("different").build())).isFalse();
        var unavailable = new DurableSourceReadPreparation(ignored -> {}, Clock.fixed(NOW, ZoneOffset.UTC),
                (job, candidates) -> List.of());
        assertThatThrownBy(() -> unavailable.workerSupport(typed, request))
                .hasMessageContaining("same-release Native owner");
        assertThat(unavailable.workerSupport(job(), request).test(inventory)).isTrue();
    }

    @Test
    void typedOssPlacementRejectsSameInventoryWorkerOutsideSignedCohort() {
        var inventory = org.pangrova.protocol.v2.CapabilityInventory.newBuilder()
                .setNativeEngineVersion("actual-test-worker").build();
        String sha = org.pangrova.common.crypto.Sha256Digests.sha256Hex(inventory.toByteArray());
        var preparation = new DurableSourceReadPreparation(ignored -> {}, Clock.fixed(NOW, ZoneOffset.UTC),
                (job, candidates) -> List.of(), job -> java.util.Optional.of(sha),
                job -> java.util.Optional.empty(), job -> java.util.Set.of("worker-1"));
        var oss = org.pangrova.protocol.v2.ArtifactWriteBinding.newBuilder().setArtifactType("TABULAR_EXPORT")
                .setStorageAuthority(org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder()
                        .setExactRevisionProvider(org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                        .setRootUri("oss://target/exports"))
                .addTabularOutputLogicalTypes(org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder()
                        .setColumnIndex(0).setLogicalType(org.pangrova.protocol.type.VectorLogicalType.create(3))).build();
        var issued = request(split(1)).taskRequest().toBuilder()
                .addOperatorBindings(org.pangrova.protocol.v2.OperatorBinding.newBuilder().setOutputArtifact(oss)).build();
        var one = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active("worker-1", "localhost", 1, 2);
        var other = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active("worker-2", "localhost", 1, 2);
        var placement = preparation.typedOssWorkerSupport(job(), issued);
        assertThat(placement.test(one)).isTrue();
        assertThat(placement.test(other)).isFalse();
        var unavailable = new DurableSourceReadPreparation(ignored -> {}, Clock.fixed(NOW, ZoneOffset.UTC),
                (job, candidates) -> List.of());
        assertThatThrownBy(() -> unavailable.typedOssWorkerSupport(job(), issued))
                .hasMessageContaining("independently enrolled Worker cohort").isInstanceOf(RuntimeException.class);
        assertThat(unavailable.typedOssWorkerSupport(job(), request(split(1)).taskRequest()).test(other)).isTrue();
    }

    @Test
    void managedIcebergOssPhysicalVectorBindsExactSourceAndSeparateSignedS3Output() {
        String root = "oss://source/warehouse/items";
        long bytes = 200;
        var sourceCatalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogRevision(1).setCatalogIncarnationId("source-deployment").setConnectorProvider("iceberg")
                .setConfigurationFingerprint(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[32]));
        var blank = org.pangrova.protocol.source.DataSplitProtoCodec.buildFileSplit(
                new org.pangrova.protocol.source.DataSplitProtoCodec.FileSplitInput(
                        "iceberg", SOURCE, "1", root + "/data.parquet", root + "/data.parquet", 0, bytes,
                        java.util.Map.of(), FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                .setIceberg(org.pangrova.protocol.v2.IcebergSplitDetail.newBuilder()
                                        .setSnapshotId(1).setDataFileSizeBytes(bytes).setReadMode(
                                                org.pangrova.protocol.v2.IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT))
                                .build())).toBuilder().setCatalog(sourceCatalog).build();
        var revision = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.OSS,
                "b".repeat(64), "warehouse/items/data.parquet", "original-version", bytes);
        var exact = org.pangrova.protocol.source.ExactSourceReadContract.attachIceberg(blank, revision, root);
        var vector = org.pangrova.protocol.type.VectorLogicalType.create(3);
        var logical = org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder().setColumnIndex(0)
                .setLogicalType(vector).build();
        var schema = NamedStruct.newBuilder().addNames("embedding")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(vector.getSubstraitType())).build();
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "raw", "items"))));
        var input = Plan.newBuilder().setVersion(SubstraitProtocolVersion.build()).addRelations(
                PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(read).addNames("embedding"))).build();
        var plan = TabularExportPlanBuilder.build(input.toByteArray(), List.of(logical));
        var target = org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder()
                .setCatalog(sourceCatalog.clone().setCatalogName("target").setCatalogIncarnationId("target-deployment"))
                .setRootUri("s3://target/warehouse/exports").setRequireS3Version(true)
                .setExactRevisionScopeSha256(ByteString.copyFrom(new byte[32]));
        var sink = OperatorBinding.newBuilder().setPlanNodeId(plan.planNodeId()).setCapability(plan.capability())
                .setResources(org.pangrova.protocol.v2.OperatorResourceRequirement.newBuilder()
                        .setObjectStoreReadBytes(100))
                .setOutputArtifact(ArtifactWriteBinding.newBuilder().setFormat(plan.format())
                        .setArtifactType(GenerationOutputTypeIds.TABULAR_EXPORT).setTabularOutputSchema(schema)
                        .addTabularOutputLogicalTypes(logical).setStorageAuthority(target)
                        .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT)
                        .setWorkKind(ArtifactWorkKind.ARTIFACT_WORK_KIND_RELATIONAL_PARTITION)
                        .setTabularOutputCohort(
                                org.pangrova.protocol.v2.TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1));
        var task = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT).addSplits(exact)
                .setSubstraitPlan(ByteString.copyFrom(plan.planBytes())).addOperatorBindings(sink)
                .setDeadlineEpochMs(NOW.plusSeconds(10).toEpochMilli());
        task.getSecurityBuilder().setTenantId("tenant").setPrincipal("trainer");
        task.getAttemptBuilder().setAttemptId(0).setControlEpoch(1).setFencingToken(1)
                .getExecutionOwnerBuilder().setOwnerId("coordinator").setOwnerIncarnation("process")
                .setFencingToken(1);
        task.getResourceGrantBuilder().setObjectStoreReadBytes(bytes + 100).setObjectStoreWriteBytes(100)
                .setNativeMemoryBytes(1024);
        org.pangrova.protocol.catalog.CanonicalTaskRequests.requireTaskReadersSupported(task.build());
        task.getResourceGrantBuilder().setObjectStoreReadBytes(bytes + 99);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.CanonicalTaskRequests.requireTaskReadersSupported(
                task.build())).hasMessageContaining("bounded exact-read grant");
        task.getResourceGrantBuilder().setObjectStoreReadBytes(bytes + 100);
        task.setOperatorBindings(0, sink.setOutputArtifact(sink.getOutputArtifact().toBuilder()
                .setStorageAuthority(target.setCatalog(sourceCatalog))));
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.CanonicalTaskRequests.requireTaskReadersSupported(
                task.build())).hasMessageContaining("one exact Iceberg input and S3 target");
    }

    private static GenerationJob job() {
        return new GenerationJob("tenant", "job", "training-dataset/test", GenerationOutputTypeIds.TABULAR_EXPORT,
                "generation", SOURCE, "1", GenerationExecutionKind.EXPORT,
                GenerationDependencySet.sourceSnapshotWithOutputSchema(SOURCE, "1", "a".repeat(64)),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "s3://bucket/exports", "format", 1, 0,
                "b".repeat(64), "writer", "", "job", 2, 0, GenerationJobState.RUNNING, 0, NOW, NOW, NOW);
    }
    @Test
    void originalGeneratedMapRequiresExactIcebergOssWholeObjectAndBoundLocalModelOutput() {
        String root = "oss://source/warehouse/items";
        long bytes = 200;
        var sourceCatalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogRevision(1).setCatalogIncarnationId("source-deployment").setConnectorProvider("iceberg")
                .setConfigurationFingerprint(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[32]));
        var blank = org.pangrova.protocol.source.DataSplitProtoCodec.buildFileSplit(
                new org.pangrova.protocol.source.DataSplitProtoCodec.FileSplitInput(
                        "iceberg", SOURCE, "1", root + "/data.parquet", root + "/data.parquet", 0, bytes,
                        java.util.Map.of(), FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                .setIceberg(org.pangrova.protocol.v2.IcebergSplitDetail.newBuilder()
                                        .setSnapshotId(1).setDataFileSizeBytes(bytes).setReadMode(
                                                org.pangrova.protocol.v2.IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT))
                                .build())).toBuilder().setCatalog(sourceCatalog).build();
        var revision = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.OSS,
                "b".repeat(64), "warehouse/items/data.parquet", "original-version", bytes);
        var exact = org.pangrova.protocol.source.ExactSourceReadContract.attachIceberg(blank, revision, root);
        var model = OperatorBinding.newBuilder().setPlanNodeId("embedding")
                .setCapability(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                .setModel(org.pangrova.protocol.v2.ModelBinding.newBuilder())
                .setResources(org.pangrova.protocol.v2.OperatorResourceRequirement.newBuilder()
                        .setObjectStoreReadBytes(25)).build();
        var sink = OperatorBinding.newBuilder().setPlanNodeId("source-map")
                .setCapability(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef())
                .setOutputArtifact(ArtifactWriteBinding.newBuilder()
                        .setArtifactType(GenerationOutputTypeIds.GENERATED_COLUMN_VALUES)
                        .setFormat(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                        .setRowLocator(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.physicalRowLocatorContract())
                        .setSourceId(SOURCE).setSourceSnapshot("1").setPublicationFencingToken(1)
                        .setWorkKind(ArtifactWorkKind.ARTIFACT_WORK_KIND_SOURCE_MAP)
                        .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD)
                        .setStagingUri("/tmp/original-generated-artifact"))
                .setResources(org.pangrova.protocol.v2.OperatorResourceRequirement.newBuilder()
                        .setObjectStoreWriteBytes(100)).build();
        var task = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_BUILD)
                .addSplits(exact).addOperatorBindings(model).addOperatorBindings(sink);
        task.getAttemptBuilder().setFencingToken(1);
        task.getSecurityBuilder().setTenantId("tenant").setPrincipal("trainer");
        task.getResourceGrantBuilder().setObjectStoreReadBytes(bytes + 25).setNativeMemoryBytes(1024)
                .setObjectStoreWriteBytes(100);
        org.pangrova.protocol.catalog.CanonicalTaskRequests.requireTaskReadersSupported(task.build());
        var role = new org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification(
                "worker", "a".repeat(64), "/tmp/local-artifacts");
        String artifactId = "generated-values-" + "a".repeat(64);
        String generation = "b".repeat(64);
        var localSink = sink.toBuilder().setOutputArtifact(sink.getOutputArtifact().toBuilder()
                .setArtifactId(artifactId).setGeneration(generation)
                .setStagingUri(role.stagingRoot("tenant", artifactId, generation))).build();
        task.setOperatorBindings(1, localSink);
        role.requireLocalOutput(task.build());
        var wrongRoot = new org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification(
                "worker", "a".repeat(64), "/tmp/other-artifacts");
        assertThatThrownBy(() -> wrongRoot.requireLocalOutput(task.build()))
                .hasMessageContaining("Iceberg OSS generated source");
        task.getResourceGrantBuilder().setObjectStoreReadBytes(bytes + 24);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.CanonicalTaskRequests.requireTaskReadersSupported(
                task.build())).hasMessageContaining("Iceberg OSS generated source");
        task.getResourceGrantBuilder().setObjectStoreReadBytes(bytes + 25);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.CanonicalTaskRequests.requireTaskReadersSupported(
                task.clone().addSplits(exact).build())).hasMessageContaining("Iceberg OSS generated source");
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.CanonicalTaskRequests.requireTaskReadersSupported(
                task.clone().setOperatorBindings(1, sink.toBuilder().setOutputArtifact(
                        sink.getOutputArtifact().toBuilder().setSourceSnapshot("2"))).build()))
                .hasMessageContaining("Iceberg OSS generated source");
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.CanonicalTaskRequests.requireTaskReadersSupported(
                task.clone().setOperatorBindings(1, sink.toBuilder().setOutputArtifact(
                        sink.getOutputArtifact().toBuilder().setStagingUri("s3://bucket/output"))).build()))
                .hasMessageContaining("Iceberg OSS generated source");
    }

    @Test
    void actualGeneratedOverlayTypedIcebergOssTerminalUsesOnlyNamedLocalArtifactAndResidualSourceBudget() {
        String root = "oss://source/warehouse/items";
        long bytes = 200;
        var sourceCatalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogRevision(1).setCatalogIncarnationId("source-deployment").setConnectorProvider("iceberg")
                .setConfigurationFingerprint(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[32]));
        var blank = org.pangrova.protocol.source.DataSplitProtoCodec.buildFileSplit(
                new org.pangrova.protocol.source.DataSplitProtoCodec.FileSplitInput("iceberg", SOURCE, "1",
                        root + "/data.parquet", root + "/data.parquet", 0, bytes, java.util.Map.of(),
                        FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                .setIceberg(org.pangrova.protocol.v2.IcebergSplitDetail.newBuilder()
                                        .setSnapshotId(1).setDataFileSizeBytes(bytes).setReadMode(
                                                org.pangrova.protocol.v2.IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT))
                                .build())).toBuilder().setCatalog(sourceCatalog).build();
        var revision = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.OSS,
                "b".repeat(64), "warehouse/items/data.parquet", "original-version", bytes);
        var exact = org.pangrova.protocol.source.ExactSourceReadContract.attachIceberg(blank, revision, root);
        var vector = org.pangrova.protocol.type.VectorLogicalType.create(3);
        var logical = org.pangrova.protocol.v2.ResultColumnLogicalType.newBuilder().setColumnIndex(1)
                .setLogicalType(vector).build();
        var schema = NamedStruct.newBuilder().addNames("id").addNames("embedding")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                        .addTypes(vector.getSubstraitType())).build();
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "raw", "items"))));
        var input = Plan.newBuilder().setVersion(SubstraitProtocolVersion.build()).addRelations(
                PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(read).addNames("id").addNames("embedding")))
                .build();
        var role = new org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification(
                "worker", "a".repeat(64), "/tmp/local-generated");
        String artId = "generated-values-" + "a".repeat(64);
        String generation = "c".repeat(64);
        String artifactRoot = role.stagingRoot("tenant", artId, generation);
        var artifact = org.pangrova.protocol.v2.ArtifactBinding.newBuilder().setArtifactId(artId)
                .setGeneration(generation).setArtifactType(GenerationOutputTypeIds.GENERATED_COLUMN_VALUES)
                .setSourceId(SOURCE).setSourceSnapshot("1")
                .setFormat(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.physicalRowLocatorContract());
        for (String objectRole : List.of("GENERATED_VALUES", "ROW_LOCATORS")) {
            artifact.addSplitObjects(org.pangrova.protocol.v2.ArtifactObject.newBuilder()
                    .setObjectId(objectRole).setObjectRole(objectRole).setSourceObjectId(exact.getDataObjectId())
                    .setOpaqueUri(artifactRoot + "/" + objectRole).setSizeBytes(25).setRowCount(1)
                    .setChecksum(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[]{1})));
        }
        var overlay = OperatorBinding.newBuilder().setPlanNodeId("overlay")
                .setCapability(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef())
                .addArtifacts(org.pangrova.protocol.generation.PublishedGenerationBindingChecksum.sign(artifact.build()))
                .setResources(org.pangrova.protocol.v2.OperatorResourceRequirement.newBuilder()
                        .setObjectStoreReadBytes(50)).build();
        var bound = org.pangrova.protocol.generation.GeneratedValuesOverlayPlanBinder.resolve(input, sites -> List.of(
                new org.pangrova.protocol.generation.GeneratedValuesOverlayPlanBinder.ReadOverlay(0,
                        List.of("lake", "raw", "items"), "embedding", overlay)));
        var plan = TabularExportPlanBuilder.build(bound.planBytes(), List.of(logical));
        var target = org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder()
                .setCatalog(sourceCatalog.clone().setCatalogName("target").setCatalogIncarnationId("target-deployment"))
                .setRootUri("s3://target/warehouse/exports").setRequireS3Version(true)
                .setExactRevisionScopeSha256(ByteString.copyFrom(new byte[32]));
        var sink = OperatorBinding.newBuilder().setPlanNodeId(plan.planNodeId()).setCapability(plan.capability())
                .setResources(org.pangrova.protocol.v2.OperatorResourceRequirement.newBuilder()
                        .setObjectStoreReadBytes(100))
                .setOutputArtifact(ArtifactWriteBinding.newBuilder().setFormat(plan.format())
                        .setArtifactType(GenerationOutputTypeIds.TABULAR_EXPORT).setTabularOutputSchema(schema)
                        .addTabularOutputLogicalTypes(logical).setStorageAuthority(target)
                        .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT)
                        .setWorkKind(ArtifactWorkKind.ARTIFACT_WORK_KIND_RELATIONAL_PARTITION)
                        .setTabularOutputCohort(
                                org.pangrova.protocol.v2.TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1));
        var task = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT).addSplits(exact)
                .setSubstraitPlan(ByteString.copyFrom(plan.planBytes())).addOperatorBindings(overlay)
                .addOperatorBindings(sink).setDeadlineEpochMs(NOW.plusSeconds(10).toEpochMilli());
        task.getSecurityBuilder().setTenantId("tenant").setPrincipal("trainer");
        task.getAttemptBuilder().setAttemptId(0).setControlEpoch(1).setFencingToken(1)
                .getExecutionOwnerBuilder().setOwnerId("coordinator").setOwnerIncarnation("process").setFencingToken(1);
        task.getResourceGrantBuilder().setObjectStoreReadBytes(bytes + 150).setObjectStoreWriteBytes(100)
                .setNativeMemoryBytes(1024);
        role.requireLocalInputs(task.build());
        var projection = NativeDatasetReadPlanCodec.retainedExportProjection(task.build());
        projection.requireBoundSource(exact);
        assertThat(projection.requireHistorySource(SOURCE, exact.getCatalog()))
                .containsExactly("id", "$pangrova$row_position");
        var selected = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active("worker", "localhost", 1, 2);
        var other = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active("other", "localhost", 1, 2);
        var preparation = new DurableSourceReadPreparation(ignored -> {}, Clock.fixed(NOW, ZoneOffset.UTC),
                (job, candidates) -> List.of());
        assertThat(preparation.artifactOutputWorkerMatches("tenant", task.build(), selected)).isFalse();
        preparation.installIcebergOssGeneratedSource(
                new org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification("worker",
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                                selected.capabilityInventory().toByteArray()), "/tmp/local-generated"));
        assertThat(preparation.artifactOutputWorkerMatches("tenant", task.build(), selected)).isTrue();
        assertThat(preparation.artifactOutputWorkerMatches("tenant", task.build(), other)).isFalse();
        task.getResourceGrantBuilder().setObjectStoreReadBytes(bytes + 149);
        assertThatThrownBy(() -> role.requireLocalInputs(task.build())).hasMessageContaining("bounded exact-read grant");
        task.getResourceGrantBuilder().setObjectStoreReadBytes(bytes + 150);
        var outside = org.pangrova.protocol.generation.PublishedGenerationBindingChecksum.sign(
                artifact.clone().setSplitObjects(0, artifact.getSplitObjects(0).toBuilder()
                        .setOpaqueUri("/tmp/unrelated/file")).build());
        assertThatThrownBy(() -> role.requireLocalInputs(task.clone().setOperatorBindings(0,
                overlay.toBuilder().setArtifacts(0, outside)).build())).hasMessageContaining("Iceberg OSS generated source");
        var remote = org.pangrova.protocol.generation.PublishedGenerationBindingChecksum.sign(
                artifact.clone().setOriginalGeneratedValuesStorage(target).build());
        assertThatThrownBy(() -> role.requireLocalInputs(task.clone().setOperatorBindings(0,
                overlay.toBuilder().setArtifacts(0, remote)).build())).hasMessageContaining("local v3 publication");
    }

}
