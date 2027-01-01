package org.pangrova.coordinator.feature;

import org.pangrova.protocol.catalog.CanonicalTaskRequests;

import com.google.protobuf.ByteString;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import java.time.Clock;
import java.time.ZoneOffset;
import io.substrait.proto.SetRel;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonMergePolicy;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.pangrova.protocol.v2.SchemaEvolution;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.SelectedMembers;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetNativePartitionPlanTest {
    private static final String ROOT = "s3://bucket/warehouse/table";
    private static final String SOURCE = "lake.db.records";
    private static final String MEMBERSHIP = Sha256Digests.sha256Hex("accepted-member");
    private static final String MANIFEST = "_pangrova/prepared/" + MEMBERSHIP + ".manifest";
    private final ObjectLocation route = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE,
            StorageType.S3, ROOT, "", "us-east-1", Map.of(), Map.of());
    private final CatalogExecutionBinding catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
            .setCatalogIncarnationId("instance").setCatalogRevision(1).setConnectorProvider("lance")
            .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
    private final AcceptedSourceSnapshot accepted = new AcceptedSourceSnapshot(
            new SourceCatalogDeployment("lake", "instance", 1), "tenant", "table", 1, ROOT, 3, MANIFEST,
            HexFormat.of().parseHex(Sha256Digests.sha256Hex("manifest")), new byte[32],
            8, "V2", MEMBERSHIP, 1, route.revisionScopeSha256());

    @Test
    void retainedPartitionKeepsTheEntireIndependentlyReopenedPublication() {
        var original = SourceSnapshotCodec.encode(accepted, catalog);
        var split = split(7);
        DatasetSelectedSourceEvidence.requirePartitionPublication(split, original);
        var anotherObservation = original.toBuilder().setSizeBytes(original.getSizeBytes() + 1).build();
        assertThatThrownBy(() -> DatasetSelectedSourceEvidence.requirePartitionPublication(split, anotherObservation))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact catalog publication");
    }

    @Test
    void originalOssPartitionReceiptKeepsItsOwnProviderAndImmutableVersion() {
        String root = "oss://bucket/warehouse/table";
        var oss = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS, root,
                "https://oss-cn-hangzhou.aliyuncs.com", "cn-hangzhou", Map.of(), Map.of());
        var snapshot = new AcceptedSourceSnapshot(accepted.deployment(), accepted.tenant(), accepted.tableId(),
                accepted.generation(), root, accepted.version(), MANIFEST, accepted.manifestSha256(),
                accepted.schemaSha256(), accepted.manifestSize(), "V2", MEMBERSHIP, accepted.acceptedOriginRevision(),
                oss.revisionScopeSha256());
        var fixture = new ReceiptFixture(oss, snapshot);
        var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint("a".repeat(64), "b".repeat(64), -1);
        var page = new PhysicalLocatorPagePlan(protectedPlan(), List.of("lake", "db", "records")).page(-1, 16);
        var from = split(7, snapshot);
        var expiresAt = Instant.now().plusSeconds(15);

        var source = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(
                SOURCE, "3", "LANCE", "table", root, HexFormat.of().formatHex(snapshot.schemaSha256()));
        var hold = new org.pangrova.ai.control.feature.DatasetSourceHold(source,
                Sha256Digests.sha256Hex(catalog.toByteArray()), "lance-v1:" + MEMBERSHIP + ":"
                        + HexFormat.of().formatHex(snapshot.manifestSha256()), "original-owner");
        var occurrence = new org.pangrova.ai.control.feature.DatasetPhysicalSourceVector.Occurrence(
                0, hold, oss.revisionScopeSha256(), "c".repeat(64));
        var publication = org.pangrova.ai.control.feature.DatasetPhysicalLocator.forOccurrence("tenant", occurrence);
        assertThat(publication.require(from)).isEqualTo(
                org.pangrova.ai.control.feature.DatasetPhysicalLocator.requireHeldPartition(
                        "tenant", hold, oss.revisionScopeSha256(), from));
        assertThatThrownBy(() -> publication.require(split(7)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("selected retained publication");
        assertThatThrownBy(() -> DatasetNativePartitionPlan.hydrate(
                checkpoint, page, from, route, session(), fixture, expiresAt))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original provider route");
        assertThat(fixture.observedLimits).isNull();

        var prepared = DatasetNativePartitionPlan.hydrate(checkpoint, page, from, oss, session(), fixture, expiresAt);
        var selected = DatasetSelectedSourceEvidence.requirePartitionReceipts(prepared.split(), oss);
        assertThat(selected.manifest().revision().provider()).isEqualTo(StorageType.OSS);
        assertThat(selected.manifest().revision().versionId()).isEqualTo("manifest-v1");
        assertThat(selected.objects()).containsExactly(fixture.first, fixture.second);
        assertThat(prepared.exactObjectBytes()).isEqualTo(17);

        var query = querySession();
        var key = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key(
                new org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId(
                        "tenant", "lake", "db", "training"), 1);
        var lease = org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest.snapshot(
                key, "d".repeat(64), "trainer", query.queryId(), List.of("key"),
                "coordinator", "instance", 3, expiresAt);
        var grant = org.pangrova.protocol.v2.StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                .setNativeMemoryBytes(64L * 1024 * 1024).setShuffleBufferBytes(1024 * 1024)
                .setObjectStoreReadBytes(prepared.exactObjectBytes()).build();
        var task = DatasetReadPageTasks.nativePartition(query, prepared, grant, lease, List.of(), Instant.now())
                .taskRequest();
        var admitted = org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract.requirePage(task);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract
                .requireStableTarget(task)).isInstanceOf(IllegalArgumentException.class);
        var empty = task.toBuilder().clearSplits().build();
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract
                .requireStableTarget(empty)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract
                .requirePage(empty)).isInstanceOf(IllegalArgumentException.class);
        var forged = task.toBuilder();
        forged.getSplitsBuilder(0).getFileDetailBuilder().getScanPartitionBuilder()
                .getExactReadReceiptsBuilder().addPhysicalProjection("$pangrova$stable_row_id");
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract
                .requirePage(forged.build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract
                .requireStableTarget(forged.build())).isInstanceOf(IllegalArgumentException.class);
        assertThat(admitted.source().datasetUri()).isEqualTo(root);
        assertThat(admitted.objectBytes()).isEqualTo(17);
    }

    @Test
    void sealedEmptyTensorTaskHasNoProviderAuthorityAndRejectsReadGrant() {
        String root = "oss://bucket/warehouse/table";
        var oss = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS, root,
                "https://oss-cn-hangzhou.aliyuncs.com", "cn-hangzhou", Map.of(), Map.of());
        var snapshot = new AcceptedSourceSnapshot(accepted.deployment(), accepted.tenant(), accepted.tableId(),
                accepted.generation(), root, accepted.version(), MANIFEST, accepted.manifestSha256(),
                accepted.schemaSha256(), accepted.manifestSize(), "V2", MEMBERSHIP, accepted.acceptedOriginRevision(),
                oss.revisionScopeSha256());
        var inventory = "e".repeat(64);
        var worker = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                "worker", "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222", inventory);
        var identity = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity("11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222");
        var selected = new org.pangrova.protocol.catalog.LanceOssSelectedReadQualification(Set.of(
                org.pangrova.protocol.catalog.LanceOssSelectedReadQualification.cohort(snapshot, catalog, identity)),
                "a".repeat(64), inventory);
        var role = new org.pangrova.protocol.catalog.LanceOssTensorReadQualification(Set.of(
                org.pangrova.protocol.catalog.LanceOssTensorReadQualification.cohort(snapshot, catalog, identity)),
                "b".repeat(64), inventory, selected);
        role.requireDeclaredWorker(snapshot, catalog, worker);
        var publication = SourceSnapshotCodec.encode(snapshot, catalog);
        var data = new DatasetNativePartitionPlan.PreparedTensor(protectedPlan(), List.of(), 0, worker,
                "original-owner", publication, SOURCE);
        var query = querySession();
        var key = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key(
                new org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId(
                        "tenant", "lake", "db", "training"), 1);
        var now = Instant.now();
        var lease = org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest.snapshot(
                key, "d".repeat(64), "trainer", query.queryId(), List.of("key"),
                "coordinator", "instance", 3, now.plusSeconds(15));
        var grant = StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                .setNativeMemoryBytes(64L * 1024 * 1024).setShuffleBufferBytes(1024 * 1024)
                .setObjectStoreReadBytes(0).setShuffleSendBytes(0).setShuffleReceiveBytes(0).build();
        var task = DatasetReadPageTasks.ossTensor(query, data, role, grant, lease, List.of(), now).taskRequest();
        assertThat(task.getTaskKind()).isEqualTo(TaskKind.TASK_KIND_READ);
        assertThat(task.getExecutionOptions().getDirectResultOutput()).isTrue();
        assertThat(task.getExecutionOptions().hasShuffle()).isFalse();
        assertThat(task.getSplitsList()).isEmpty();
        assertThat(task.getWorkerLocalStorageBindingsList()).isEmpty();
        assertThat(task.hasLanceOssTensorSnapshot()).isFalse();
        assertThat(task.getResourceGrant().getObjectStoreReadBytes()).isZero();
        assertThat(task.getAttempt().getExecutionOwner().getFencingToken()).isEqualTo(3);
        assertThat(task.getSubstraitPlan().toByteArray()).isEqualTo(protectedPlan());
        assertThatThrownBy(() -> DatasetReadPageTasks.ossTensor(query, data, role,
                grant.toBuilder().setObjectStoreReadBytes(1).build(), lease, List.of(), now))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("cannot receive an object-read grant");
        assertThatThrownBy(() -> new DatasetNativePartitionPlan.PreparedTensor(protectedPlan(), List.of(), 1,
                worker, "original-owner", publication, SOURCE)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract.requireTensorStage(task))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void finalPageProjectionHydratesTwoCarriersAndBudgetsOnlyOriginalSelectedRevisions() {
        var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint("a".repeat(64), "b".repeat(64), 1);
        byte[] page = new PhysicalLocatorPagePlan(protectedPlan(), List.of("lake", "db", "records"))
                .page(checkpoint.confirmedPosition(), 64);
        var raw = split(7);
        var fixture = new ReceiptFixture(route, accepted);
        var expiresAt = Instant.now().plusSeconds(15);
        var prepared = DatasetNativePartitionPlan.hydrate(checkpoint, page, raw, route, session(), fixture, expiresAt);
        assertThat(fixture.observedLimits.deadlineEpochMs()).isEqualTo(expiresAt.toEpochMilli());
        assertThat(fixture.observedLimits.metadataBytes()).isEqualTo(NativeDatasetReadPlanCodec.MAX_METADATA_BYTES);
        assertThat(prepared.from()).isEqualTo(checkpoint);
        assertThat(prepared.planBytes()).isEqualTo(page);
        assertThat(prepared.split().getSplitId()).isEqualTo(raw.getSplitId());
        assertThat(prepared.split().getFileDetail().getScanPartition().getExactReadReceipts()
                .getPhysicalProjectionList()).containsExactly("key", "$pangrova$row_position");
        var receipts = NativeDatasetReadReceiptCodec.decodeOriginalSelection(
                prepared.split().getFileDetail().getScanPartition());
        assertThat(receipts.objects()).containsExactly(fixture.first, fixture.second);
        assertThat(receipts.completeDataObjects()).isEqualTo(3);
        assertThat(prepared.exactObjectCount()).isEqualTo(3);
        assertThat(prepared.exactObjectBytes()).isEqualTo(17L);
        assertThat(raw.getFileDetail().getScanPartition().hasExactReadReceipts()).isFalse();
    }

    @Test
    void originalHeldPartitionAndCallerGrantSurviveTheReceiptPlanningRoundTrip() throws Exception {
        var raw = split(7);
        var source = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(
                SOURCE, "3", "LANCE", "table", ROOT, HexFormat.of().formatHex(accepted.schemaSha256()));
        var hold = new org.pangrova.ai.control.feature.DatasetSourceHold(source,
                Sha256Digests.sha256Hex(catalog.toByteArray()), "lance-v1:" + MEMBERSHIP + ":"
                        + HexFormat.of().formatHex(accepted.manifestSha256()), "original-owner");
        var located = org.pangrova.ai.control.feature.DatasetPhysicalLocator.requireHeldPartition(
                "tenant", hold, route.revisionScopeSha256(), raw);
        assertThat(located.partitionId()).isEqualTo(7);
        assertThat(located.physicalRows()).isEqualTo(32);
        var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint("a".repeat(64), "b".repeat(64), 1);
        byte[] page = new PhysicalLocatorPagePlan(protectedPlan(), List.of("lake", "db", "records"))
                .page(checkpoint.confirmedPosition(), 64);
        var projection = NativeDatasetReadPlanCodec.physicalProjection(Plan.parseFrom(page));
        var limits = new NativeDatasetReadReceiptPort.ReadPlanningLimits(
                System.currentTimeMillis() + 15_000, 4096);
        var fixture = new ReceiptFixture(route, accepted);
        var hydrated = fixture.planReadSplit(session(), raw, projection, limits);
        assertThat(fixture.observedLimits).isEqualTo(limits);
        assertThat(hydrated.getSplitId()).isEqualTo(raw.getSplitId());
        assertThat(hydrated.getFileDetail().getScanPartition().getAcceptedSnapshot())
                .isEqualTo(raw.getFileDetail().getScanPartition().getAcceptedSnapshot());
        assertThat(NativeDatasetReadReceiptCodec.decodeOriginalSelection(
                hydrated.getFileDetail().getScanPartition()).objects()).containsExactly(fixture.first, fixture.second);
    }

    @Test
    void selectedPageRemovesAnUnusedMediaColumnBeforeExactReceiptPlanning() throws Exception {
        var original = Plan.parseFrom(protectedPlan());
        var root = original.getRelations(0).getRoot();
        var read = root.getInput().getRead();
        var image = Type.newBuilder().setBinary(Type.Binary.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
        var wideSchema = NamedStruct.newBuilder().addNames("image").addNames("key")
                .setStruct(Type.Struct.newBuilder().addTypes(image).addTypes(read.getBaseSchema().getStruct().getTypes(0)));
        var wide = original.toBuilder().setRelations(0, PlanRel.newBuilder().setRoot(root.toBuilder().clearNames()
                .addNames("image").addNames("key").setInput(Rel.newBuilder().setRead(
                        read.toBuilder().setBaseSchema(wideSchema))))).build();
        var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint("a".repeat(64), "b".repeat(64), 1);
        byte[] page = new PhysicalLocatorPagePlan(wide.toByteArray(), List.of("lake", "db", "records"))
                .page(checkpoint.confirmedPosition(), 64, List.of("key"));
        var fixture = new ReceiptFixture(route, accepted);
        var raw = split(7);
        long before = System.currentTimeMillis();
        var prepared = DatasetNativePartitionPlan.hydrate(
                checkpoint, page, raw, route, session(), fixture, Instant.now().plusSeconds(300));
        long after = System.currentTimeMillis();
        assertThat(fixture.observedLimits.deadlineEpochMs()).isBetween(before + 60_000, after + 60_000);
        assertThat(NativeDatasetReadPlanCodec.physicalProjection(Plan.parseFrom(page)).requireSplit(raw))
                .containsExactly("key", "$pangrova$row_position");
        var selected = NativeDatasetReadReceiptCodec.decodeOriginalSelection(
                prepared.split().getFileDetail().getScanPartition());
        assertThat(selected.objects()).containsExactly(fixture.first, fixture.second);
        assertThat(selected.manifest().revision().versionId()).isEqualTo("manifest-v1");
        assertThat(prepared.split().getFileDetail().getScanPartition().getPartitionId()).isEqualTo(7);
        assertThat(prepared.split().getFileDetail().getScanPartition().getPhysicalRows()).isEqualTo(32);
        assertThat(prepared.exactObjectBytes()).isEqualTo(17);
        assertThat(prepared.exactObjectCount()).isEqualTo(3);
    }

    @Test
    void partitionPageBuildsTheExistingExactTaskOwnerAndDirectFlightPlan() {
        var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint("a".repeat(64), "b".repeat(64), 1);
        byte[] page = new PhysicalLocatorPagePlan(protectedPlan(), List.of("lake", "db", "records"))
                .page(checkpoint.confirmedPosition(), 16);
        Instant now = Instant.now();
        var expiresAt = now.plusSeconds(15);
        var fixture = new ReceiptFixture(route, accepted);
        var prepared = DatasetNativePartitionPlan.hydrate(checkpoint, page, split(7), route,
                session(), fixture, expiresAt);
        assertThat(fixture.observedLimits.deadlineEpochMs()).isEqualTo(expiresAt.toEpochMilli());
        var query = querySession();
        var key = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key(
                new org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId(
                        "tenant", "lake", "db", "training"), 1);
        var lease = org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest.snapshot(
                key, "d".repeat(64), "trainer", query.queryId(), List.of("key"),
                "coordinator", "instance", 3, expiresAt);
        var grant = org.pangrova.protocol.v2.StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                .setNativeMemoryBytes(64L * 1024 * 1024).setShuffleBufferBytes(1024 * 1024)
                .setObjectStoreReadBytes(prepared.exactObjectBytes()).build();
        var exact = DatasetReadPageTasks.nativePartition(
                query, prepared, grant, lease, List.of(), now);
        // The ordinary dispatcher seals the current control term before its admission validation.
        var task = org.pangrova.execution.context.TaskDispatchAuthority.bind(exact, () -> 7, null).taskRequest();
        assertThat(task.getSplitsList()).containsExactly(prepared.split());
        assertThat(task.getAttempt().getQueryOrJobId()).isEqualTo(lease.readId());
        assertThat(task.getAttempt().getExecutionOwner().getOwnerId()).isEqualTo(lease.ownerId());
        assertThat(task.getAttempt().getExecutionOwner().getOwnerIncarnation()).isEqualTo(lease.ownerIncarnation());
        assertThat(task.getAttempt().getExecutionOwner().getFencingToken()).isEqualTo(lease.ownerFence());
        assertThat(task.getDeadlineEpochMs()).isEqualTo(lease.expiresAt().toEpochMilli());
        assertThat(task.getResourceGrant().getObjectStoreReadBytes()).isEqualTo(prepared.exactObjectBytes());
        assertThat(task.getResourceGrant().getObjectStoreWriteBytes()).isZero();
        assertThat(task.getExecutionOptions().getDirectResultOutput()).isTrue();
        assertThat(task.getTaskKind()).isEqualTo(org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ);
        assertThat(task.getSubstraitPlan().toByteArray()).isEqualTo(page);
        org.pangrova.protocol.catalog.CanonicalTaskRequests.validateForAdmission(task);
        var queryState = new org.pangrova.query.lifecycle.QueryStateMachine();
        DatasetReadLineage.bindPhysical(queryState, task);
        var source = task.getSplits(0);
        assertThat(queryState.lineageMetadata().inputs()).containsExactly(
                new org.pangrova.query.api.lineage.QueryLineageMetadata.Dataset("pangrova", source.getSourceId(),
                        List.of(), new org.pangrova.governance.api.lineage.SourceSnapshot(
                                source.getConnectorId(), source.getSourceSnapshot())));
        assertThat(queryState.lineageMetadata().outputs()).isEmpty();
    }

    @Test
    void qualifiedTerminalExportHydratesOnlyOriginalReceiptsWithinItsCommittedGrant() throws Exception {
        verifyRetainedStage(false);
    }

    @Test
    void qualifiedComputeProducerUsesTheOriginalShuffleTaskAndExplicitSourceGrant() throws Exception {
        verifyRetainedStage(true);
    }

    private void verifyRetainedStage(boolean compute) throws Exception {
        var original = split(7);
        var execution = new GenerationJobKey("tenant", "original-job").executionId();
        var iceberg = icebergFile();
        var paimon = paimonFile();
        byte[] relational = mixedPlan(iceberg.getSourceId(), paimon.getSourceId());
        var exported = TabularExportPlanBuilder.build(relational);
        var binding = OperatorBinding.newBuilder().setPlanNodeId(exported.planNodeId())
                .setCapability(exported.capability()).setOutputArtifact(ArtifactWriteBinding.newBuilder()
                        .setArtifactType(GenerationOutputTypeIds.TABULAR_EXPORT).setFormat(exported.format())
                        .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT)
                        .setWorkKind(ArtifactWorkKind.ARTIFACT_WORK_KIND_RELATIONAL_PARTITION)
                        .setTabularOutputSchema(SubstraitRelationLayout.rootSchema(
                                Plan.parseFrom(relational).getRelations(0).getRoot()))).build();
        Instant now = Instant.now();
        var taskBuilder = TaskRequest.newBuilder()
                .setTaskKind(compute ? TaskKind.TASK_KIND_SHUFFLE_WRITE : TaskKind.TASK_KIND_BACKGROUND_EXPORT)
                .setDeadlineEpochMs(now.plusSeconds(60).toEpochMilli())
                .setAttempt(TaskAttemptId.newBuilder().setTaskId("original-task").setQueryOrJobId(compute ? "original-job" : execution)
                        .setAttemptId(1).setFencingToken(2).setControlEpoch(3).setPlanEpoch(4)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                                .setOwnerIncarnation("owner-incarnation").setFencingToken(5)))
                .setSubstraitPlan(ByteString.copyFrom(compute ? relational : exported.planBytes()))
                .setResourceGrant(StageResourceGrant.newBuilder().setCpuSlots(1)
                        .setNativeMemoryBytes(1024L * 1024 * 1024)
                        .setObjectStoreReadBytes(compute ? 4096 : 1024L * 1024 * 1024))
                .addSplits(original).addSplits(iceberg).addSplits(paimon);
        if (compute) {
            taskBuilder.setExecutionOptions(org.pangrova.protocol.v2.TaskExecutionOptions.newBuilder().setShuffle(
                    org.pangrova.protocol.v2.ShuffleTaskOptions.newBuilder().setPartitionCount(2)
                            .setExecutionBinding(org.pangrova.protocol.v2.ShuffleExecutionBinding.newBuilder()
                                    .setShuffleId("original-shuffle").setPlanEpoch(4)
                                    .setExecutionOwner(taskBuilder.getAttempt().getExecutionOwner()))));
        } else {
            taskBuilder.addOperatorBindings(binding.toBuilder().setOutputArtifact(binding.getOutputArtifact()
                    .toBuilder().setArtifactId("training-dataset/test").setGeneration("generation")
                    .setPublicationFencingToken(2).setWorkUnitId("source-page")));
        }
        var task = taskBuilder.build();
        var job = new GenerationJob("tenant", "original-job", "training-dataset/test",
                GenerationOutputTypeIds.TABULAR_EXPORT, "generation", SOURCE, "3", GenerationExecutionKind.EXPORT,
                GenerationDependencySet.sourceSnapshotsWithOutputSchema(
                        Map.of(SOURCE, "3", iceberg.getSourceId(), "1", paimon.getSourceId(), "1"), "a".repeat(64)),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "s3://bucket/exports", "format", 1, 0,
                "b".repeat(64), "writer", "", "original-job", 1, 0, GenerationJobState.RUNNING, 0, now, now, now);
        var inventory = CapabilityInventory.newBuilder().setNativeEngineVersion("protocol-fixture").build();
        String inventoryDigest = Sha256Digests.sha256Hex(inventory.toByteArray());
        var fixture = new ReceiptFixture(route, accepted, List.of("key"));
        var observed = new java.util.ArrayList<GenerationJob>();
        var preparation = new DurableSourceReadPreparation(observed::add, Clock.fixed(now, ZoneOffset.UTC),
                (actor, candidates) -> {
                    assertThat(actor).isEqualTo(job);
                    return candidates.stream().map(candidate -> fixture.planReadSplit(session(), candidate.split(),
                            candidate.projection(), new NativeDatasetReadReceiptPort.ReadPlanningLimits(
                                    candidate.deadline(), 1024))).toList();
                }, actor -> compute ? Optional.empty() : Optional.of(inventoryDigest),
                actor -> compute ? Optional.of(inventoryDigest) : Optional.empty());
        var restored = preparation.revalidate(job, List.of(SubmitTaskRequest.from(task))).get(0);
        var actual = restored.taskRequest();
        assertThat(observed).containsExactly(job);
        assertThat(actual.getSplits(0).getFileDetail().getScanPartition().getExactReadReceipts()
                .getPhysicalProjectionList()).containsExactly("key");
        assertThat(actual.toBuilder().setSplits(0, original).build()).isEqualTo(task);
        assertThat(actual.getSplits(1)).isEqualTo(iceberg);
        assertThat(actual.getSplits(2)).isEqualTo(paimon);
        CanonicalTaskRequests.requireTaskReadersSupported(actual);
        assertThat(preparation.workerSupport(job, restored).test(inventory)).isTrue();
        assertThat(actual.getResourceGrant()).isEqualTo(task.getResourceGrant());
        if (!compute) {
            var foreign = task.toBuilder().setAttempt(task.getAttempt().toBuilder()
                    .setQueryOrJobId(new GenerationJobKey("other", job.jobId()).executionId())).build();
            var repeated = task.toBuilder().setAttempt(task.getAttempt().toBuilder()
                    .setTaskId("second-task")).build();
            var request = SubmitTaskRequest.from(task);
            assertThatThrownBy(() -> preparation.revalidate(job, List.of(SubmitTaskRequest.from(foreign))))
                    .isInstanceOf(GenerationSourceUnqualifiedException.class)
                    .hasMessageContaining("Foreign or repeated");
            assertThatThrownBy(() -> preparation.revalidate(job, List.of(request, SubmitTaskRequest.from(repeated))))
                    .isInstanceOf(GenerationSourceUnqualifiedException.class)
                    .hasMessageContaining("Foreign or repeated");
        }
    }

    private static byte[] mixedPlan(String iceberg, String paimon) throws Exception {
        var plan = Plan.parseFrom(protectedPlan());
        var read = plan.getRelations(0).getRoot().getInput().getRead();
        var set = SetRel.newBuilder().setOp(SetRel.SetOp.SET_OP_UNION_ALL)
                .addInputs(Rel.newBuilder().setRead(read));
        for (String source : List.of(iceberg, paimon)) {
            set.addInputs(Rel.newBuilder().setRead(read.toBuilder().setNamedTable(ReadRel.NamedTable.newBuilder()
                    .addAllNames(List.of(source.split("\\."))))));
        }
        var root = plan.getRelations(0).getRoot().toBuilder().setInput(Rel.newBuilder().setSet(set));
        return plan.toBuilder().setRelations(0, PlanRel.newBuilder().setRoot(root)).build().toByteArray();
    }

    private DataSplit icebergFile() {
        String root = "s3://bucket/warehouse/iceberg";
        String path = root + "/data.parquet";
        var revision = ObjectLocation.forRoot(ExactSourceReadContract.ICEBERG_REVISION_PROFILE, StorageType.S3,
                root, "", "us-east-1", Map.of(), Map.of()).exactRevision("data.parquet", "iceberg-v1", 200);
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                        .setSnapshotId(1).setDataFileSizeBytes(200)).build();
        var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", "ice.db.records", "1", path, path, 0, 200, Map.of(), detail)).toBuilder()
                .setCatalog(catalog.toBuilder().setCatalogName("ice").setConnectorProvider("iceberg")).build();
        return ExactSourceReadContract.attachIceberg(raw, revision, root);
    }

    private DataSplit paimonFile() {
        String root = "s3://bucket/warehouse/paimon";
        String path = root + "/data.parquet";
        var revision = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, StorageType.S3,
                root, "", "us-east-1", Map.of(), Map.of()).exactRevision("data.parquet", "paimon-v1", 200);
        var scan = PhysicalFileScanDetail.newBuilder().setPhysicalRows(1).setRowEnd(1).setFileSchemaId(2)
                .setSchemaEvolution(SchemaEvolution.getDefaultInstance()).build();
        var file = PhysicalFileReference.newBuilder().setOpaqueLocation(path).setFileSize(200)
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setScan(scan).setMaxSequenceNumber(1);
        var paimon = PaimonSplitDetail.newBuilder().setReadMode(PaimonReadMode.PAIMON_READ_MODE_APPEND)
                .setSnapshotId(1).setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                .setMergePolicy(PaimonMergePolicy.getDefaultInstance()).addLsmLevels(
                        LsmLevelDetail.newBuilder().setLevel(0).setTotalRecordCount(1).addFiles(file));
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setPaimon(paimon).setPhysicalFileScan(scan).build();
        var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "paimon", "paimon.db.records", "1", path, path, 0, 200, Map.of(), detail)).toBuilder()
                .setCatalog(catalog.toBuilder().setCatalogName("paimon").setConnectorProvider("paimon")).build();
        return ExactSourceReadContract.attachPaimon(raw, revision, root);
    }

    private DataSplit split(long id) {
        return split(id, accepted);
    }

    private DataSplit split(long id, AcceptedSourceSnapshot snapshot) {
        var reference = SourceSnapshotCodec.encode(snapshot, catalog);
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                .setScanPartition(ScanPartitionDetail.newBuilder().setAcceptedSnapshot(reference).setPartitionId(id)
                        .setPhysicalRows(32).setManifestSha256(reference.getManifestSha256())
                        .setPhysicalSchemaSha256(reference.getPhysicalSchemaSha256())).build();
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "lance", SOURCE, "3", "table:3:" + id, snapshot.datasetUri(), 0, 0, Map.of(), detail))
                .toBuilder().setCatalog(catalog).build();
    }

    private static ConnectorSession session() {
        return SessionContextConverter.toConnectorSession(querySession(), "lake", "db");
    }

    private static org.pangrova.query.api.session.QuerySession querySession() {
        return new org.pangrova.query.api.session.QuerySession("test-read", Map.of(),
                new org.pangrova.security.api.identity.UserIdentity("trainer", Set.of(), Map.of(), Instant.EPOCH),
                "tenant", Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new org.pangrova.query.api.session.QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static byte[] protectedPlan() {
        var keyType = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var schema = NamedStruct.newBuilder().addNames("key")
                .setStruct(Type.Struct.newBuilder().addTypes(keyType));
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().addNames("key")
                        .setInput(Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                                .setNamedTable(ReadRel.NamedTable.newBuilder()
                                        .addAllNames(List.of("lake", "db", "records")))))))
                .build().toByteArray();
    }

    /** Protocol-level transport fixture only. The installed Native SDK still owns production requirements. */
    private static final class ReceiptFixture implements NativeDatasetReadReceiptPort {
        private final SourceRetentionIdentity identity;
        private final CatalogObjectMembership.Scope scope;
        private final ExactReceipt first;
        private final ExactReceipt second;
        private final AcceptedSourceClosure closure;
        private ReadPlanningLimits observedLimits;
        private final List<String> expectedProjection;

        ReceiptFixture(ObjectLocation route, AcceptedSourceSnapshot accepted) {
            this(route, accepted, List.of("key", "$pangrova$row_position"));
        }

        ReceiptFixture(ObjectLocation route, AcceptedSourceSnapshot accepted, List<String> expectedProjection) {
            this.expectedProjection = List.copyOf(expectedProjection);
            identity = SourceRetentionIdentity.from(accepted);
            scope = new CatalogObjectMembership.Scope(route.revisionScopeSha256(), accepted.datasetUri());
            var manifest = receipt(route, accepted.datasetUri(), MANIFEST, "manifest-v1", "manifest");
            first = receipt(route, accepted.datasetUri(), "data/a.lance", "object-v1", "part");
            second = receipt(route, accepted.datasetUri(), "data/b.lance", "object-v2", "other");
            var unused = receipt(route, accepted.datasetUri(), "data/c.lance", "object-v3", "not-selected");
            var complete = CatalogObjectMembership.retained(scope,
                    List.of(first, second, unused).stream().map(item -> item.toMembershipReceipt(scope)).iterator());
            closure = new AcceptedSourceClosure(identity, manifest, 3, complete.digest(scope));
        }

        @Override
        public ScanPartitionDetail planPartitionReadReceipts(ConnectorSession session, ScanPartitionDetail partition,
                AcceptedSourceSnapshot snapshot, List<String> projection, ReadPlanningLimits limits) {
            limits.requireCurrent();
            observedLimits = limits;
            assertThat(limits.metadataBytes()).isGreaterThanOrEqualTo(snapshot.manifestSize());
            assertThat(projection).containsExactlyElementsOf(expectedProjection);
            var requirements = new Requirements(identity, partition.getPartitionId(), partition.getPhysicalRows(),
                    List.of(new ObjectRequirement("data/a.lance", 4), new ObjectRequirement("data/b.lance", 5)));
            return NativeDatasetReadPlanCodec.freezeProjection(
                    hydratePartitionReadReceipts(session, partition, snapshot, requirements), projection);
        }

        @Override
        public Hydrated hydrateReadReceipts(ConnectorSession session, AcceptedSourceSnapshot snapshot,
                Requirements requirements) {
            var selected = CatalogObjectMembership.verifyExact(scope, requirements.required(snapshot).iterator(),
                    List.of(first, second).iterator());
            return new Hydrated(snapshot, requirements, new SelectedMembers(
                    closure, List.of(first, second), selected.digest(scope)));
        }

        private static ExactReceipt receipt(ObjectLocation route, String root, String relative,
                String version, String contents) {
            return new ExactReceipt(root + "/" + relative,
                    route.exactRevision(relative, version, contents.getBytes(StandardCharsets.UTF_8).length),
                    Sha256Digests.sha256Hex(contents));
        }
    }
}
