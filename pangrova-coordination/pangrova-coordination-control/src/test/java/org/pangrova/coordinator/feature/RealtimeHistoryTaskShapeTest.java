package org.pangrova.coordinator.feature;

import com.google.protobuf.ByteString;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.common.cdc.CdcEventIdentity;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.RealtimeHistoryTaskProofWire;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.task.CanonicalTaskRequests;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.LanceRealtimeHistoryReadSelection;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Original immutable history task construction, not an assertion of deployed provider qualification. */
class RealtimeHistoryTaskShapeTest {
    private static final String ROOT = "s3://acceptance/table";
    private static final String SCOPE = "a".repeat(64);
    private static final String MEMBERSHIP = "b".repeat(64);
    private static final String MANIFEST = "c".repeat(64);
    private static final String SCHEMA = "d".repeat(64);
    private static final long MIB = 1024L * 1024L;

    @Test
    void buildsTheOriginalWholeStageReadWithItsAdmittedGrantAndManifest() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
        var split = stage(catalog);
        var plan = plan();
        assertEquals(List.of("id"), NativeDatasetReadPlanCodec.physicalProjection(plan).requireHistorySplit(split));
        var now = Instant.now();
        var session = new QuerySession("history-read", Map.of(),
                new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant-a", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture());
        var lease = ReadRequest.snapshot(new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "history"), 1),
                MANIFEST, "owner", session.queryId(), List.of("id"), "coordinator", "original", 1,
                now.plusSeconds(60));
        var grant = StageResourceGrant.newBuilder().setGrantId("original-stage").setCpuSlots(1)
                .setNativeMemoryBytes(256 * MIB).setShuffleBufferBytes(16 * MIB)
                .setObjectStoreReadBytes(128 * MIB).build();
        var prepared = DatasetReadPageTasks.realtimeHistory(session, plan.toByteArray(), split, MANIFEST, 1216,
                grant, lease, List.of(), now);
        var task = org.pangrova.execution.context.TaskDispatchAuthority.bind(prepared, () -> 7, null).taskRequest();
        CanonicalTaskRequests.validateForAdmission(task);
        assertEquals(TaskKind.TASK_KIND_READ, task.getTaskKind());
        assertEquals(grant.toBuilder().setGrantId(task.getAttempt().getTaskId() + ":grant").build(),
                task.getResourceGrant());
        assertEquals(split, task.getSplits(0));
        assertEquals(ByteString.copyFrom(HexFormat.of().parseHex(MANIFEST)), task.getSourceManifestSha256());
        var selection = split.getFileDetail().getLanceRealtimeHistory();
        var wire = RealtimeHistoryTaskProofWire.request(task, selection);
        assertEquals(RealtimeHistoryTaskProofWire.selectionSha256(selection),
                wire.getProveHistoryRead().getSelectionSha256());
        assertEquals(task.getSourceManifestSha256(), wire.getProveHistoryRead().getSourceManifestSha256());
    }

    private static Plan plan() {
        var id = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var schema = NamedStruct.newBuilder().addNames("id").setStruct(Type.Struct.newBuilder().addTypes(id));
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().addNames("id")
                        .setInput(Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                                .setNamedTable(ReadRel.NamedTable.newBuilder()
                                        .addAllNames(List.of("lake", "raw", "source"))))))).build();
    }

    private static DataSplit stage(CatalogExecutionBinding catalog) {
        var base = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "instance", 1),
                "tenant-a", "uuid", 1, ROOT, 2, "_pangrova/prepared/" + MEMBERSHIP + ".manifest",
                HexFormat.of().parseHex(MANIFEST), HexFormat.of().parseHex(SCHEMA), 1024, "V2", MEMBERSHIP, 1, SCOPE);
        var source = new CdcSourceIncarnation("kafka", "original-training-history");
        var selection = new RealtimeEventHistoryAuthority.Selection(
                new SourceTableKey("tenant-a", new SchemaTableName("raw", "source")), base,
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("history-owner")),
                Sha256Digests.sha256Hex("commit-fixture"), "training-events", "checkpoint-fixture", source);
        String fragment = Sha256Digests.sha256Hex("fragment");
        String path = "_pangrova/realtime-staging/fixture/fragment-" + fragment + ".arrow";
        String shard = CdcEventIdentity.shardId(selection.source(), "training-events", 0).toString().replace("-", "");
        var stage = new RealtimeEventHistoryAuthority.Stage(Sha256Digests.sha256Hex("stage"), fragment,
                "original-store", shard, 1, 1, "training-events", 0, 0, 2, 2,
                new ExactObjectRevision(StorageType.S3, SCOPE, "table/" + path, "stage-version", 64), 4096);
        var manifest = new CatalogObjectMembership.ExactReceipt(ROOT + "/" + base.manifestRelativePath(),
                new ExactObjectRevision(StorageType.S3, SCOPE, "table/" + base.manifestRelativePath(),
                        "base-version", 1024), MANIFEST);
        String memberPath = "_versions/history";
        var physical = new CatalogObjectMembership.ExactReceipt(ROOT + "/" + memberPath,
                new ExactObjectRevision(StorageType.S3, SCOPE, "table/" + memberPath, "member", 128),
                Sha256Digests.sha256Hex(memberPath));
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        String digest = CatalogObjectMembership.retained(scope, List.of(physical.toMembershipReceipt(scope))
                .iterator()).digest(scope);
        var wire = LanceRealtimeHistoryReadSelection.newBuilder()
                .setStage(NativeRealtimeHistoryReadCodec.stage(selection, stage, catalog))
                .setManifest(NativeRealtimeHistoryReadCodec.manifest(base, manifest))
                .addMembers(NativeRealtimeHistoryReadCodec.member(base, physical, true))
                .setPhysicalCohortSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(digest))))
                .addPhysicalProjection("id").build();
        return NativeRealtimeHistoryReadCodec.split("lake.raw.source", wire, catalog);
    }
}
