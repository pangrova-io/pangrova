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
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.DatasetRealtimeHistorySelector;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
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
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.RealtimeHistoryTaskProofWire;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.LanceRealtimeHistoryReadSelection;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;

import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Original immutable history task construction, not an assertion of deployed provider qualification. */
class RealtimeHistoryTaskShapeTest {
    private static final String ROOT = "s3://acceptance/table";
    private static final String SCOPE = "a".repeat(64);
    private static final String MEMBERSHIP = "b".repeat(64);
    private static final String MANIFEST = "c".repeat(64);
    private static final String SCHEMA = "d".repeat(64);
    private static final long MIB = 1024L * 1024L;

    @Test
    void indexProgressRequiresTheExactPhysicalMembersOfEachFrozenGeneration() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
        var split = stage(catalog, 0).split();
        var first = NativeRealtimeHistoryReadCodec.indexProgress(indexed(split, ""));
        assertEquals(2, first.baseVersion());
        assertEquals(1, first.shardVersion());
        assertEquals(1, first.writerEpoch());
        assertEquals(2, first.indexedSstables());
        var next = stage(catalog, 0, 1, List.of("id")).split();
        var later = NativeRealtimeHistoryReadCodec.indexProgress(indexed(next, ""));
        assertEquals(first.shardScopeSha256(), later.shardScopeSha256());
        assertEquals(2, later.shardVersion());
        assertEquals(first, NativeRealtimeHistoryReadCodec.indexProgress(indexed(split, "")));
        var wire = indexed(split, "").getFileDetail().getLanceRealtimeHistory();
        var other = wire.toBuilder().setStage(wire.getStage().toBuilder().setEventStoreIncarnation("other")).build();
        var changed = NativeRealtimeHistoryReadCodec.split("lake.raw.source", other, catalog);
        assertNotEquals(first.shardScopeSha256(), NativeRealtimeHistoryReadCodec.indexProgress(changed)
                .shardScopeSha256());
        assertThrows(IllegalArgumentException.class, () -> NativeRealtimeHistoryReadCodec.indexProgress(split));
        for (String missing : List.of("page_lookup.lance", "page_data.lance", "bloom_filter.bin")) {
            var incomplete = indexed(split, missing);
            assertThrows(IllegalArgumentException.class, () -> NativeRealtimeHistoryReadCodec.indexProgress(incomplete));
        }
    }

    private static DataSplit indexed(DataSplit original, String misplaced) {
        var selection = original.getFileDetail().getLanceRealtimeHistory();
        var base = NativeRealtimeHistoryReadCodec.requireSelection(selection, original.getCatalog()).source();
        var wire = selection.toBuilder().clearMembers();
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var members = new java.util.ArrayList<CatalogObjectMembership.ExactReceipt>();
        var paths = new java.util.TreeSet<String>();
        for (String name : List.of("_versions/1.manifest", "_pk_index/page_data.lance",
                "_pk_index/page_lookup.lance", "bloom_filter.bin")) {
            paths.add("shard/a/" + name);
            paths.add((!misplaced.isEmpty() && name.endsWith(misplaced) ? "shard/c/" : "shard/b/") + name);
        }
        for (var path : paths) {
            var physical = new CatalogObjectMembership.ExactReceipt(ROOT + "/" + path,
                    new ExactObjectRevision(StorageType.S3, SCOPE, "table/" + path, "member", 128),
                    Sha256Digests.sha256Hex(path));
            members.add(physical);
            wire.addMembers(NativeRealtimeHistoryReadCodec.member(base, physical, path.endsWith(".manifest")));
        }
        var digest = CatalogObjectMembership.retained(scope,
                members.stream().map(member -> member.toMembershipReceipt(scope)).iterator()).digest(scope);
        wire.setPhysicalCohortSha256(selection.getPhysicalCohortSha256().toBuilder()
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(digest))));
        return NativeRealtimeHistoryReadCodec.split("lake.raw.source", wire.build(), original.getCatalog());
    }

    @Test
    void buildsTheOriginalWholeStageReadWithItsAdmittedGrantAndManifest() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
        var split = stage(catalog, 0).split();
        var plan = plan();
        assertEquals(List.of("id"), NativeDatasetReadPlanCodec.physicalProjection(plan).requireHistorySplit(split));
        var now = Instant.now();
        var session = new QuerySession("history-read", Map.of(),
                new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant-a", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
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

    @Test
    void reopensTheExactPreviouslySealedWholeStageWithoutPreparingTheNextVersion() {
        var now = Instant.parse("2028-01-01T00:00:00Z");
        var horizon = now.plusSeconds(120);
        var clock = Clock.fixed(now, ZoneOffset.UTC);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
        var stage = stage(catalog, horizon.toEpochMilli());
        var holds = new AtomicInteger();
        var prior = historyRead(catalog, stage, now, horizon, 1, holds);
        var current = historyRead(catalog, stage, now, horizon, 2, holds);
        var recorded = new SealedStage(prior, stage.split());
        var lifecycle = (TrainingDatasetLifecycleStore) Proxy.newProxyInstance(
                TrainingDatasetLifecycleStore.class.getClassLoader(),
                new Class<?>[] {TrainingDatasetLifecycleStore.class}, (ignored, method, arguments) -> {
                    if (!method.getName().equals("physicalManifests")) throw new AssertionError(method.getName());
                    return recorded;
                });

        var old = recorded.checkpoint();
        var missing = assertThrows(IllegalStateException.class, () ->
                DatasetRealtimeHistoryManifest.reopen(current, lifecycle, clock, old.planSha256()));
        assertEquals("No sealed original physical Dataset manifest", missing.getMessage());
        assertEquals(0, recorded.memberReads.get());

        var reopened = DatasetRealtimeHistoryManifest.reopen(prior, lifecycle, clock, old.planSha256());
        assertEquals(old, reopened.manifest().begin().orElseThrow());
        var member = reopened.requireMember(Optional.of(old));
        assertEquals(stage.split(), member.descriptor().split());
        assertEquals(old.memberId(), member.id());
        assertEquals(1, recorded.memberReads.get());
        // The failed header lookup revalidated the new hold; successful reopen validates its original hold twice.
        assertEquals(3, holds.get());
    }

    @Test
    void bindsOwnImmutableStageRevisionAcrossReopenAndProtectedProjections() {
        var now = Instant.parse("2028-01-01T00:00:00Z");
        var horizon = now.plusSeconds(120);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
        var first = stage(catalog, horizon.toEpochMilli(), 0, List.of("id"));
        var second = stage(catalog, horizon.toEpochMilli(), 1, List.of("id"));
        var projected = stage(catalog, horizon.toEpochMilli(), 0, List.of("id", "sequence"));
        assertEquals(first.authority().commitFingerprint(), second.authority().commitFingerprint());
        var base = SourceSnapshotCodec.encode(first.authority().base(), catalog);
        assertEquals(base, SourceSnapshotCodec.encode(second.authority().base(), catalog));
        assertEquals(base, SourceSnapshotCodec.encode(projected.authority().base(), catalog));
        assertEquals("2", first.split().getSourceSnapshot());
        assertEquals("2", second.split().getSourceSnapshot());
        assertEquals("2", projected.split().getSourceSnapshot());
        assertNotEquals(first.split(), projected.split());

        var original = boundLineage(catalog, first, now, horizon, 1);
        var next = boundLineage(catalog, second, now, horizon, 2);
        var otherProjection = boundLineage(catalog, projected, now, horizon, 3);
        assertNotEquals(original.sourceSnapshot(), next.sourceSnapshot());
        assertEquals(original, otherProjection);
    }

    private static QueryLineageMetadata.Dataset boundLineage(CatalogExecutionBinding catalog,
            HistoryStage fixture, Instant now, Instant horizon, long datasetVersion) {
        var read = historyRead(catalog, fixture, now, horizon, datasetVersion, new AtomicInteger());
        var sealed = new SealedStage(read, fixture.split());
        var lifecycle = (TrainingDatasetLifecycleStore) Proxy.newProxyInstance(
                TrainingDatasetLifecycleStore.class.getClassLoader(),
                new Class<?>[] {TrainingDatasetLifecycleStore.class}, (ignored, method, arguments) -> {
                    if (!method.getName().equals("physicalManifests")) throw new AssertionError(method.getName());
                    return sealed;
                });
        var checkpoint = sealed.checkpoint();
        var reopened = DatasetRealtimeHistoryManifest.reopen(read, lifecycle, Clock.fixed(now, ZoneOffset.UTC),
                checkpoint.planSha256());
        var stage = reopened.requireMember(Optional.of(checkpoint)).descriptor();
        var original = read.read();
        var session = original.session();
        var lease = ReadRequest.snapshot(original.version().definition().key(),
                original.version().readManifestSha256().orElseThrow(), "owner", session.queryId(),
                original.version().definition().columns(), "coordinator", "original", 1, now.plusSeconds(60));
        var grant = StageResourceGrant.newBuilder().setGrantId("original-stage").setCpuSlots(1)
                .setNativeMemoryBytes(256 * MIB).setShuffleBufferBytes(16 * MIB)
                .setObjectStoreReadBytes(128 * MIB).build();
        var prepared = DatasetReadPageTasks.realtimeHistory(session, original.relation().planBytes(), stage.split(),
                reopened.manifest().sha256(), DatasetRealtimeHistoryManifest.readBytes(stage.split()), grant, lease,
                List.of(), now);
        var task = org.pangrova.execution.context.TaskDispatchAuthority.bind(prepared, () -> 7, null).taskRequest();
        CanonicalTaskRequests.validateForAdmission(task);
        assertEquals(fixture.split(), task.getSplits(0));
        var state = new QueryStateMachine();
        DatasetReadLineage.bindRetainedHistory(state, task, stage);
        var expected = new QueryLineageMetadata.Dataset("pangrova", "lake.raw.source", List.of(),
                new SourceSnapshot("lance", "realtime-history-stage-v1:" + stage.locator().revisionSha256()));
        assertEquals(new QueryLineageMetadata(List.of(expected), List.of()), state.lineageMetadata());
        return state.lineageMetadata().inputs().get(0);
    }

    private static TrainingDatasetStatementService.RetainedHistoryRead historyRead(
            CatalogExecutionBinding catalog, HistoryStage stage, Instant now, Instant horizon, long datasetVersion,
            AtomicInteger holds) {
        var authority = stage.authority();
        var base = SourceSnapshotCodec.publication(
                stage.split().getFileDetail().getLanceRealtimeHistory().getStage().getAcceptedBase(), catalog);
        var sourceName = new QualifiedTableName("lake", "raw", "source");
        var selector = new DatasetRealtimeHistorySelector(sourceName.toString(), base.identity(), SCOPE,
                authority.commitFingerprint(), authority.stream(), authority.checkpoint(), authority.source());
        var id = new TrainingDatasetId("tenant-a", "lake", "ml", "history");
        var columns = stage.split().getFileDetail().getLanceRealtimeHistory().getPhysicalProjectionList();
        var intent = new Intent("owner", DeferredAuthorizationScope.raw(
                sourceName, Set.copyOf(columns), new QualifiedTableName("lake", "ml", "history")));
        String catalogSha = Sha256Digests.sha256Hex(catalog.toByteArray());
        var schema = new byte[] {1};
        var source = new TrainingDatasetLifecycleStore.Source(selector.sourceId(), "2", "LANCE", base.tableId(),
                ROOT, base.identity().schemaSha256());
        var definition = new Definition(new Key(id, datasetVersion), source, columns,
                Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema), horizon,
                "original-pin-" + datasetVersion, TrainingDatasetReadStrategy.SNAPSHOT, catalogSha);
        String readIdentity = "lance-v1:" + base.identity().membershipId() + ":" + base.identity().manifestSha256();
        var publication = new TrainingDatasetLifecycleStore.SnapshotPublication(
                Sha256Digests.sha256Hex("published-history-" + datasetVersion), readIdentity, now);
        var version = new TrainingDatasetLifecycleStore.Version(definition, TrainingDatasetState.PUBLISHED,
                TrainingDatasetPinState.PINNED, Optional.of(intent),
                Optional.empty(), Optional.empty(), Optional.of(publication));
        var hold = new DatasetSourceHold(source, catalogSha, readIdentity, definition.pinOwner());
        var session = new QuerySession("history-read", Map.of(),
                new UserIdentity("owner", Set.of(), Map.of(), now), "tenant-a", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        byte[] plan = plan(columns).toByteArray();
        var graph = new AuthorizedStageGraph(StageTerminalPurpose.QUERY_RESULT,
                List.of(new AuthorizedStageGraph.SerializedStage(0, 1, "OUTPUT",
                        new SerializedPlanFragment(plan, List.of()), List.of(), columns,
                        List.of(), List.of(), 0, 0)), List.of());
        var relation = new AuthorizedRelation(plan, List.of(), columns, columns.stream().map(c -> "BIGINT").toList(),
                Sha256Digests.sha256Hex(plan), true, Map.of(), Map.of(), graph);
        var read = new TrainingDatasetStatementService.SnapshotRead(version, session,
                "SELECT " + String.join(", ", columns) + " FROM lake.raw.source",
                intent, relation, List.of(new TrainingDatasetLifecycleStore.SourceHoldStatus(
                        hold, TrainingDatasetPinState.PINNED)), candidate -> {
                            assertEquals(hold, candidate);
                            holds.incrementAndGet();
                        });
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", ROOT), "", Set.of("tenant-a"));
        return new TrainingDatasetStatementService.RetainedHistoryRead(read, authority, selector,
                SessionContextConverter.toConnectorSession(session, "lake", "raw"), descriptor, catalog);
    }

    private static final class SealedStage implements DatasetPhysicalManifest.Store {
        private final Key key;
        private final Intent intent;
        private final DatasetPhysicalManifest.Header header;
        private final DatasetPhysicalManifest.Page page;
        private final AtomicInteger memberReads = new AtomicInteger();

        private SealedStage(TrainingDatasetStatementService.RetainedHistoryRead history, DataSplit split) {
            var read = history.read();
            key = read.version().definition().key();
            intent = read.intent();
            var member = new DatasetPhysicalManifest.MemberVerifier(read.version(), SCOPE, history.selector(),
                    read.members().get(0).hold()).enroll(split);
            var identity = DatasetPhysicalManifest.PlanIdentity.forVersion(read.version(),
                    read.relation().effectivePlanDigest(), SCOPE);
            var digest = identity.begin(1);
            Sha256Digests.updateUtf8Frame(digest, member.memberId());
            var plan = HexFormat.of().formatHex(digest.digest());
            header = new DatasetPhysicalManifest.Header(plan, identity.logicalManifestSha256(), SCOPE, 1);
            page = DatasetPhysicalManifest.Page.of(plan, 0, "", List.of(member));
        }

        DatasetPhysicalSplitPlan.Checkpoint checkpoint() {
            return new DatasetPhysicalSplitPlan.Checkpoint(header.planSha256(), page.lastMemberId(), -1);
        }

        @Override
        public Optional<DatasetPhysicalManifest.Header> find(Key requested, Intent owner, Instant time) {
            assertEquals(intent, owner);
            return key.equals(requested) ? Optional.of(header) : Optional.empty();
        }

        @Override
        public Optional<DatasetPhysicalManifest.LocatedPage> page(Key requested, Intent owner,
                String plan, String previous, Instant time) {
            assertEquals(key, requested);
            assertEquals(intent, owner);
            assertEquals(header.planSha256(), plan);
            assertEquals("", previous);
            return Optional.of(new DatasetPhysicalManifest.LocatedPage(page, true));
        }

        @Override
        public Optional<DatasetPhysicalManifest.LocatedPage> pageContaining(Key requested, Intent owner,
                String plan, String member, Instant time) {
            assertEquals(page.lastMemberId(), member);
            memberReads.incrementAndGet();
            return page(requested, owner, plan, "", time);
        }

        @Override
        public DatasetPhysicalManifest.Header seal(Key requested, Intent owner, DatasetPhysicalManifest.Header plan,
                DatasetPhysicalManifest.Pages pages, Instant time) {
            throw new AssertionError("A history checkpoint cannot seal a plan");
        }

        @Override
        public Optional<DatasetPhysicalManifest.Header> resumePrepared(Key key, Intent intent,
                String scope, Clock clock) {
            throw new AssertionError("A checkpoint must only read a sealed manifest");
        }

        @Override
        public DatasetPhysicalManifest.Header sealMembers(Key requested, Intent owner, String scope,
                DatasetPhysicalManifest.Members enumerate, Clock clock) {
            throw new AssertionError("A history checkpoint cannot begin source observation");
        }
    }

    private static Plan plan() {
        return plan(List.of("id"));
    }

    private static Plan plan(List<String> columns) {
        var value = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var fields = Type.Struct.newBuilder();
        columns.forEach(ignored -> fields.addTypes(value));
        var schema = NamedStruct.newBuilder().addAllNames(columns).setStruct(fields);
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().addAllNames(columns)
                        .setInput(Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                                .setNamedTable(ReadRel.NamedTable.newBuilder()
                                        .addAllNames(List.of("lake", "raw", "source"))))))).build();
    }

    private record HistoryStage(DataSplit split, RealtimeEventHistoryAuthority.Selection authority) { }

    private static HistoryStage stage(CatalogExecutionBinding catalog, long retainedThrough) {
        return stage(catalog, retainedThrough, 0, List.of("id"));
    }

    private static HistoryStage stage(CatalogExecutionBinding catalog, long retainedThrough, int ordinal,
            List<String> projection) {
        var base = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "instance", 1),
                "tenant-a", "uuid", 1, ROOT, 2, "_pangrova/prepared/" + MEMBERSHIP + ".manifest",
                HexFormat.of().parseHex(MANIFEST), HexFormat.of().parseHex(SCHEMA), 1024, "V2", MEMBERSHIP, 1, SCOPE);
        var source = new CdcSourceIncarnation("kafka", "original-training-history");
        var selection = new RealtimeEventHistoryAuthority.Selection(
                new SourceTableKey("tenant-a", new SchemaTableName("raw", "source")), base,
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("history-owner")),
                Sha256Digests.sha256Hex("commit-fixture"), "training-events", "checkpoint-fixture", source);
        String fragment = Sha256Digests.sha256Hex("fragment-" + ordinal);
        String path = "_pangrova/realtime-staging/fixture/fragment-" + fragment + ".arrow";
        String shard = CdcEventIdentity.shardId(selection.source(), "training-events", 0).toString().replace("-", "");
        var stage = new RealtimeEventHistoryAuthority.Stage(Sha256Digests.sha256Hex("stage-" + ordinal), fragment,
                "original-store", shard, ordinal + 1, 1, "training-events", 0, ordinal * 2L, (ordinal + 1) * 2L, 2,
                new ExactObjectRevision(StorageType.S3, SCOPE, "table/" + path, "stage-version", 64), 4096);
        var manifest = new CatalogObjectMembership.ExactReceipt(ROOT + "/" + base.manifestRelativePath(),
                new ExactObjectRevision(StorageType.S3, SCOPE, "table/" + base.manifestRelativePath(),
                        "base-version", 1024), MANIFEST);
        String memberPath = "_versions/history-" + ordinal;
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
                .addAllPhysicalProjection(projection).setImmutableRetentionUntilEpochMs(retainedThrough).build();
        return new HistoryStage(NativeRealtimeHistoryReadCodec.split("lake.raw.source", wire, catalog), selection);
    }
}
