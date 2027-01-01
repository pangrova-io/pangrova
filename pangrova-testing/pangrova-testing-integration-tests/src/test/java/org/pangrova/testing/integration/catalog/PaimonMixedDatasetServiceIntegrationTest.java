package org.pangrova.testing.integration.catalog;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.feature.DatasetSnapshotReadAssertions;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.event.MetadataEventDispatcher;
import org.pangrova.metadata.schema.SchemaEvolutionValidator;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.PublishTrainingDatasetStatement;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.bootstrap.MetaDatasetReleaseFixture;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.testing.testkit.constants.TestObservability;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real Meta-backed Stage derivation and Dataset publication, with no simulated data endpoint. */
@Isolated
class PaimonMixedDatasetServiceIntegrationTest {
    private static final String TENANT = "tenant-a";

    @TempDir Path directory;

    @org.junit.jupiter.api.Tag("native-runtime-owner")
    @Test
    @Timeout(180)
    void originalStageWorkerVersionsDriveOrdinaryDerivedDatasetPublication() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", session -> {
            var journal = DatasetStageDerivationFixture.journal(session);
            try (var meta = MetaFileFixture.datasetStage(directory, journal.revisionScopeSha256())) {
                var endpoint = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
                endpoint.start();
                try {
                    meta.startControlPlane(endpoint.getAddress().getPort());
                    verifyStageDerivation(meta, directory, session);
                } finally {
                    endpoint.stop(0);
                }
            }
        });
    }

    private static void verifyStageDerivation(MetaFileFixture meta, Path directory, S3SdkWireFixture.Session session)
            throws Exception {
        var warehouse = Files.createDirectory(directory.resolve("iceberg"));
        var ice = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", warehouse.toString()), "", Set.of(TENANT));
        var iceberg = new HadoopCatalog(new Configuration(), warehouse.toString());
        iceberg.createNamespace(Namespace.of("raw"));
        iceberg.createNamespace(Namespace.of("ml"));
        var table = iceberg.createTable(TableIdentifier.of("raw", "labels"),
                new Schema(Types.NestedField.optional(1, "id", Types.LongType.get())));
        append(table, "first", 7L);
        String icebergSnapshot = Long.toString(table.currentSnapshot().snapshotId());
        var projection = new MetaCatalogDeploymentProjection();
        assertThat(CatalogInstallationFixtures.prepare(projection, List.of(ice), 8).publish()).isTrue();
        try (var cache = new TieredMetadataCache(); var events = new MetadataEventDispatcher();
                var transport = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
            var registry = new CatalogRegistry(projection, descriptor ->
                    new ConnectorCatalogHandle(descriptor, new IcebergConnector(descriptor.name(), iceberg)),
                    events, MetaDatasetReleaseFixture.maintenance(meta));
            try {
                registry.initialize();
                assertThat(registry.reconcileVerifiedRoster(List.of(ice), 8, cache).loadFailed()).isEmpty();
                runStage(meta, session, registry, cache, events, transport, icebergSnapshot);
            } finally {
                registry.shutdown();
            }
        }
    }

    private static void runStage(MetaFileFixture meta, S3SdkWireFixture.Session session, CatalogRegistry registry,
            TieredMetadataCache cache, MetadataEventDispatcher events, RemoteTaskDispatcher transport,
            String icebergSnapshot) throws Exception {
        var access = meta.authorization();
        var metadata = new CatalogMetadata(registry, cache, events, new SchemaEvolutionValidator());
        var compiler = new SqlCompiler().withSessionPlanner((scope, revision) -> new PangrovaPlanner(
                new MetadataSchemaBuilder(metadata, registry).buildRootSchema(scope),
                List.of(scope.getCatalog().orElseThrow(), scope.getSchema().orElseThrow())));
        var tracker = new CoordinatorTaskTracker();
        var dispatch = new QueryDispatcher(QueryDispatcherContext.withDefaults(compiler,
                new AccessControlEnforcer(access), new ColumnMaskApplier(access), new RowFilterApplier(access),
                transport, new TaskScheduler(new LoadBalancedStrategy(), ignored -> Optional.empty()),
                new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry()), tracker, registry, null, null, 0),
                new StatementDispatcher(new StatementDispatcherContext(null, List.of(), List.of(), access)));
        String queryId = "mixed-dataset-service-create";
        var state = new QueryStateMachine();
        var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(queryId));
        var caller = new QuerySession(queryId, Map.of("catalog", "lake", "schema", "ml"),
                new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(authority);
        try {
            verifyStageDerivedPublication(meta, MetaDatasetReleaseFixture.lifecycle(meta), registry, dispatch,
                    caller, Instant.now().truncatedTo(ChronoUnit.MILLIS).plusSeconds(120), icebergSnapshot,
                    new StageHttpAdmission(session, tracker));
        } finally {
            state.tryTransition(QueryState.CANCELLED);
            tracker.sealQueryIssuance(queryId);
            authority.cleanupMetadata().requireSuccess();
            tracker.retireQueryIssuance(queryId);
        }
    }

    private static void append(Table table, String name, long value) throws Exception {
        var writer = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/" + name + ".parquet"))
                .schema(table.schema()).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", value);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static void verifyStageDerivedPublication(MetaFileFixture meta, TrainingDatasetLifecycleStore store,
            CatalogRegistry registry,
            QueryDispatcher dispatch, QuerySession caller, Instant horizon, String snapshot,
            StageHttpAdmission http) throws Exception {
        var storage = http.storage();
        DatasetStageDerivationFixture.exercise(meta, storage, horizon.plusSeconds(30),
                (proofs, original, outputs, grants) -> {
                    var config = new TrainingDatasetStatementService.ExportStorage("file:/unused-export",
                            ignored -> Optional.empty(),
                            org.pangrova.coordinator.feature.DatasetPhysicalServingPolicy.unavailable(),
                            0, Optional.empty(), Optional.of(proofs));
                    var service = TrainingDatasetStatementService.catalogExports(
                            MetaDatasetReleaseFixture.catalog(meta), store, MetaDatasetReleaseFixture.exports(meta),
                            meta.authorization(), dispatch::compileAuthorizedRelation,
                            new SnapshotGenerationSplitPlanner(registry), config, registry,
                            ignored -> { throw new AssertionError("Fixture uses literal storage identity"); },
                            Optional.empty());
                    var sourceName = Identifier.of("lake", "ml", "source_media");
                    var targetName = Identifier.of("lake", "ml", "derived_media");
                    String inputDefinition = mediaDatasetDefinition(horizon, snapshot, original).toString();
                    service.create(new CreateTrainingDatasetStatement(sourceName, 1, false, inputDefinition), caller);
                    var source = service.publish(new PublishTrainingDatasetStatement(sourceName, 1), caller);
                    var sourceKey = source.definition().key();
                    var sourceRoot = store.externalMedia(sourceKey).orElseThrow();
                    var sourceBytes = DatasetSnapshotReadAssertions.externalMediaWindow(service, sourceKey, caller,
                            source.readManifestSha256().orElseThrow(), sourceRoot.sha256(), original.memberId(),
                            original.offset(), Math.toIntExact(original.length()));
                    assertThat(new String(sourceBytes, java.nio.charset.StandardCharsets.UTF_8)).isEqualTo("raw-labels");
                    String feedback = "adjusted";
                    var approvalTime = Instant.now();
                    var annotationId = java.util.UUID.randomUUID();
                    var targetMedia = new DatasetExternalMediaAnnotation.Target(
                            source.readManifestSha256().orElseThrow(), sourceRoot.sha256(), original.memberId(),
                            original.offset(), original.length(), "8".repeat(64));
                    var submission = new DatasetExternalMediaAnnotation.Command(java.util.UUID.randomUUID(),
                            annotationId, null, DatasetExternalMediaAnnotation.Action.SUBMIT, targetMedia,
                            Sha256Digests.sha256Hex(feedback));
                    store.appendExternalMediaAnnotation(sourceKey, submission, "stage-fixture-annotator", approvalTime);
                    var approval = new DatasetExternalMediaAnnotation.Command(java.util.UUID.randomUUID(),
                            annotationId, submission.eventId(), DatasetExternalMediaAnnotation.Action.APPROVE,
                            targetMedia, submission.annotationSha256());
                    DatasetStagePublicHttpAssertions.approve(meta, storage, service, dispatch, http.tracker(),
                            new DatasetStagePublicHttpAssertions.PublishedMedia(source, sourceRoot), approval);
                    String originalLabels = new String(sourceBytes, java.nio.charset.StandardCharsets.UTF_8);
                    var derived = outputs.write("derived", feedback + originalLabels.substring("raw".length()));
                    var target = mediaDatasetDefinition(horizon, snapshot, derived);
                    var recipe = target.putObject("external_media_derivation").put("programVersion", "labels-v1")
                            .put("programSha256", "1".repeat(64)).put("parametersSha256", "2".repeat(64))
                            .putNull("modelSha256").putNull("supersedes")
                            .put("outputSchemaSha256", source.definition().outputSchemaSha256());
                    recipe.putObject("outputMembers").put(derived.memberId(), derived.objectSha256());
                    var input = recipe.putObject("original").put("catalog", "lake").put("schema", "ml")
                            .put("dataset", "source_media").put("version", 1)
                            .put("manifestSha256", source.readManifestSha256().orElseThrow())
                            .put("mediaRootSha256", "3".repeat(64));
                    service.create(new CreateTrainingDatasetStatement(targetName, 1, false, target.toString()), caller);
                    var failed = TrainingDatasetStatementService.key(targetName, 1, caller);
                    assertThatThrownBy(() -> service.publish(new PublishTrainingDatasetStatement(targetName, 1),
                            caller)).isInstanceOf(RuntimeException.class).hasMessageContaining("media");
                    assertThat(store.externalMedia(failed)).isEmpty();

                    input.put("mediaRootSha256", sourceRoot.sha256());
                    recipe.putArray("annotationApprovals").addObject().put("annotationId", annotationId.toString())
                            .put("eventId", approval.eventId().toString())
                            .put("annotationSha256", approval.annotationSha256());
                    service.create(new CreateTrainingDatasetStatement(targetName, 2, false, target.toString()), caller);
                    var result = service.publish(new PublishTrainingDatasetStatement(targetName, 2), caller);
                    var resultKey = result.definition().key();
                    var targetRoot = store.externalMedia(resultKey).orElseThrow();
                    String manifest = result.readManifestSha256().orElseThrow();
                    var targetBytes = DatasetSnapshotReadAssertions.externalMediaWindow(service, resultKey, caller,
                            manifest, targetRoot.sha256(), derived.memberId(), derived.offset(),
                            Math.toIntExact(derived.length()));
                    assertThat(new String(targetBytes, java.nio.charset.StandardCharsets.UTF_8))
                            .isEqualTo("adjusted-labels");
                    int beforeWrongRoot = storage.wire().requests().size();
                    assertThatThrownBy(() -> DatasetSnapshotReadAssertions.externalMediaWindow(
                            service, resultKey, caller, manifest, sourceRoot.sha256(), derived.memberId(),
                            derived.offset(), 1)).hasMessageContaining("original verified root");
                    assertThat(storage.wire().requests()).hasSize(beforeWrongRoot);
                    assertThat(targetRoot.members()).singleElement()
                            .satisfies(member -> assertThat(member.object()).isEqualTo(derived.object()));
                    assertThat(store.externalMediaApprovalChainAvailable(resultKey,
                            result.readManifestSha256().orElseThrow(), Instant.now())).isTrue();
                    assertThat(service.publish(new PublishTrainingDatasetStatement(targetName, 2), caller))
                            .isEqualTo(result);
                    long authorized = grants.authorizationRevision();
                    grants.change(false, "STORAGE_PROFILE", DatasetStageDerivationFixture.PROFILE,
                            "dataset-owner", "READ_STORAGE_PROFILE");
                    assertThat(grants.authorizationRevision()).isEqualTo(authorized + 1);
                    recipe.put("programVersion", "labels-v2");
                    recipe.putObject("supersedes").put("catalog", "lake").put("schema", "ml")
                            .put("dataset", "derived_media").put("version", 2)
                            .put("manifestSha256", result.readManifestSha256().orElseThrow())
                            .put("mediaRootSha256", targetRoot.sha256());
                    service.create(new CreateTrainingDatasetStatement(targetName, 3, false, target.toString()), caller);
                    assertThatThrownBy(() -> service.publish(new PublishTrainingDatasetStatement(targetName, 3),
                            caller)).hasMessageContaining("READ_STORAGE_PROFILE");
                    assertThat(store.externalMedia(TrainingDatasetStatementService.key(targetName, 3, caller))).isEmpty();
                    assertThat(store.externalMedia(sourceKey)).contains(sourceRoot);
                    assertThatThrownBy(() -> service.publish(new PublishTrainingDatasetStatement(targetName, 2),
                            caller)).hasMessageContaining("READ_STORAGE_PROFILE");
                    grants.change(true, "STORAGE_PROFILE", DatasetStageDerivationFixture.PROFILE,
                            "dataset-owner", "READ_STORAGE_PROFILE");
                    assertThat(grants.authorizationRevision()).isEqualTo(authorized + 2);
                    assertThat(service.publish(new PublishTrainingDatasetStatement(targetName, 2), caller))
                            .isEqualTo(result);
                    var anchorStore = meta.anchors();
                    var activeAnchor = anchorStore.tryAcquireQuery("derived-active", MetaFileFixture.OWNER,
                            MetaFileFixture.INCARNATION, Duration.ofSeconds(60), TENANT).orElseThrow().anchor();
                    var preparingAnchor = anchorStore.tryAcquireQuery("derived-preparing", MetaFileFixture.OWNER,
                            MetaFileFixture.INCARNATION, Duration.ofSeconds(60), TENANT).orElseThrow().anchor();
                    var forbiddenAnchor = anchorStore.tryAcquireQuery("derived-forbidden", MetaFileFixture.OWNER,
                            MetaFileFixture.INCARNATION, Duration.ofSeconds(60), TENANT).orElseThrow().anchor();
                    var active = ReadRequest.snapshot(resultKey, manifest, "owner", activeAnchor.executionId(),
                            result.definition().columns(), activeAnchor.ownerId(), activeAnchor.ownerIncarnation(),
                            activeAnchor.fencingToken(), Instant.now().plusSeconds(45));
                    var preparing = ReadRequest.snapshot(resultKey, manifest, "owner", preparingAnchor.executionId(),
                            result.definition().columns(), preparingAnchor.ownerId(),
                            preparingAnchor.ownerIncarnation(), preparingAnchor.fencingToken(),
                            Instant.now().plusSeconds(45));
                    var forbidden = ReadRequest.snapshot(resultKey, manifest, "owner", forbiddenAnchor.executionId(),
                            result.definition().columns(), forbiddenAnchor.ownerId(),
                            forbiddenAnchor.ownerIncarnation(), forbiddenAnchor.fencingToken(),
                            Instant.now().plusSeconds(45));
                    var intent = result.intent().orElseThrow();
                    assertThat(store.prepareRead(active, intent, Instant.now()).state())
                            .isEqualTo(TrainingDatasetReadState.PREPARING);
                    assertThat(store.activateRead(active, Instant.now())).isTrue();
                    assertThat(store.requireCurrentSnapshotRead(active, Instant.now()).state())
                            .isEqualTo(TrainingDatasetReadState.ACTIVE);
                    assertThat(store.prepareRead(preparing, intent, Instant.now()).state())
                            .isEqualTo(TrainingDatasetReadState.PREPARING);
                    assertThat(store.requestCloseIfAuthorizationRevoked(active, Instant.now())).isEmpty();
                    var withdrawal = new DatasetExternalMediaAnnotation.Command(java.util.UUID.randomUUID(),
                            annotationId, approval.eventId(), DatasetExternalMediaAnnotation.Action.WITHDRAW,
                            targetMedia, approval.annotationSha256());
                    verifyWithdrawalFencesWaiter(meta, store, sourceKey, withdrawal, forbidden);
                    var denial = org.pangrova.security.api.exception.AuthorizationDeniedException.class;
                    assertThatThrownBy(() -> store.prepareRead(forbidden, intent, Instant.now()))
                            .isInstanceOf(denial);
                    assertThat(store.findRead(TENANT, forbidden.readId())).isEmpty();
                    assertThatThrownBy(() -> store.activateRead(preparing, Instant.now())).isInstanceOf(denial);
                    assertThatThrownBy(() -> store.requireCurrentSnapshotRead(active, Instant.now()))
                            .isInstanceOf(denial);
                    assertThat(store.requestCloseIfAuthorizationRevoked(active, Instant.now()).orElseThrow().state())
                            .isEqualTo(TrainingDatasetReadState.CLOSING);
                    assertThat(store.requestClose(TENANT, preparing.readId(), "owner", Instant.now())
                            .orElseThrow().state()).isEqualTo(TrainingDatasetReadState.CLOSING);
                    assertThat(anchorStore.releaseLocallyDrainedQuery(activeAnchor)).isTrue();
                    assertThat(anchorStore.releaseLocallyDrainedQuery(preparingAnchor)).isTrue();
                    assertThat(anchorStore.releaseLocallyDrainedQuery(forbiddenAnchor)).isTrue();
                    int beforeWithdrawn = storage.wire().requests().size();
                    assertThatThrownBy(() -> DatasetSnapshotReadAssertions.externalMediaWindow(
                            service, resultKey, caller, manifest, targetRoot.sha256(), derived.memberId(),
                            derived.offset(), 1)).hasMessageContaining("original retained media lineage and approvals");
                    assertThat(storage.wire().requests()).hasSize(beforeWithdrawn);
                    assertThat(DatasetSnapshotReadAssertions.externalMediaWindow(service, sourceKey, caller,
                            source.readManifestSha256().orElseThrow(), sourceRoot.sha256(), original.memberId(),
                            original.offset(), Math.toIntExact(original.length()))).isEqualTo(sourceBytes);
                    assertThatThrownBy(() -> service.publish(new PublishTrainingDatasetStatement(targetName, 2),
                            caller)).hasMessageContaining("original retained media lineage and approvals");
                    assertThat(service.publish(new PublishTrainingDatasetStatement(sourceName, 1), caller))
                            .isEqualTo(source);
                    assertThat(store.externalMedia(resultKey)).contains(targetRoot);
                    var inputFeedback = new DatasetStageReviewedRevisionAssertions.RetainedFeedbackInput(
                            sourceKey, sourceBytes, withdrawal);
                    var withdrawn = new DatasetStageReviewedRevisionAssertions.WithdrawnStageRelease(
                            resultKey, target, targetRoot);
                    DatasetStageReviewedRevisionAssertions.verify(
                            service, store, caller, storage, outputs, targetName, inputFeedback, withdrawn);
                    var correctionKey = TrainingDatasetStatementService.key(targetName, 4, caller);
                    var correction = store.find(correctionKey).orElseThrow();
                    DatasetStagePublicHttpAssertions.verify(meta, service, dispatch, http.tracker(), storage,
                            new DatasetStagePublicHttpAssertions.PublishedMedia(correction,
                                    store.externalMedia(correctionKey).orElseThrow()),
                            new DatasetStagePublicHttpAssertions.PublishedMedia(result, targetRoot),
                            new DatasetStagePublicHttpAssertions.PublishedMedia(source, sourceRoot));
                });
    }

    private static void verifyWithdrawalFencesWaiter(MetaFileFixture meta, TrainingDatasetLifecycleStore store,
            Key source, DatasetExternalMediaAnnotation.Command withdrawal, ReadRequest waiting) {
        var pending = MetaDatasetReleaseFixture.pendingAdmission(meta, waiting);
        var event = store.appendExternalMediaAnnotation(source, withdrawal, "stage-fixture-reviewer", Instant.now());
        assertThat(event.command()).isEqualTo(withdrawal);
        // No target version changed. A successful stale CAS here would consume a withdrawn original.
        assertThatThrownBy(pending::run).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Training Dataset refused DENIED");
        assertThat(store.findRead(TENANT, waiting.readId())).isEmpty();
    }

    private record StageHttpAdmission(S3SdkWireFixture.Session storage, CoordinatorTaskTracker tracker) {}

    private static com.fasterxml.jackson.databind.node.ObjectNode mediaDatasetDefinition(Instant horizon,
            String snapshot, org.pangrova.ai.control.feature.DatasetExternalMediaManifest.DeclaredMember member) {
        var json = CanonicalJsonMapper.createObjectNode().put("source_query", "SELECT id FROM lake.raw.labels")
                .put("retention_until_epoch_ms", horizon.toEpochMilli()).put("read_strategy", "SNAPSHOT");
        json.putObject("source_snapshots").put("lake.raw.labels", snapshot);
        json.putObject("schema").put("id", "BIGINT");
        json.putArray("lineage").add("lake.raw.labels");
        json.set("external_media", org.pangrova.common.json.JsonMapperFactory.create().valueToTree(
                new org.pangrova.ai.control.feature.DatasetExternalMediaManifest.Declaration(List.of(member))));
        return json;
    }
}
