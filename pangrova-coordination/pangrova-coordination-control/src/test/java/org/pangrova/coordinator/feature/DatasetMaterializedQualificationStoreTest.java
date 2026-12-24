package org.pangrova.coordinator.feature;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.RetainedSnapshotUse;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.enums.WriterFenceKind;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableCapabilities;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogHealthStatus;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.PublishTrainingDatasetStatement;
import org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metadata.api.catalog.CatalogArtifactProfileReference;
import org.pangrova.file.api.profile.CurrentStorageProfile;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import java.util.concurrent.atomic.AtomicInteger;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL lifecycle/generation integration; process-owned compiler and connector SPI are fixtures. */
class DatasetMaterializedQualificationStoreTest extends ContainerTestBase {
    private static final String TENANT = "qualification-tenant";
    private static final String PRINCIPAL = "dataset-owner";
    private static final String QUERY = "SELECT a.id AS id FROM lake.raw.a a JOIN lake.raw.b b ON a.id=b.id";
    private static final String ROOT = "file:/qualification/warehouse";
    private static final String UNION = "SELECT id FROM lake.raw.a UNION ALL SELECT id FROM lake.raw.b";

    @Test
    void ordinaryRetainedMaterializedCandidateBindsItsCompleteGenerationAndReopens() throws Exception {
        verify(MigratedPostgres.create());
    }

    @Test
    void publishedCandidateReopensItsBoundedOutputThroughOrdinaryReadPlan(@TempDir Path directory) throws Exception {
        verifyOutput(MigratedPostgres.create(), directory);
    }

    @Test
    void materializedDestinationOwnsItsExactScopeIndependentlyOfRetainedSourceCatalog() throws Exception {
        verifyDestination(MigratedPostgres.create());
    }

    @Test
    void exactDeclaredProfileIsCheckedForNewExportAndOriginalBindingStillReopens() throws Exception {
        verifyDeclaredProfileDestination(MigratedPostgres.create());
    }

    @Test
    void distinctRetainedSourcesShareOrdinaryPhysicalObjectAcrossPersistedExport() throws Exception {
        verifySharedObject(MigratedPostgres.create());
    }

    @Test
    void retainedInputAllocationReopensWithoutCreatingGenerationOrReadLease() throws Exception {
        verifyRetainedInputPlan(MigratedPostgres.create());
    }

    @Test
    void publicQualifiedMaterializedDatasetUsesTheOrdinaryOwnerAndExactS3SourceReceipts() throws Exception {
        verifyPublicMaterialized(MigratedPostgres.create());
    }

    static void verifyPublicMaterialized(DataSource db) throws Exception {
        String root = "s3://warehouse/training";
        var selections = List.of(selection("a", 42, root), selection("b", 17, root));
        var pins = new HashSet<SnapshotPinOwner>();
        var observed = new ArrayList<String>();
        var repository = new PostgresCatalogDeploymentRepository(db);
        repository.saveCatalogDescriptor(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg",
                CatalogState.ACTIVE, Map.of("warehouse", root,
                        "native.storage.s3.region", "us-east-1",
                        "native.storage.s3.endpoint", "https://localhost:9000",
                        "native.storage.s3.path-style-access", "true",
                        "native.storage.s3.tls-enabled", "true"), "", Set.of(TENANT)));
        var metadata = metadata(selections, pins, observed);
        var catalogs = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(db)), repository,
                descriptor -> new LocalCatalog(descriptor, metadata, false), null, null);
        catalogs.initialize();
        try {
            verifyPublication(db, catalogs, selections, pins, observed, QUERY, "lake", root, false, false, true);
        } finally {
            catalogs.shutdown();
        }
    }

    static void verifyRetainedInputPlan(DataSource db) throws Exception {
        var selections = List.of(selection("a", 42, ROOT), selection("b", 17, ROOT));
        var pins = new HashSet<SnapshotPinOwner>();
        var metadata = metadata(selections, pins, new ArrayList<>());
        var repository = new PostgresCatalogDeploymentRepository(db);
        repository.saveCatalogDescriptor(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg",
                CatalogState.ACTIVE, Map.of("warehouse", ROOT), "", Set.of(TENANT)));
        var catalogs = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(db)), repository,
                descriptor -> new LocalCatalog(descriptor, metadata, true), null, null);
        catalogs.initialize();
        try {
            qualifyRetainedInputPlan(db, catalogs, selections, pins);
        } finally {
            catalogs.shutdown();
        }
    }

    private static void qualifyRetainedInputPlan(DataSource db, CatalogRegistry catalogs,
            List<ConnectorReadSelection> selections, Set<SnapshotPinOwner> pins) throws Exception {
        var graph = relation(selections, UNION);
        var key = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key(
                new org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId(
                        TENANT, "lake", "ml", "retained_allocation"), 1);
        var deployment = org.pangrova.coordinator.metadata.RetainedCatalogDeployment.open(catalogs, "lake", TENANT);
        var versionOwner = SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("retained_allocation")).id();
        var holds = new ArrayList<org.pangrova.ai.control.feature.DatasetSourceHold>();
        for (var selected : selections) {
            var handle = (Handle) selected.handle();
            var identity = handle.identity();
            String source = "lake.raw." + handle.table();
            var owner = holds.isEmpty() ? versionOwner : SnapshotPinOwner.forTrainingDataset(
                    org.pangrova.ai.control.feature.DatasetSourceHold.ownerDigest(versionOwner, source)).id();
            holds.add(new org.pangrova.ai.control.feature.DatasetSourceHold(
                    new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(source,
                            Long.toString(handle.snapshot()), identity.format(), identity.formatTableUuid(),
                            identity.location(), identity.schemaFingerprint()),
                    deployment.fingerprint(), selected.sourceIdentity(), owner));
        }
        var now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        var snapshots = Map.of("lake.raw.a", "42", "lake.raw.b", "17");
        var schema = DurableTabularExportPlanner.trainingOutputSchema(graph).toByteArray();
        var definition = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition(key,
                holds.get(0).source(), graph.outputNames(), java.util.Base64.getEncoder().encodeToString(schema),
                Sha256Digests.sha256Hex(schema), now.plusSeconds(120), versionOwner,
                org.pangrova.ai.control.enums.TrainingDatasetReadStrategy.SNAPSHOT, deployment.fingerprint());
        var raw = CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of(
                "source_snapshots", snapshots, "source_query", UNION, "schema", Map.of("id", "BIGINT"),
                "lineage", List.of("lake.raw.a", "lake.raw.b"), "read_strategy", "SNAPSHOT",
                "retention_until_epoch_ms", definition.retentionUntil().toEpochMilli()));
        var logical = new org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion(
                key.id(), key.version(), PRINCIPAL, snapshots, Map.of(), null, graph.planBytes(),
                Sha256Digests.sha256Hex(graph.planBytes()), org.pangrova.ai.control.enums.FeatureSplitKind.ALL, 0,
                "{\"kind\":\"ALL\"}", "{\"id\":\"BIGINT\"}", "[\"lake.raw.a\",\"lake.raw.b\"]",
                raw, Sha256Digests.sha256Hex(raw), now);
        var scope = DurableTabularExportPlanner.authorizationScope(
                new DurableTabularExportPlanner.ExportDefinition(TENANT, CatalogExportKind.TRAINING_DATASET,
                        "lake", "ml", key.id().datasetName(), 1, "lake.raw.a", Sha256Digests.sha256Hex(raw),
                        "fixture"), graph);
        GenerationAuthorityFixtures.provision(db, TENANT, PRINCIPAL, scope);
        var intent = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent(PRINCIPAL, scope);
        var artifacts = ModelAuthorityFixtures.artifacts();
        var jobs = artifacts.builds(db);
        var store = new JdbcTrainingDatasetLifecycleStore(db, jobs, artifacts.authority(),
                new JdbcExecutionTransactionFence());
        store.createWithSources(logical, definition, holds, false, now);
        store.reservePublication(key, intent, now);
        var tracker = new CoordinatorTaskTracker();
        var state = new QueryStateMachine();
        String queryId = "retained-input-plan-owner";
        var owner = state.bindConnectorAuthority(tracker.openQueryIssuance(queryId));
        var actor = new QuerySession(queryId, Map.of("catalog", "lake", "schema", "raw"),
                new UserIdentity(PRINCIPAL, Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(owner);
        try {
            var session = org.pangrova.coordinator.query.session.SessionContextConverter.toConnectorSession(
                    actor, "lake", "raw");
            var retention = new TrainingDatasetSourceRetention(catalogs, Optional.empty());
            owner.beginMetadata("lake", () -> catalogs.getCatalog("lake").getMetadata(session));
            for (var hold : holds) {
                store.confirmSourceHold(key, intent, hold, member -> retention.pin(member.source(), member.owner(),
                        session, member.catalogSha256()), now);
            }
            var planner = DatasetRetainedSourceAuthority.qualificationPlanner(catalogs);
            var plan = planner.qualifyMaterializationInputs(store, key, intent, now, actor, graph);
            assertThat(plan.sourceSplitCounts()).containsExactlyInAnyOrderEntriesOf(
                    Map.of("lake.raw.a", 1, "lake.raw.b", 1));
            assertThat(plan.stageGraphSha256()).isEqualTo(graph.stageGraph().sha256());
            assertThat(plan.partitionCount()).isPositive();
            assertThat(pins).hasSize(2);
            assertThat(planner.qualifyCandidate(store, key, intent, now, actor, graph))
                    .isEqualTo(plan.sourceQualification());
            var reopened = new JdbcTrainingDatasetLifecycleStore(db, jobs, artifacts.authority(),
                    new JdbcExecutionTransactionFence());
            assertThat(DatasetRetainedSourceAuthority.qualificationPlanner(catalogs)
                    .qualifyMaterializationInputs(reopened, key, intent, now.plusMillis(1), actor, graph)).isEqualTo(plan);
            var current = reopened.find(key).orElseThrow();
            assertThat(current.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
            assertThat(current.export()).isEmpty();
            assertThat(current.readManifestSha256()).isEmpty();
            assertThat(reopened.snapshotQualifications().findQualification(TENANT, queryId)).isEmpty();
            try (var connection = db.getConnection(); var query = connection.createStatement()) {
                try (var rows = query.executeQuery("SELECT count(*) FROM dataset_snapshot_qualifications")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isOne();
                }
                try (var rows = query.executeQuery("SELECT count(*) FROM artifact_build_jobs")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isZero();
                }
            }
        } finally {
            state.tryTransition(QueryState.CANCELLED);
            tracker.sealQueryIssuance(queryId);
            owner.cleanupMetadata().requireSuccess();
            tracker.retireQueryIssuance(queryId);
        }
    }

    static void verifySharedObject(DataSource db) throws Exception {
        verify(db, UNION, ROOT, false, "lake", ROOT, true);
    }

    static void verifyDestination(DataSource db) throws Exception {
        verify(db, UNION, ROOT, false, "training", "oss://warehouse/training");
    }

    static void verifyDeclaredProfileDestination(DataSource db) throws Exception {
        verify(db, UNION, ROOT, false, "training", "oss://warehouse/training", false, true);
    }

    static void verify(DataSource db) throws Exception {
        verify(db, QUERY, ROOT, false);
    }

    static void verifyOutput(DataSource db, Path directory) throws Exception {
        verify(db, UNION, directory.toUri().toString().replaceAll("/+$", ""), true);
    }

    private static void verify(DataSource db, String query, String root, boolean publish) throws Exception {
        verify(db, query, root, publish, "lake", root);
    }

    private static void verify(DataSource db, String query, String root, boolean publish,
            String destination, String destinationRoot) throws Exception {
        verify(db, query, root, publish, destination, destinationRoot, false);
    }

    private static void verify(DataSource db, String query, String root, boolean publish,
            String destination, String destinationRoot, boolean sharedObject) throws Exception {
        verify(db, query, root, publish, destination, destinationRoot, sharedObject, false);
    }

    private static void verify(DataSource db, String query, String root, boolean publish,
            String destination, String destinationRoot, boolean sharedObject, boolean declaredProfile) throws Exception {
        var first = selection("a", 42, root);
        var second = selection("b", 17, root);
        var selections = List.of(first, second);
        var pins = new HashSet<SnapshotPinOwner>();
        var observed = new ArrayList<String>();
        var metadata = metadata(selections, pins, observed);
        var repository = new PostgresCatalogDeploymentRepository(db);
        repository.saveCatalogDescriptor(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg",
                CatalogState.ACTIVE, Map.of("warehouse", root), "", Set.of(TENANT)));
        if (!destination.equals("lake")) {
            var properties = new HashMap<>(Map.of("warehouse", destinationRoot,
                    "native.storage.oss.endpoint", "https://localhost:9000",
                    "native.storage.oss.region", "cn-hangzhou",
                    "native.storage.oss.path-style-access", "true",
                    "native.storage.oss.tls-enabled", "true",
                    "native.storage.oss.access-key", "fixture", "native.storage.oss.secret-key", "fixture"));
            if (declaredProfile) declareArtifactProfile(db, properties);
            repository.saveCatalogDescriptor(new CatalogDescriptor(destination, CatalogType.CONNECTOR, "lance",
                    CatalogState.ACTIVE, properties, "", Set.of(TENANT)));
        }
        var catalogs = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(db)), repository,
                descriptor -> new LocalCatalog(descriptor, metadata, sharedObject), null, null);
        catalogs.initialize();
        try {
            verifyPublication(db, catalogs, selections, pins, observed, query, destination, destinationRoot, publish,
                    sharedObject, false);
        } finally {
            catalogs.shutdown();
        }
    }

    private static final String DECLARED_PROFILE = "materialized-export-oss";

    private static void declareArtifactProfile(DataSource db, Map<String, String> properties) {
        var registry = new JdbcStorageProfileRegistry(db);
        var profile = new StorageProfile(DECLARED_PROFILE,
                StorageType.OSS, "warehouse", "training/exports/",
                "https://localhost:9000", "cn-hangzhou", Map.of(), Map.of("path-style-access", "true",
                        StorageProfile.ARTIFACT_WRITE_MODE, StorageProfile.VERIFIED_MULTIPART,
                        StorageProfile.SSE_TYPE, "AES256"));
        assertThat(registry.createIfAbsent(profile)).isTrue();
        var revision = registry.getCurrentRevision(profile.name()).orElseThrow();
        properties.put(CatalogArtifactProfileReference.NAME, profile.name());
        properties.put(CatalogArtifactProfileReference.INCARNATION,
                revision.incarnationId());
        properties.put(CatalogArtifactProfileReference.REVISION,
                Long.toString(revision.revision()));
    }

    private static void verifyPublication(DataSource db, CatalogRegistry catalogs,
            List<ConnectorReadSelection> selections, Set<SnapshotPinOwner> pins, List<String> observed,
            String query, String destination, String destinationRoot, boolean publish, boolean sharedObject,
            boolean publicMode) throws Exception {
        var profileReads = new AtomicInteger();
        var ownerOperations = new AtomicInteger();
        var relation = relation(selections, query);
        var name = Identifier.of(destination, "ml", "materialized_qualification");
        var snapshots = Map.of("lake.raw.a", "42", "lake.raw.b", "17");
        var statement = new CreateTrainingDatasetStatement(name, 1, false,
                CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of(
                        "source_snapshots", snapshots, "source_query", query, "schema", Map.of("id", "BIGINT"),
                        "source_consistency", org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence.reference(
                                org.pangrova.common.json.JsonMapperFactory.shared().valueToTree(snapshots), "8".repeat(64)),
                        "lineage", List.of("lake.raw.a", "lake.raw.b"), "read_strategy", "MATERIALIZED",
                        "retention_until_epoch_ms", Instant.now().plusSeconds(300).toEpochMilli())));
        var exportDefinition = new DurableTabularExportPlanner.ExportDefinition(TENANT,
                CatalogExportKind.TRAINING_DATASET, destination, "ml", "materialized_qualification", 1,
                "lake.raw.a", "a".repeat(64), "fixture");
        GenerationAuthorityFixtures.provision(db, TENANT, PRINCIPAL,
                DurableTabularExportPlanner.authorizationScope(exportDefinition, relation));

        var artifacts = ModelAuthorityFixtures.artifacts();
        var jobs = artifacts.builds(db);
        var serving = DatasetPhysicalServingPolicy.unavailable();
        if (publicMode) {
            var cohort = Set.of(org.pangrova.connector.api.enums.ConnectorFormat.ICEBERG);
            var proof = new DatasetPhysicalServingPolicy.Qualification("a".repeat(64), "b".repeat(64),
                    "c".repeat(64), Set.of(cohort));
            serving = serving.withQualifiedComputeExport("a".repeat(64), proof)
                    .withQualifiedTerminalExport("a".repeat(64), proof)
                    .withQualifiedPublicMaterialized("a".repeat(64), proof);
        }
        var releasePolicy = serving;
        Function<JdbcTrainingDatasetLifecycleStore, TrainingDatasetStatementService> services =
                lifecycle -> new TrainingDatasetStatementService(new JdbcFeatureCatalogStore(db), lifecycle, jobs,
                        access(destination), (sql, session, selected, metadataOnly) -> {
                            if (publicMode) assertThat(ownerOperations.get()).isPositive();
                            assertThat(sql).isEqualTo(query);
                            assertThat(selected).isEmpty();
                            assertThat(metadataOnly).isEmpty();
                            assertThat(session.sourceSnapshots()).containsExactlyInAnyOrderEntriesOf(Map.of(
                                    PlanningSnapshotSelectors.tableKey("lake", "raw", "a"), 42L,
                                    PlanningSnapshotSelectors.tableKey("lake", "raw", "b"), 17L));
                            return relation;
                        }, new SnapshotGenerationSplitPlanner(catalogs),
                        new TrainingDatasetStatementService.ExportStorage(destinationRoot + "/exports",
                                countedProfiles(db, profileReads), releasePolicy, publicMode ? 8L * 1024 * 1024 : 0), catalogs,
                        reference -> { throw new AssertionError("Local fixture requires no credentials"); },
                        Optional.empty());
        var store = new JdbcTrainingDatasetLifecycleStore(db, jobs, artifacts.authority(),
                new JdbcExecutionTransactionFence());
        var service = services.apply(store);
        // Both the ordinary public materialization and its read dispatcher
        // consume this exact installed original release policy.
        assertThat(service.servingPolicy()).isSameAs(releasePolicy);
        var tracker = new CoordinatorTaskTracker();
        var state = new QueryStateMachine();
        String queryId = "materialized-qualification-owner";
        var authority = state.bindConnectorAuthority(observeOperations(
                tracker.openQueryIssuance(queryId), ownerOperations));
        var session = new QuerySession(queryId, Map.of("catalog", destination, "schema", "ml"),
                new UserIdentity(PRINCIPAL, Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(authority);
        try {
            var key = TrainingDatasetStatementService.key(name, 1, session);
            var created = publicMode ? service.create(statement, session)
                    : service.createMaterializedQualificationCandidate(statement, session);
            assertThat(created.state()).isEqualTo(TrainingDatasetState.DEFINED);
            assertThat(created.definition().publicMaterializedVector(2)).isEqualTo(publicMode);
            assertThat(created.definition().privateMaterializedVector(2)).isEqualTo(!publicMode);
            assertThat(store.sourceHolds(key)).hasSize(2);
            var pending = publicMode ? service.publish(new PublishTrainingDatasetStatement(name, 1), session)
                    : service.publishMaterializedQualificationCandidate(key, session);
            assertThat(pending.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
            assertThat(pending.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
            assertThat(pins).hasSize(2);
            assertThat(store.sourceHolds(key)).allSatisfy(member ->
                    assertThat(member.state()).isEqualTo(TrainingDatasetPinState.PINNED));
            var export = pending.export().orElseThrow();
            var job = jobs.findJob(TENANT, export.jobId()).orElseThrow();
            var output = TrainingDatasetStorageAuthority.requireCurrent(catalogs, pending, 2);
            assertThat(output.getCatalog().getCatalogName()).isEqualTo(destination);
            assertThat(output.getRootUri()).startsWith(destinationRoot + "/exports/v2/");
            if (!destination.equals("lake")) {
                assertThat(output.getExactRevisionProvider()).isEqualTo(
                        org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS);
                assertThat(output.getExactRevisionScopeSha256()).isNotEmpty();
                assertThat(output.getRequireS3Version()).isFalse();
                assertThat(store.sourceHolds(key)).allSatisfy(member ->
                        assertThat(member.hold().source().id()).startsWith("lake.raw."));
                var dispatch = jobs.loadAuthorizedDispatchSpec(TENANT, job.jobId());
                assertThat(dispatch.authorizationScope().permissions()).anySatisfy(permission ->
                        assertThat(permission.table().catalog()).isEqualTo(destination));
            }
            assertThat(job.dependencySet().tabularInputs().orElseThrow().snapshots()).isEqualTo(snapshots);
            assertThat(jobs.loadAuthorizedDispatchSpec(TENANT, job.jobId()).stageGraph().stages().stream()
                    .flatMap(stage -> stage.sourceKeys().stream()).distinct())
                    .containsExactlyInAnyOrderElementsOf(snapshots.keySet());
            if (sharedObject) {
                verifySharedInputs(db, job, snapshots);
            }
            if (catalogs.requireVisibleDescriptor(destination, TENANT).artifactProfileReference().isPresent()) {
                var terminal = jobs.loadAuthorizedDispatchSpec(TENANT, job.jobId()).stageGraph().stages().stream()
                        .filter(stage -> stage.publicationOutput()).findFirst().orElseThrow();
                var binding = org.pangrova.protocol.v2.OperatorBindingSet.parseFrom(terminal.bindingSetBytes())
                        .getBindingsList().stream().filter(operator -> operator.hasOutputArtifact())
                        .findFirst().orElseThrow();
                assertThat(binding.getOutputArtifact().getVerifiedMultipart().getEncryption()).isEqualTo("AES256");
                assertThat(binding.getOutputArtifact().getVerifiedMultipart().getExpectedBucketOwner()).isEmpty();
            }
            verifyProfileRetirement(db, catalogs, pending, destination, output, profileReads);
            var reopened = new JdbcTrainingDatasetLifecycleStore(db, jobs, artifacts.authority(),
                    new JdbcExecutionTransactionFence());
            var restarted = services.apply(reopened);
            observed.clear();
            restarted.validateExportSnapshot(job);
            if (publicMode) {
                assertThat(output.getRequireS3Version()).isTrue();
                assertThat(output.getExactRevisionScopeSha256()).isNotEmpty();
                assertThat(restarted.publish(new PublishTrainingDatasetStatement(name, 1), session)).isEqualTo(pending);
                var description = restarted.describeVersion(key, session);
                assertThat(description.version()).isEqualTo(pending);
                assertThat(description.sourceVersions()).hasSize(2);
                var graph = jobs.loadAuthorizedDispatchSpec(TENANT, job.jobId()).stageGraph();
                assertThat(graph.stages()).isNotEmpty().allSatisfy(stage -> {
                    long expected = !stage.publicationOutput() && !stage.sourceKeys().isEmpty()
                            ? 8L * 1024 * 1024 : 0;
                    assertThat(stage.exactSourceReadBytesPerTask()).isEqualTo(expected);
                });
            } else {
                verifyReopenedBinding(restarted, reopened, key, session, pending, observed, profileReads,
                        expectedProfileReads(catalogs, destination));
                assertThatThrownBy(() -> restarted.publish(new PublishTrainingDatasetStatement(name, 1), session))
                        .hasMessageContaining("not yet qualified");
                assertThatThrownBy(() -> restarted.describeVersion(key, session))
                        .hasMessageContaining("no public description");
            }
            assertThat(reopened.sourceHolds(key)).isEqualTo(store.sourceHolds(key));
            assertThat(ownerOperations.get()).isZero();
            if (publish) {
                DatasetMaterializedOutputFixture.verify(db, jobs, reopened, restarted, key, session, job);
            }
        } finally {
            state.tryTransition(QueryState.CANCELLED);
            tracker.sealQueryIssuance(queryId);
            authority.cleanupMetadata().requireSuccess();
            tracker.retireQueryIssuance(queryId);
        }
    }

    private static org.pangrova.connector.api.query.ConnectorQueryAuthority observeOperations(
            org.pangrova.connector.api.query.ConnectorQueryAuthority issued, AtomicInteger active) {
        return new org.pangrova.connector.api.query.ConnectorQueryAuthority() {
            @Override public String queryId() { return issued.queryId(); }
            @Override public boolean isClosed() { return issued.isClosed(); }
            @Override public void requireDrained() { issued.requireDrained(); }
            @Override public org.pangrova.connector.api.query.ConnectorQueryOperation enterOperation() {
                var operation = issued.enterOperation();
                active.incrementAndGet();
                return () -> {
                    try {
                        operation.close();
                    } finally {
                        active.decrementAndGet();
                    }
                };
            }
        };
    }

    private static void verifyReopenedBinding(TrainingDatasetStatementService restarted,
            JdbcTrainingDatasetLifecycleStore reopened, Key key,
            QuerySession session, Version pending,
            List<String> observed, AtomicInteger profileReads, int expectedProfileReads) {
        assertThat(observed).containsExactly("a", "b");
        assertThat(restarted.publishMaterializedQualificationCandidate(key, session)).isEqualTo(pending);
        assertThat(reopened.find(key)).contains(pending);
        assertThat(profileReads).hasValue(expectedProfileReads);
    }

    private static CurrentStorageProfile countedProfiles(DataSource db, AtomicInteger reads) {
        var registry = new JdbcStorageProfileRegistry(db);
        return name -> {
            reads.incrementAndGet();
            return registry.getCurrentRevision(name);
        };
    }

    private static int expectedProfileReads(CatalogRegistry catalogs, String destination) {
        return catalogs.requireVisibleDescriptor(destination, TENANT).artifactProfileReference().isPresent() ? 2 : 0;
    }

    private static void verifyProfileRetirement(DataSource db, CatalogRegistry catalogs,
            Version pending, String destination,
            org.pangrova.protocol.v2.ArtifactStorageAuthority original, AtomicInteger profileReads) {
        int expected = expectedProfileReads(catalogs, destination);
        assertThat(profileReads).hasValue(expected);
        if (expected > 0) {
            var registry = new JdbcStorageProfileRegistry(db);
            assertThat(registry.unregister(DECLARED_PROFILE)).isTrue();
            assertThat(TrainingDatasetStorageAuthority.requireCurrent(catalogs, pending, 2)).isEqualTo(original);
        }
    }

    private static void verifySharedInputs(DataSource db,
            org.pangrova.generation.api.job.GenerationJob job, Map<String, String> snapshots)
            throws Exception {
        var sources = new HashMap<String, String>();
        var pages = new HashSet<String>();
        var ids = new HashSet<String>();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT page_id,source_object_id,split_bytes,split_sha256 FROM artifact_build_page_sources
                WHERE tenant_id=? AND job_id=? ORDER BY page_id,source_ordinal
                """)) {
            query.setString(1, TENANT);
            query.setString(2, job.jobId());
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    byte[] bytes = rows.getBytes("split_bytes");
                    var data = DataSplit.parseFrom(bytes);
                    assertThat(rows.getString("source_object_id")).isEqualTo("shared-object");
                    assertThat(data.getDataObjectId()).isEqualTo("shared-object");
                    assertThat(data.getOpaqueLocation()).isEqualTo(ROOT + "/shared.parquet");
                    assertThat(rows.getString("split_sha256")).isEqualTo(Sha256Digests.sha256Hex(bytes));
                    pages.add(rows.getString("page_id"));
                    ids.add(data.getSplitId());
                    sources.put(data.getSourceId(), data.getSourceSnapshot());
                }
            }
        }
        assertThat(sources).isEqualTo(snapshots);
        assertThat(ids).hasSize(2);
        assertThat(pages).hasSize(1);
        // Reopen the actual persisted page through the same input reader and allocation codec
        // used at durable Worker dispatch, rather than re-enumerating the source.
        try (var connection = db.getConnection()) {
            var persisted = new org.pangrova.persistence.generation.postgresql.query.PostgresGenerationQueries()
                    .loadPages(connection, TENANT, job.jobId());
            var page = persisted.stream().filter(input -> input.pageId().equals(pages.iterator().next()))
                    .findFirst().orElseThrow();
            var decoded = org.pangrova.generation.codec.execution.GenerationSourceAllocation.of(job)
                    .decode(page.splits(), List.copyOf(snapshots.keySet()), true);
            assertThat(decoded).hasSize(2);
            assertThat(decoded).extracting(DataSplit::getSplitId).containsExactlyInAnyOrderElementsOf(ids);
            assertThat(page.sourceObjectIds()).containsExactly("shared-object", "shared-object");
        }
    }

    private static AccessControl access(String destination) {
        return AccessControl.class.cast(Proxy.newProxyInstance(AccessControl.class.getClassLoader(),
                new Class<?>[]{AccessControl.class}, (proxy, method, args) -> {
                    assertThat(method.getName()).isIn("checkCanCreateTable", "checkCanAlterTable",
                            "checkCanSelectFromTable");
                    assertThat(args[1]).isEqualTo("checkCanSelectFromTable".equals(method.getName())
                            ? "lake" : destination);
                    return null;
                }));
    }

    private record Handle(String table, long snapshot, TableIdentity identity) implements ConnectorTableHandle {
        @Override public Optional<TableIdentity> tableIdentity() { return Optional.of(identity); }
    }

    private static ConnectorReadSelection selection(String table, long snapshot, String root) {
        var identity = new TableIdentity("ICEBERG", "physical-" + table, root + "/" + table,
                Sha256Digests.sha256Hex("schema-" + table));
        var declaration = new ConnectorTableMetadata(new SchemaTableName("raw", table), List.of("id"),
                List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)), Map.of(), Optional.of(identity));
        return new ConnectorReadSelection(new Handle(table, snapshot, identity),
                new ConnectorTableReadMetadata(declaration, TableDeclarationEvidence.EXACT), TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(snapshot), "retained-" + table + "-" + snapshot,
                Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static ConnectorMetadata metadata(List<ConnectorReadSelection> selections, Set<SnapshotPinOwner> pins,
            List<String> observed) {
        var handles = new HashMap<String, Handle>();
        for (var selected : selections) {
            var handle = (Handle) selected.handle();
            handles.put(handle.table(), handle);
        }
        var provider = SnapshotPinProvider.class.cast(Proxy.newProxyInstance(SnapshotPinProvider.class.getClassLoader(),
                new Class<?>[]{SnapshotPinProvider.class}, (proxy, method, args) -> {
                    var handle = handles.get((String) args[2]);
                    assertThat(args[3]).isEqualTo(Long.toString(handle.snapshot()));
                    assertThat(args[5]).isEqualTo(handle.identity());
                    var owner = (SnapshotPinOwner) args[4];
                    switch (method.getName()) {
                        case "pinRetainedSnapshot" -> pins.add(owner);
                        case "validateRetainedSnapshot" -> {
                            assertThat(pins).contains(owner);
                            observed.add(handle.table());
                        }
                        case "unpinRetainedSnapshot" -> pins.remove(owner);
                        default -> throw new AssertionError(method);
                    }
                    return null;
                }));
        return ConnectorMetadata.class.cast(Proxy.newProxyInstance(ConnectorMetadata.class.getClassLoader(),
                new Class<?>[]{ConnectorMetadata.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "getTableHandle" -> handles.get(((SchemaTableName) args[1]).table());
                    case "getTableIdentity" -> ((Handle) args[1]).tableIdentity();
                    case "validateReadBinding" -> {
                        assertThat(selections).contains((ConnectorReadSelection) args[1]);
                        yield null;
                    }
                    case "getTableCapabilities" -> new TableCapabilities(false, false, false, true, false, false,
                            Set.of(), Set.of(), WriterFenceKind.NONE);
                    case "retainedSnapshotUses" -> Set.of(
                            RetainedSnapshotUse.MATERIALIZATION_INPUT, RetainedSnapshotUse.DIRECT_READ);
                    case "getDatasetSourceHoldPinProvider", "getRetainedSnapshotPinProvider" -> Optional.of(provider);
                    case "validateColumnAccess" -> {
                        assertThat(handles).containsValue((Handle) args[1]);
                        assertThat(args[2]).isEqualTo(List.of("id"));
                        yield null;
                    }
                    case "beginQuery", "cleanupQuery" -> null;
                    default -> throw new AssertionError(method);
                }));
    }

    private record Split(DataSplit data) implements CanonicalConnectorSplit {
        @Override public DataSplit toDataSplit() { return data; }
    }

    private static final class LocalCatalog implements CatalogHandle {
        private final CatalogDescriptor descriptor;
        private final ConnectorMetadata metadata;
        private final boolean sharedObject;
        private CatalogState state = CatalogState.ACTIVE;

        LocalCatalog(CatalogDescriptor descriptor, ConnectorMetadata metadata, boolean sharedObject) {
            this.descriptor = descriptor;
            this.metadata = metadata;
            this.sharedObject = sharedObject;
        }
        @Override public CatalogDescriptor getDescriptor() { return descriptor; }
        @Override public CatalogState getState() { return state; }
        @Override public void setState(CatalogState value) { state = value; }
        @Override public ConnectorMetadata getMetadata(ConnectorSession session) { return metadata; }
        @Override public ConnectorSplitManager getSplitManager() {
            return (transaction, session, table, dynamicFilter, constraint) -> {
                var handle = (Handle) table;
                var split = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                        "iceberg", "lake.raw." + handle.table(), Long.toString(handle.snapshot()),
                        sharedObject ? "shared-object" : "object-" + handle.table(),
                        descriptor.properties().get("warehouse") + "/"
                                + (sharedObject ? "shared" : handle.table()) + ".parquet",
                        0, 1024, Map.of(), FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                .build()));
                if (handle.identity().location().startsWith("s3://")) {
                    var root = handle.identity().location();
                    var path = root + "/data.parquet";
                    var receipt = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                            org.pangrova.protocol.source.ExactSourceReadContract.ICEBERG_REVISION_PROFILE,
                            StorageType.S3, root, "https://localhost:9000", "us-east-1",
                            Map.of(), Map.of("path-style-access", "true")).exactRevision(
                                    "data.parquet", "fixture-" + handle.snapshot(), 1024);
                    var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                            .setIceberg(org.pangrova.protocol.v2.IcebergSplitDetail.newBuilder()
                                    .setReadMode(org.pangrova.protocol.v2.IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                                    .setSnapshotId(handle.snapshot()).setDataFileSizeBytes(1024)).build();
                    var exact = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                            "iceberg", "lake.raw." + handle.table(), Long.toString(handle.snapshot()), path, path,
                            0, 1024, Map.of(), detail)).toBuilder().setCatalog(
                                    org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor))
                            .build();
                    split = org.pangrova.protocol.source.ExactSourceReadContract.attachIceberg(exact, receipt, root);
                }
                return ConnectorSplitSource.fixed(List.of(new Split(split)));
            };
        }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() { throw new UnsupportedOperationException(); }
        @Override public CatalogHealthStatus checkHealth() { return CatalogHealthStatus.healthy(); }
        @Override public void shutdown() {}
    }

    private static AuthorizedRelation relation(List<ConnectorReadSelection> selected, String query) {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.plus().add("lake", new AbstractSchema()).add("raw", new AbstractSchema());
        var policy = new PolicySnapshot(Optional.empty(), Map.of("id", Optional.empty()));
        var sources = new ArrayList<SplitSourceDescriptor>();
        var schemas = new HashMap<String, byte[]>();
        var policies = new HashMap<String, PolicySnapshot>();
        for (var member : selected) {
            var metadata = member.declaration().metadata();
            String name = metadata.table().table();
            schema.add(name, new AbstractTable() {
                @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                    // Mirror the selected declaration: a column without a non-null write default is nullable.
                    return factory.builder().add("id", factory.createTypeWithNullability(
                            factory.createSqlType(SqlTypeName.BIGINT), true)).build();
                }
            });
            String source = "lake.raw." + name;
            sources.add(new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "raw", name)), Constraint.EMPTY, List.of("id"), Optional.of(member)));
            schemas.put(source, NativeDatasetSchemaCompiler.compile(metadata.typedColumns()).schema().toByteArray());
            policies.put(source, policy);
        }
        var planner = new PangrovaPlanner(root, List.of("lake", "raw"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var plan = planner.plan(query).toPlannedQuery();
        return new AuthorizedRelation(plan.serializeValidated(compiler), sources, plan.columnNames(),
                plan.queryOutputColumnTypeNames(), plan.effectivePlanDigest(), plan.isSplitIndependent(), schemas,
                policies, plan.serializeAuthorizedStageGraph(compiler, 1));
    }
}
