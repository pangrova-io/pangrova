package org.pangrova.testing.integration.catalog;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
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
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.PublishTrainingDatasetStatement;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.persistence.workflow.postgresql.generation.PostgresGenerationStores;
import org.pangrova.persistence.jdbc.api.generation.GenerationJobSubmissionTransactions;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableReadPolicyAuthority;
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
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.server.coordinator.bootstrap.PaimonAuthoritativeCatalogFactory;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Real SQL Dataset metadata service and durable ordinary read preparation, with no simulated data endpoint. */
@Isolated
class PaimonMixedDatasetServiceIntegrationTest {
    @TempDir Path directory;

    @Test
    @Timeout(180)
    void ordinaryMixedDatasetServiceReopensHistoricalSourcesAndRetiresBothOwners() throws Exception {
        var db = MigratedPostgres.create();
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture -> verify(db, directory, fixture.wire().endpoint()));
    }

    static void verify(DataSource db, Path directory, String endpoint) throws Exception {
        var repository = new PostgresCatalogDeploymentRepository(db);
        var paimon = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://fixture-bucket/warehouse", "metastore", "pangrova",
                        "native.storage.s3.endpoint", endpoint, "native.storage.s3.region", "us-west-1",
                        "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
                        "native.storage.s3.access-key", "fixture", "native.storage.s3.secret-key", "fixture"),
                "", Set.of("tenant"));
        repository.saveCatalogDescriptor(paimon);
        var deployment = new SourceCatalogDeployment("lake", paimon.incarnationId(), paimon.revision());
        var accepted = PaimonIssuedWorkerIntegrationTest.publishForSql(db,
                new SourceCatalogDeclaration(deployment, paimon.provider(), paimon.properties(), paimon.allowedTenants()),
                "tenant", Files.createDirectory(directory.resolve("drafts")));
        assertThat(accepted.get(0).sdkRows(db)).containsExactly(7L);
        assertThat(accepted.get(1).sdkRows(db)).containsExactly(7L, 9L);
        String paimonSnapshot = Long.toString(accepted.get(0).publication().snapshot());
        var warehouse = Files.createDirectory(directory.resolve("iceberg"));
        var ice = new CatalogDescriptor("ice", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", warehouse.toString()), "", Set.of("tenant"));
        repository.saveCatalogDescriptor(ice);
        var iceberg = new HadoopCatalog(new Configuration(), warehouse.toString());
        iceberg.createNamespace(Namespace.of("db"));
        iceberg.createNamespace(Namespace.of("ml"));
        var table = iceberg.createTable(TableIdentifier.of("db", "labels"),
                new Schema(Types.NestedField.optional(1, "id", Types.LongType.get())));
        append(table, "first", 7L);
        String icebergSnapshot = Long.toString(table.currentSnapshot().snapshotId());
        var stores = new PostgresTableStoreFactory().create(Optional.of(db));
        var models = new JdbcCurrentModelAuthority();
        var tableAuthority = new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections());
        var factory = PaimonAuthoritativeCatalogFactory.create(db, ignored -> {
            throw new AssertionError("Fixture credentials are literal");
        }, models, BundledPaimonTestFormat.load(PaimonMixedDatasetServiceIntegrationTest.class.getClassLoader()),
                stores.control()).orElseThrow();
        var host = new JdbcManagedSourceCatalog(db, deployment, ignored -> {
            throw new AssertionError("Dataset metadata preparation cannot dispatch a write");
        }, new JdbcExecutionTransactionFence(), models, tableAuthority);
        var registry = new CatalogRegistry(stores, repository, descriptor -> {
            if (descriptor.provider().equals("iceberg")) {
                return new ConnectorCatalogHandle(descriptor, new IcebergConnector(descriptor.name(), iceberg));
            }
            return new ConnectorCatalogHandle(descriptor, new PaimonConnectorFactory().create(descriptor.name(),
                    descriptor.properties(), new ConnectorContext() {
                        @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
                            return Optional.empty();
                        }
                        @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() { return Optional.of(host); }
                    }));
        }, null, null);
        try {
            registry.initialize();
            assertThat(registry.reconcileFromStore().loadFailed()).isEmpty();
            var grant = access(db, registry);
            var generation = new PostgresGenerationStores(models, tableAuthority);
            verifyService(db, registry, grant, generation, factory, table, accepted.get(0).publication(),
                    Map.of("ice.db.labels", icebergSnapshot, "lake.db.docs", paimonSnapshot));
        } finally {
            registry.shutdown();
        }
    }

    private static DynamicRbacAccessControl access(DataSource db, CatalogRegistry registry) {
        var roles = new JdbcRoleStore(db);
        var grants = new JdbcGrantStore(db);
        String role = "mixed-dataset-service";
        roles.createRole(Role.of(role));
        roles.grantRoleToUser(UserRoleAssignment.of("alice", role));
        grants.addGrant(PrivilegeGrant.of(role, Privilege.ALL, "SCHEMA", "ice", "ml", null, null));
        grants.addGrant(PrivilegeGrant.of(role, Privilege.SELECT, "TABLE", "ice", "db", "labels", null));
        grants.addGrant(PrivilegeGrant.of(role, Privilege.SELECT, "TABLE", "lake", "db", "docs", null));
        grants.addGrant(PrivilegeGrant.of(role, Privilege.CREATE_TABLE, "SCHEMA", "lake", "db", null, null));
        grants.addGrant(PrivilegeGrant.of(role, Privilege.ALTER, "TABLE", "lake", "db", "mixed_export", null));
        return new DynamicRbacAccessControl(grants, roles,
                new PostgresTableReadPolicyAuthority(db, registry::requireLocalDeployment,
                        registry::requireRetainedMetadataPolicyTarget, new MetadataTableControlPolicyProjections(),
                        RowLevelSecurityFilter::renderPolicies, ColumnMaskingProcessor::renderMasks), roles);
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

    private static void verifyService(DataSource db, CatalogRegistry registry, DynamicRbacAccessControl access,
            PostgresGenerationStores generation, PaimonAuthoritativeCatalogFactory factory,
            Table iceberg, PaimonRetainedPublication selectedPaimon, Map<String, String> snapshots) throws Exception {
        var paimon = factory.datasetSourceAuthority();
        try (var cache = new TieredMetadataCache(); var events = new MetadataEventDispatcher();
             var transport = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), TestObservability.TRACING)) {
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
            var now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            var retention = now.plusSeconds(120);
            var clock = Clock.fixed(now, ZoneOffset.UTC);
            var store = lifecycle(db, generation);
            var service = service(db, store, generation, registry, access, paimon, dispatch, clock);
            String queryId = "mixed-dataset-service-create";
            var state = new QueryStateMachine();
            var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(queryId));
            var caller = new QuerySession(queryId, Map.of("catalog", "ice", "schema", "ml"),
                    new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH), "tenant", Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(authority);
            try {
                var name = Identifier.of("ice", "ml", "mixed_service");
                var sql = "SELECT a.id FROM ice.db.labels a JOIN lake.db.docs b ON a.id=b.id";
                var json = CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of("source_query", sql,
                        "source_snapshots", snapshots, "schema", Map.of("id", "BIGINT"),
                        "lineage", List.of("ice.db.labels", "lake.db.docs"),
                        "retention_until_epoch_ms", retention.toEpochMilli(), "read_strategy", "SNAPSHOT"));
                var created = service.create(new CreateTrainingDatasetStatement(name, 1, false, json), caller);
                assertThat(created.state()).isEqualTo(TrainingDatasetState.DEFINED);
                assertThat(created.definition().publicSnapshotVector()).isTrue();
                var published = service.publish(new PublishTrainingDatasetStatement(name, 1), caller);
                assertThat(published.state()).isEqualTo(TrainingDatasetState.PUBLISHED);
                assertThat(published.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
                var key = published.definition().key();
                verifyOwners(db, store, key, iceberg, snapshots, true);
                append(iceberg, "later", 9L);
                assertThat(Long.toString(iceberg.currentSnapshot().snapshotId())).isNotEqualTo(snapshots.get("ice.db.labels"));
                var reopenedStore = lifecycle(db, generation);
                var reopened = service(db, reopenedStore, generation, registry, access, paimon, dispatch, clock);
                assertThat(reopened.publish(new PublishTrainingDatasetStatement(name, 1), caller)).isEqualTo(published);
                assertThat(reopened.describeVersion(key, caller).sourceVersions()).hasSize(2);
                var anchorStore = new JdbcExecutionAnchorStore(db);
                String readId = "mixed-dataset-read";
                var anchor = anchorStore.tryAcquireLimitedQuery(readId, "coordinator", "mixed-service",
                        Duration.ofMinutes(2), "tenant", 4).orElseThrow().anchor();
                var readerState = new QueryStateMachine();
                var readerAuthority = readerState.bindConnectorAuthority(tracker.openQueryIssuance(readId));
                var reader = new QuerySession(readId, caller.sessionProperties(), caller.userIdentity(),
                        caller.tenantId(), Optional.empty(), caller.traceContext(),
                        new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                        java.util.Map.of(), false, java.util.OptionalLong.empty(),
                        java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(readerAuthority);
                ReadRequest request;
                try {
                    var manifest = published.readManifestSha256().orElseThrow();
                    request = ReadRequest.snapshot(key, manifest, "alice", readId, published.definition().columns(),
                            anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), now.plusSeconds(60));
                    DatasetSnapshotReadAssertions.requirePreparedRead(reopened, reopenedStore, request, reader, snapshots, now);
                    verifySelectedSourceRows(reopenedStore, key, factory, selectedPaimon, iceberg, snapshots);
                    assertThat(reopenedStore.requestClose("tenant", readId, "alice", now).orElseThrow().state())
                            .isEqualTo(TrainingDatasetReadState.CLOSING);
                } finally {
                    readerState.tryTransition(QueryState.CANCELLED);
                    tracker.sealQueryIssuance(readId);
                    readerAuthority.cleanupMetadata().requireSuccess();
                    tracker.retireQueryIssuance(readId);
                    assertThat(anchorStore.releaseLocallyDrainedQuery(anchor)).isTrue();
                }
                assertThat(reopenedStore.reconcileSnapshotRead(request, now.plusSeconds(1))).isTrue();
                assertThat(reopenedStore.findRead("tenant", readId).orElseThrow().state())
                        .isEqualTo(TrainingDatasetReadState.DRAINED);
                var plannedKey = verifyMaterializedInputs(reopenedStore, reopened, caller, json, snapshots);
                assertThat(reopened.retire(key, caller).state()).isEqualTo(TrainingDatasetState.RETIRING);
                assertThat(reopenedStore.claimSourceReleases(key, now)).isEmpty();
                service(db, reopenedStore, generation, registry, access, paimon, dispatch,
                        Clock.fixed(retention.plusSeconds(1), ZoneOffset.UTC)).reconcileRetention();
                assertThat(reopenedStore.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
                assertThat(reopenedStore.sourceHolds(key)).hasSize(2).allSatisfy(member ->
                        assertThat(member.state()).isEqualTo(TrainingDatasetPinState.RELEASED));
                assertThat(reopenedStore.find(plannedKey).orElseThrow().state())
                        .isEqualTo(TrainingDatasetState.RETIRED);
                assertThat(reopenedStore.sourceHolds(plannedKey)).hasSize(2).allSatisfy(member ->
                        assertThat(member.state()).isEqualTo(TrainingDatasetPinState.RELEASED));
                verifyOwners(db, reopenedStore, key, iceberg, snapshots, false);
                var exportJobs = generation.builds(db);
                var exportStore = exportLifecycle(db, generation, exportJobs);
                var exportService = materializedService(db, exportStore, exportJobs, access, dispatch, registry, paimon);
                var exportKey = verifyMaterializedExport(db, exportStore, exportJobs, exportService, caller, sql,
                        snapshots, Instant.now().plusSeconds(120), selectedPaimon);
                verifySelectedSourceRows(exportStore, exportKey, factory, selectedPaimon, iceberg, snapshots);
            } finally {
                state.tryTransition(QueryState.CANCELLED);
                tracker.sealQueryIssuance(queryId);
                authority.cleanupMetadata().requireSuccess();
                tracker.retireQueryIssuance(queryId);
            }
        }
    }

    private static Key verifyMaterializedInputs(JdbcTrainingDatasetLifecycleStore store,
            TrainingDatasetStatementService service, QuerySession caller, String definition,
            Map<String, String> snapshots) {
        var name = Identifier.of("ice", "ml", "mixed_materialization_input");
        var key = TrainingDatasetStatementService.key(name, 1, caller);
        var created = service.createQualificationCandidate(
                new CreateTrainingDatasetStatement(name, 1, false, definition), caller);
        assertThat(created.state()).isEqualTo(TrainingDatasetState.DEFINED);
        var plan = service.qualifyRetainedMaterializationInputs(key, caller);
        // Each original SDK snapshot contains exactly one data file. The two later
        // files are not members of the retained materialization even after recompilation.
        assertThat(plan.sourceSplitCounts()).containsOnlyKeys(snapshots.keySet().toArray(String[]::new))
                .allSatisfy((source, count) -> assertThat(count).isOne());
        assertThat(service.qualifyPublication(key, caller)).isEqualTo(plan.sourceQualification());
        assertThat(service.qualifyRetainedMaterializationInputs(key, caller)).isEqualTo(plan);
        var version = store.find(key).orElseThrow();
        assertThat(version.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(version.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
        assertThat(version.export()).isEmpty();
        assertThat(version.readManifestSha256()).isEmpty();
        assertThat(service.retire(key, caller).state()).isEqualTo(TrainingDatasetState.RETIRING);
        return key;
    }

    private static JdbcTrainingDatasetLifecycleStore exportLifecycle(DataSource db,
            PostgresGenerationStores generation, GenerationJobSubmissionTransactions jobs) {
        return new JdbcTrainingDatasetLifecycleStore(db, jobs, generation.authority(),
                new JdbcExecutionTransactionFence());
    }

    private static TrainingDatasetStatementService materializedService(DataSource db,
            JdbcTrainingDatasetLifecycleStore store, org.pangrova.persistence.generation.api.job.GenerationJobStore jobs,
            DynamicRbacAccessControl access, QueryDispatcher dispatch, CatalogRegistry registry,
            TrainingDatasetStatementService.PaimonSourceAuthority paimon) {
        return new TrainingDatasetStatementService(new JdbcFeatureCatalogStore(db), store, jobs, access,
                dispatch::compileAuthorizedRelation, new SnapshotGenerationSplitPlanner(registry),
                new TrainingDatasetStatementService.ExportStorage("s3://fixture-bucket/warehouse/exports",
                        ignored -> Optional.empty(), 64L * 1024 * 1024),
                registry, ignored -> { throw new AssertionError("Literal fixture declaration"); }, Optional.of(paimon));
    }

    /** The same original public read fixtures also exercise actual private materialized job enrollment. */
    private static Key verifyMaterializedExport(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            org.pangrova.persistence.generation.api.job.GenerationJobStore jobs, TrainingDatasetStatementService service,
            QuerySession caller, String sql, Map<String, String> snapshots, Instant retention,
            PaimonRetainedPublication selectedPaimon) throws Exception {
        var name = Identifier.of("lake", "db", "mixed_export");
        var key = TrainingDatasetStatementService.key(name, 1, caller);
        var definition = CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of("source_query", sql,
                "source_snapshots", snapshots, "schema", Map.of("id", "BIGINT"),
                "lineage", List.of("ice.db.labels", "lake.db.docs"),
                "retention_until_epoch_ms", retention.toEpochMilli(), "read_strategy", "MATERIALIZED"));
        var created = service.createMaterializedQualificationCandidate(
                new CreateTrainingDatasetStatement(name, 1, false, definition), caller);
        assertThat(created.definition().privateMaterializedVector(2)).isTrue();
        var pending = service.publishMaterializedQualificationCandidate(key, caller);
        assertThat(pending.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(pending.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
        assertThat(store.sourceHolds(key)).hasSize(2).allSatisfy(status ->
                assertThat(status.state()).isEqualTo(TrainingDatasetPinState.PINNED));
        var job = jobs.findJob("tenant", pending.export().orElseThrow().jobId()).orElseThrow();
        assertThat(job.dependencySet().tabularInputs().orElseThrow().snapshots()).isEqualTo(snapshots);
        assertThat(jobs.loadAuthorizedDispatchSpec("tenant", job.jobId()).stageGraph().stages())
                .anySatisfy(stage -> assertThat(stage.sourceKeys()).contains("lake.db.docs"));
        var exactPaimon = new java.util.LinkedHashSet<String>();
        var actualSnapshots = new java.util.LinkedHashMap<String, String>();
        try (var connection = db.getConnection()) {
            var pages = new org.pangrova.persistence.generation.postgresql.query.PostgresGenerationQueries()
                    .loadPages(connection, "tenant", job.jobId());
            for (var page : pages) {
                for (var input : page.splits()) {
                    var split = org.pangrova.protocol.v2.DataSplit.parseFrom(input.canonicalSplitBytes());
                    actualSnapshots.put(split.getSourceId(), split.getSourceSnapshot());
                    if ("lake.db.docs".equals(split.getSourceId())) {
                        org.pangrova.protocol.source.ExactSourceReadContract.requireTaskReaderSupported(
                                split, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ);
                        assertThat(org.pangrova.protocol.source.ExactSourceReadContract.publicationRoot(split))
                                .contains(selectedPaimon.root().scope().tableRoot());
                        exactPaimon.add(split.getDataObjectId());
                    }
                }
            }
        }
        assertThat(actualSnapshots).isEqualTo(snapshots);
        assertThat(exactPaimon).hasSize(1);
        // Reconciliation revalidates the original independently pinned owner and immutable job.
        service.validateExportSnapshot(job);
        assertThat(service.publishMaterializedQualificationCandidate(key, caller)).isEqualTo(pending);
        assertThat(service.terminalExportInventory(job)).isEmpty();
        assertThat(service.computeExportInventory(job)).isEmpty();
        return key;
    }

    /** Independent SDK source-row oracle while the exact Dataset members remain retained.
     * The cross-format SQL plan and read lease are real; the join oracle is test-side,
     * not a substitute for the separately qualified Native SQL execution.
     */
    private static void verifySelectedSourceRows(JdbcTrainingDatasetLifecycleStore store, Key key,
            PaimonAuthoritativeCatalogFactory factory, PaimonRetainedPublication selectedPaimon,
            Table iceberg, Map<String, String> snapshots) throws Exception {
        var holds = store.sourceHolds(key);
        var paimon = holds.stream().map(member -> member.hold())
                .filter(hold -> hold.source().id().equals("lake.db.docs")).findFirst().orElseThrow();
        var ice = holds.stream().map(member -> member.hold())
                .filter(hold -> hold.source().id().equals("ice.db.labels")).findFirst().orElseThrow();
        var original = selectedPaimon.reference();
        assertThat(paimon.source().snapshot()).isEqualTo(snapshots.get("lake.db.docs"));
        assertThat(paimon.readIdentity()).isEqualTo(original.readIdentity());
        assertThat(paimon.source().uuid()).isEqualTo(original.tableUuid().toString());
        // Reopen under the actual durable Dataset hold, not a second artificial pin.
        var paimonRows = new ArrayList<Long>();
        factory.open(original.deployment()).read(original,
                SnapshotPinOwner.fromId(paimon.owner()).requireTrainingDataset(),
                row -> paimonRows.add(row.getLong("id")));
        assertThat(paimonRows).containsExactly(7L);

        iceberg.refresh();
        long snapshot = Long.parseLong(ice.source().snapshot());
        assertThat(ice.source().snapshot()).isEqualTo(snapshots.get("ice.db.labels"));
        var owner = SnapshotPinOwner.fromId(ice.owner()).requireTrainingDataset();
        var tag = SnapshotPinTags.forSnapshot(owner.indexId(), owner.generation(), owner.attemptId(),
                ice.source().snapshot());
        assertThat(iceberg.refs()).containsKey(tag);
        assertThat(iceberg.refs().get(tag).isTag()).isTrue();
        assertThat(iceberg.refs().get(tag).snapshotId()).isEqualTo(snapshot);
        var icebergRows = readIceberg(iceberg, snapshot);
        assertThat(icebergRows).containsExactly(7L);
        assertThat(readIceberg(iceberg, iceberg.currentSnapshot().snapshotId()))
                .containsExactlyInAnyOrder(7L, 9L);
        assertThat(icebergRows.stream().filter(paimonRows::contains).toList()).containsExactly(7L);
    }

    private static List<Long> readIceberg(Table table, long snapshot) throws Exception {
        var rows = new ArrayList<Long>();
        try (var files = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var file : files) {
                assertThat(file.deletes()).isEmpty();
                try (CloseableIterable<Record> records = Parquet.read(
                        table.io().newInputFile(file.file().path().toString()))
                        .project(table.schema()).createReaderFunc(schema ->
                                GenericParquetReaders.buildReader(table.schema(), schema)).build()) {
                    for (var record : records) rows.add((Long) record.getField("id"));
                }
            }
        }
        return List.copyOf(rows);
    }

    private static void verifyOwners(DataSource db, JdbcTrainingDatasetLifecycleStore store, Key key,
            Table iceberg, Map<String, String> snapshots, boolean active) throws Exception {
        iceberg.refresh();
        long original = Long.parseLong(snapshots.get("ice.db.labels"));
        assertThat(iceberg.refs().values().stream().filter(ref -> ref.isTag() && ref.snapshotId() == original).count())
                .isEqualTo(active ? 1L : 0L);
        var paimon = store.sourceHolds(key).stream().map(member -> member.hold())
                .filter(hold -> "PAIMON".equals(hold.source().format())).findFirst().orElseThrow();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT revoked_at IS NULL FROM paimon_retained_publication_owners
                WHERE tenant_id=? AND owner_id=?
                """)) {
            query.setString(1, key.id().tenantId());
            query.setString(2, paimon.owner());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getBoolean(1)).isEqualTo(active);
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static JdbcTrainingDatasetLifecycleStore lifecycle(DataSource db, PostgresGenerationStores generation) {
        return new JdbcTrainingDatasetLifecycleStore(db, (connection, job, dispatch, pages) -> {
            throw new AssertionError("Referenced Dataset must not create an export job");
        }, generation.authority(), new JdbcExecutionTransactionFence());
    }

    private static TrainingDatasetStatementService service(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            PostgresGenerationStores generation, CatalogRegistry registry, DynamicRbacAccessControl access,
            TrainingDatasetStatementService.PaimonSourceAuthority paimon, QueryDispatcher dispatch, Clock clock) {
        return new TrainingDatasetStatementService(new JdbcFeatureCatalogStore(db), store, generation.builds(db), access,
                dispatch::compileAuthorizedRelation, new SnapshotGenerationSplitPlanner(registry), "file:/unused-export",
                registry, ignored -> { throw new AssertionError("No Dataset artifact storage"); }, Optional.of(paimon), clock);
    }
}
