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
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.server.coordinator.bootstrap.MetaFileFixture;
import org.pangrova.server.coordinator.bootstrap.MetaDatasetReleaseFixture;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.common.crypto.Sha256Digests;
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
import org.pangrova.connector.lance.LanceHistoricalReadFixture;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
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
import org.pangrova.metadata.testinfra.GenerationStoreFixture;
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
import org.pangrova.server.coordinator.bootstrap.PaimonCatalogFixture;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SQL Dataset metadata service and durable ordinary read preparation, with no simulated data endpoint. */
@Isolated
class PaimonMixedDatasetServiceIntegrationTest {
    private static final String TENANT = "tenant-a";

    @TempDir Path directory;

    @Test
    @Timeout(180)
    void ordinaryMixedDatasetServiceReopensHistoricalSourcesAndRetiresBothOwners() throws Exception {
        var db = MigratedPostgres.create();
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture -> verify(db, directory, fixture.wire().endpoint()));
    }

    @Test
    @Timeout(180)
    void ordinaryThreeFormatDatasetRetainsAndReopensHistoricalLanceAlongsideIcebergAndPaimon() throws Exception {
        var db = MigratedPostgres.create();
        S3SdkWireFixture.exercise(directory, "fixture-bucket",
                fixture -> verify(db, directory, fixture.wire().endpoint(), true));
    }

    static void verify(DataSource db, Path directory, String endpoint) throws Exception {
        verify(db, directory, endpoint, false);
    }

    static void verify(DataSource db, Path directory, String endpoint, boolean includeLance) throws Exception {
        verifyMixed(db, directory, endpoint, includeLance);
    }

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

    private static void verifyMixed(DataSource db, Path directory, String endpoint, boolean includeLance) throws Exception {
        try (var connection = db.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO tenants(tenant_id,name,status,created_at,updated_at) VALUES(?,?,'ACTIVE',now(),now())
                """)) {
            insert.setString(1, TENANT);
            insert.setString(2, TENANT);
            insert.executeUpdate();
        }
        var repository = new PostgresCatalogDeploymentRepository(db);
        var paimon = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://fixture-bucket/warehouse", "metastore", "pangrova",
                        "native.storage.s3.endpoint", endpoint, "native.storage.s3.region", "us-west-1",
                        "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
                        "native.storage.s3.access-key", "fixture", "native.storage.s3.secret-key", "fixture"),
                "", Set.of(TENANT));
        repository.saveCatalogDescriptor(paimon);
        var deployment = new SourceCatalogDeployment("lake", paimon.incarnationId(), paimon.revision());
        var accepted = PaimonIssuedWorkerIntegrationTest.publishForSql(db,
                new SourceCatalogDeclaration(deployment, paimon.provider(), paimon.properties(), paimon.allowedTenants()),
                TENANT, Files.createDirectory(directory.resolve("drafts")));
        assertThat(accepted.get(0).sdkRows(db)).containsExactly(7L);
        assertThat(accepted.get(1).sdkRows(db)).containsExactly(7L, 9L);
        String paimonSnapshot = Long.toString(accepted.get(0).publication().snapshot());
        var warehouse = Files.createDirectory(directory.resolve("iceberg"));
        var ice = new CatalogDescriptor("ice", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", warehouse.toString()), "", Set.of(TENANT));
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
        var factory = PaimonCatalogFixture.create(db, ignored -> {
            throw new AssertionError("Fixture credentials are literal");
        }, models, BundledPaimonTestFormat.load(PaimonMixedDatasetServiceIntegrationTest.class.getClassLoader()),
                stores.control()).orElseThrow();
        var host = new JdbcManagedSourceCatalog(db, deployment, ignored -> {
            throw new AssertionError("Dataset metadata preparation cannot dispatch a write");
        }, new JdbcExecutionTransactionFence(), models, tableAuthority);
        try (var lance = includeLance ? LanceHistoricalReadFixture.open(db, directory.resolve("lance"),
                name -> CatalogExecutionBindingFactory.from(
                        repository.getCatalogDescriptor(name).orElseThrow()).toByteArray()) : null) {
            verifyConnectorCohort(db, repository, iceberg, lance, host, icebergSnapshot,
                    new ServiceCatalogs(stores, models, tableAuthority, factory, table, accepted.get(0).publication(),
                            paimonSnapshot));
        } finally {
            iceberg.close();
        }
    }

    private record ServiceCatalogs(
            org.pangrova.persistence.table.api.provider.TableStores stores,
            JdbcCurrentModelAuthority models, PostgresTableControlWriteAuthority tableAuthority,
            PaimonCatalogFixture factory, Table iceberg,
            PaimonRetainedPublication retainedPaimon, String paimonSnapshot) {}

    private static void verifyConnectorCohort(DataSource db, PostgresCatalogDeploymentRepository repository,
            HadoopCatalog iceberg, LanceHistoricalReadFixture lance, JdbcManagedSourceCatalog host,
            String icebergSnapshot, ServiceCatalogs cohort)
            throws Exception {
        var registry = new CatalogRegistry(cohort.stores(), repository, descriptor -> {
            if (descriptor.provider().equals("iceberg")) {
                return new ConnectorCatalogHandle(descriptor, new IcebergConnector(descriptor.name(), iceberg));
            }
            if (lance != null && descriptor.name().equals(lance.catalog())) {
                return new ConnectorCatalogHandle(descriptor, lance.connector());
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
            var grant = access(db, registry, Optional.ofNullable(lance));
            var generation = new GenerationStoreFixture(cohort.models(), cohort.tableAuthority());
            var snapshots = new java.util.HashMap<>(Map.of("ice.db.labels", icebergSnapshot,
                    "lake.db.docs", cohort.paimonSnapshot()));
            String sql = "SELECT a.id FROM ice.db.labels a JOIN lake.db.docs b ON a.id=b.id";
            if (lance != null) {
                var source = lance.catalog() + "." + lance.table();
                snapshots.put(source, "1");
                sql += " JOIN " + source + " l ON a.id=CAST(l.id AS BIGINT)+6";
            }
            verifyService(db, registry, grant, generation, cohort.factory(), cohort.iceberg(),
                    cohort.retainedPaimon(), Map.copyOf(snapshots), sql);
        } finally {
            registry.shutdown();
        }
    }

    private static DynamicRbacAccessControl access(DataSource db, CatalogRegistry registry,
            Optional<LanceHistoricalReadFixture> lance) {
        var roles = new JdbcRoleStore(db);
        var grants = new JdbcGrantStore(db);
        String role = "mixed-dataset-service";
        roles.createRole(Role.of(role));
        roles.grantRoleToUser(UserRoleAssignment.of("alice", role));
        grants.addGrant(PrivilegeGrant.of(role, Privilege.ALL, "SCHEMA", "ice", "ml", null, null));
        grants.addGrant(PrivilegeGrant.of(role, Privilege.SELECT, "TABLE", "ice", "db", "labels", null));
        grants.addGrant(PrivilegeGrant.of(role, Privilege.SELECT, "TABLE", "lake", "db", "docs", null));
        lance.ifPresent(source -> grants.addGrant(PrivilegeGrant.of(role, Privilege.SELECT, "TABLE",
                source.catalog(), source.table().schema(), source.table().table(), null)));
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
            GenerationStoreFixture generation, PaimonCatalogFixture factory,
            Table iceberg, PaimonRetainedPublication selectedPaimon, Map<String, String> snapshots, String sql) throws Exception {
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
                    new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(authority);
            try {
                var name = Identifier.of("ice", "ml", "mixed_service");
                var inputs = Map.of("source_query", sql,
                        "source_snapshots", snapshots, "schema", Map.of("id", "BIGINT"),
                        "lineage", snapshots.keySet().stream().sorted().toList(),
                        "retention_until_epoch_ms", retention.toEpochMilli(), "read_strategy", "SNAPSHOT");
                var oldWithoutAttestation = CanonicalJsonMapper.writeValueAsStringUnchecked(inputs);
                var missing = new CreateTrainingDatasetStatement(name, 1, false, oldWithoutAttestation);
                assertThatThrownBy(() -> service.create(missing, caller))
                        .hasMessageContaining("requires producer source consistency evidence");
                var key = TrainingDatasetStatementService.key(name, 1, caller);
                assertThat(store.find(key)).isEmpty();
                var attested = DatasetProducerConsistencyFixture.attest(inputs);
                var json = CanonicalJsonMapper.writeValueAsStringUnchecked(attested);
                var wrong = (com.fasterxml.jackson.databind.node.ObjectNode) CanonicalJsonMapper.readValueUnchecked(
                        json, com.fasterxml.jackson.databind.JsonNode.class);
                ((com.fasterxml.jackson.databind.node.ObjectNode) wrong.path("source_consistency"))
                        .put("source_vector_sha256", "0".repeat(64));
                assertThatThrownBy(() -> service.create(new CreateTrainingDatasetStatement(
                        name, 1, false, wrong.toString()), caller))
                        .hasMessageContaining("differs from the exact source vector");
                assertThat(store.find(key)).isEmpty();
                var created = service.create(new CreateTrainingDatasetStatement(name, 1, false, json), caller);
                assertThat(created.state()).isEqualTo(TrainingDatasetState.DEFINED);
                assertThat(created.definition().publicSnapshotVector()).isTrue();
                var published = service.publish(new PublishTrainingDatasetStatement(name, 1), caller);
                assertThat(published.state()).isEqualTo(TrainingDatasetState.PUBLISHED);
                assertThat(published.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
                assertThat(published.definition().key()).isEqualTo(key);
                var stored = new JdbcFeatureCatalogStore(db).findTrainingDataset(key.id(), key.version()).orElseThrow();
                var frozen = CanonicalJsonMapper.readValueUnchecked(stored.definitionJson(),
                        com.fasterxml.jackson.databind.JsonNode.class);
                assertThat(frozen.path("source_consistency")).isEqualTo(attested.get("source_consistency"));
                assertThat(stored.definitionSha256()).isEqualTo(
                        org.pangrova.ai.control.feature.DatasetDefinitionJson.fragmentSha256(frozen));
                verifyOwners(db, store, key, iceberg, snapshots, true);
                append(iceberg, "later", 9L);
                assertThat(Long.toString(iceberg.currentSnapshot().snapshotId())).isNotEqualTo(snapshots.get("ice.db.labels"));
                var reopenedStore = lifecycle(db, generation);
                var reopened = service(db, reopenedStore, generation, registry, access, paimon, dispatch, clock);
                assertThat(reopened.publish(new PublishTrainingDatasetStatement(name, 1), caller)).isEqualTo(published);
                assertThat(reopened.describeVersion(key, caller).sourceVersions()).hasSize(snapshots.size());
                verifyProducerEvidenceDoesNotGrantRead(db, reopened, key, caller);
                var anchorStore = new JdbcExecutionAnchorStore(db);
                String readId = "mixed-dataset-read";
                var anchor = anchorStore.tryAcquireLimitedQuery(readId, "coordinator", "mixed-service",
                        Duration.ofMinutes(2), TENANT, 4).orElseThrow().anchor();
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
                    assertThat(reopenedStore.requestClose(TENANT, readId, "alice", now).orElseThrow().state())
                            .isEqualTo(TrainingDatasetReadState.CLOSING);
                } finally {
                    readerState.tryTransition(QueryState.CANCELLED);
                    tracker.sealQueryIssuance(readId);
                    readerAuthority.cleanupMetadata().requireSuccess();
                    tracker.retireQueryIssuance(readId);
                    assertThat(anchorStore.releaseLocallyDrainedQuery(anchor)).isTrue();
                }
                assertThat(reopenedStore.reconcileSnapshotRead(request, now.plusSeconds(1))).isTrue();
                assertThat(reopenedStore.findRead(TENANT, readId).orElseThrow().state())
                        .isEqualTo(TrainingDatasetReadState.DRAINED);
                var plannedKey = verifyMaterializedInputs(reopenedStore, reopened, caller, json, snapshots);
                assertThat(reopened.retire(key, caller).state()).isEqualTo(TrainingDatasetState.RETIRING);
                assertThat(reopenedStore.claimSourceReleases(key, now)).isEmpty();
                var maintenance = service(db, reopenedStore, generation, registry, access, paimon, dispatch,
                        Clock.fixed(retention.plusSeconds(1), ZoneOffset.UTC)).retentionMaintenance();
                // The original owner is bounded by elapsed work, not by a guarantee that one poll drains both versions.
                for (int pass = 0; pass < 16 && maintenance.poll(); pass++) {
                    // Continue only when the production owner reports pending work.
                }
                assertThat(reopenedStore.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
                assertThat(reopenedStore.sourceHolds(key)).hasSize(snapshots.size()).allSatisfy(member ->
                        assertThat(member.state()).isEqualTo(TrainingDatasetPinState.RELEASED));
                assertThat(reopenedStore.find(plannedKey).orElseThrow().state())
                        .isEqualTo(TrainingDatasetState.RETIRED);
                assertThat(reopenedStore.sourceHolds(plannedKey)).hasSize(snapshots.size()).allSatisfy(member ->
                        assertThat(member.state()).isEqualTo(TrainingDatasetPinState.RELEASED));
                verifyOwners(db, reopenedStore, key, iceberg, snapshots, false);
                var exportJobs = generation.builds(db);
                var exportStore = exportLifecycle(db, generation, exportJobs);
                var exportService = materializedService(db, exportStore, exportJobs, access, dispatch, registry, paimon);
                var horizon = Instant.now().plusSeconds(120);
                if (snapshots.keySet().stream().anyMatch(source -> source.startsWith("lance_schema."))) {
                    // The genuine historical Lance SDK fixture qualifies retained reference reads and input planning,
                    // not a serving Native materialization. Keep that production gate explicit.
                    assertThatThrownBy(() -> verifyMaterializedExport(db, exportStore, exportJobs, exportService,
                            caller, sql, snapshots, horizon, selectedPaimon))
                            .hasMessageContaining("Dataset retained read strategy is not qualified");
                    assertThat(exportStore.find(TrainingDatasetStatementService.key(
                            Identifier.of("lake", "db", "mixed_export"), 1, caller))).isEmpty();
                } else {
                    var exportKey = verifyMaterializedExport(db, exportStore, exportJobs, exportService, caller, sql,
                            snapshots, horizon, selectedPaimon);
                    verifySelectedSourceRows(exportStore, exportKey, factory, selectedPaimon, iceberg, snapshots);
                }
            } finally {
                state.tryTransition(QueryState.CANCELLED);
                tracker.sealQueryIssuance(queryId);
                authority.cleanupMetadata().requireSuccess();
                tracker.retireQueryIssuance(queryId);
            }
        }
    }

    private static void verifyProducerEvidenceDoesNotGrantRead(DataSource db, TrainingDatasetStatementService service,
            Key key, QuerySession caller) {
        var grants = new JdbcGrantStore(db);
        String role = "mixed-dataset-service";
        assertThat(grants.revokeGrants(role, Privilege.SELECT, "ice", "db", "labels")).isOne();
        try {
            assertThatThrownBy(() -> service.describeVersion(key, caller))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        } finally {
            grants.addGrant(PrivilegeGrant.of(role, Privilege.SELECT, "TABLE", "ice", "db", "labels", null));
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
                .allSatisfy((source, count) -> {
                    if (source.startsWith("lance_schema.")) {
                        assertThat(count).isPositive();
                    } else {
                        assertThat(count).isOne();
                    }
                });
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
            GenerationStoreFixture generation, GenerationJobSubmissionTransactions jobs) {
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
                "lineage", snapshots.keySet().stream().sorted().toList(),
                "retention_until_epoch_ms", retention.toEpochMilli(), "read_strategy", "MATERIALIZED"));
        var created = service.createMaterializedQualificationCandidate(
                new CreateTrainingDatasetStatement(name, 1, false, definition), caller);
        assertThat(created.definition().privateMaterializedVector(snapshots.size())).isTrue();
        var pending = service.publishMaterializedQualificationCandidate(key, caller);
        assertThat(pending.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(pending.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
        assertThat(store.sourceHolds(key)).hasSize(snapshots.size()).allSatisfy(status ->
                assertThat(status.state()).isEqualTo(TrainingDatasetPinState.PINNED));
        var job = jobs.findJob(TENANT, pending.export().orElseThrow().jobId()).orElseThrow();
        assertThat(job.dependencySet().tabularInputs().orElseThrow().snapshots()).isEqualTo(snapshots);
        assertThat(jobs.loadAuthorizedDispatchSpec(TENANT, job.jobId()).stageGraph().stages())
                .anySatisfy(stage -> assertThat(stage.sourceKeys()).contains("lake.db.docs"));
        var exactPaimon = new java.util.LinkedHashSet<String>();
        var actualSnapshots = new java.util.LinkedHashMap<String, String>();
        try (var connection = db.getConnection()) {
            var pages = new org.pangrova.persistence.generation.postgresql.query.PostgresGenerationQueries()
                    .loadPages(connection, TENANT, job.jobId());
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
            PaimonCatalogFixture factory, PaimonRetainedPublication selectedPaimon,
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
        for (var status : holds) {
            var source = status.hold().source();
            if ("LANCE".equals(source.format())) {
                assertThat(source.snapshot()).isEqualTo(snapshots.get(source.id()));
                LanceHistoricalReadFixture.verifyHistoricalRows(source.location());
            }
        }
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
        var lance = store.sourceHolds(key).stream().map(member -> member.hold())
                .filter(hold -> "LANCE".equals(hold.source().format())).findFirst();
        if (lance.isPresent()) {
            var owner = SnapshotPinOwner.fromId(lance.orElseThrow().owner()).requireTrainingDataset();
            try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                    SELECT released_at IS NULL FROM managed_source_retained_snapshot_pins
                    WHERE tenant_id=? AND owner_namespace=? AND owner_generation=? AND owner_attempt=?
                    """)) {
                query.setString(1, key.id().tenantId());
                query.setString(2, owner.indexId());
                query.setInt(3, owner.generation());
                query.setString(4, owner.attemptId());
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getBoolean(1)).isEqualTo(active);
                    assertThat(rows.next()).isFalse();
                }
            }
        }
    }

    private record StageHttpAdmission(S3SdkWireFixture.Session storage, CoordinatorTaskTracker tracker) {}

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

    private static JdbcTrainingDatasetLifecycleStore lifecycle(DataSource db, GenerationStoreFixture generation) {
        return new JdbcTrainingDatasetLifecycleStore(db, (connection, job, dispatch, pages) -> {
            throw new AssertionError("Referenced Dataset must not create an export job");
        }, generation.authority(), new JdbcExecutionTransactionFence());
    }

    private static TrainingDatasetStatementService service(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            GenerationStoreFixture generation, CatalogRegistry registry, DynamicRbacAccessControl access,
            TrainingDatasetStatementService.PaimonSourceAuthority paimon, QueryDispatcher dispatch, Clock clock) {
        return new TrainingDatasetStatementService(new JdbcFeatureCatalogStore(db), store, generation.builds(db), access,
                dispatch::compileAuthorizedRelation, new SnapshotGenerationSplitPlanner(registry), "file:/unused-export",
                registry, ignored -> { throw new AssertionError("No Dataset artifact storage"); }, Optional.of(paimon), clock);
    }
}
