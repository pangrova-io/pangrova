package org.pangrova.coordinator.indexing.lifecycle;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.connector.iceberg.type.IcebergTypeMapper;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DeferredSnapshotPinProvider;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.IndexDdlContext;
import org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor;
import org.pangrova.coordinator.indexing.ddl.IndexSourceAuthority;
import org.pangrova.indexing.api.data.btree.BTreeIndexData;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.evolution.SchemaChangeEvent;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.LifecycleConfig;
import org.pangrova.indexing.evolution.IndexSchemaEvolutionHandler;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.indexing.strategies.btree.provider.BTreeStrategyProvider;
import org.pangrova.indexing.strategy.IndexEngineRegistry;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.AlterIndexStatement;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Real Iceberg schema evolution, PostgreSQL fences, and scalar artifact publication. */
class IndexSchemaMaintenanceIntegrationTest {
    private static final String TENANT = "schema-maintenance";
    private static final String INDEX_NAME = "by_value";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final Identifier SQL_TABLE = Identifier.of("cat", "db", "items");

    @TempDir
    Path directory;

    @Test
    void schemaFencesSurviveMaintenanceButExplicitRebuildCanPublishFreshKeys() throws Exception {
        exercise(SharedPostgresContainer.migratedDataSource("schema_maintenance"));
    }

    void exercise(DataSource dataSource) throws Exception {
        var indexes = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.of("value"), TABLE));
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("warehouse").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "id", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "value", Types.IntegerType.get())));
            var first = file(table, "first", 17);
            table.newAppend().appendFile(first).commit();
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(dataSource),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            var resolver = new ConnectorAccessorResolver(registry);
            var config = new IndexingConfig(directory.resolve("indexes").toUri().toString(), false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, true, 2), null));
            var providers = new IndexEngineRegistry(List.of(new BTreeStrategyProvider()));
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()), true);
            try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers,
                    new IndexStorageManager(), serializer, new JdbcIndexBuildClaimRepository(dataSource),
                    new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null)) {
                var services = new IndexBuildServices(builds, null);
                var ddl = new IndexDdlContext(indexes, services, registry, resolver);
                var ctx = new IndexConsistencyContext(indexes, services, resolver, config,
                        new MaintenanceLeaderElection(new InMemoryDistributedLease(), "schema-maintenance"));
                var evolution = new IndexSchemaEvolutionHandler(indexes, (descriptor, event) ->
                        IndexSourceAuthority.forDescriptor(indexes, services, resolver, descriptor)
                                .resolveTableObservation("cat", "db", "items"));
                try (var checker = new IndexConsistencyChecker(ctx, null)) {
                    create(ddl);
                    var initial = onlyIndex(indexes);
                    verify(indexes, serializer, initial, 0, snapshot(table), 17);
                    var second = file(table, "second", 23);
                    table.newAppend().appendFile(second).commit();
                    checker.checkAll();
                    var ready = onlyIndex(indexes);
                    verify(indexes, serializer, ready, 1, snapshot(table), 17, 23);
                    var old = indexes.findActiveIndexGeneration(ready.indexId()).orElseThrow();
                    var pins = IndexSourceAuthority.forDescriptor(indexes, services, resolver, ready)
                            .resolveSnapshotPinProvider();
                    var oldPins = pins.getSnapshotPinsForIndex("cat", "db", "items", ready.indexId());
                    assertThat(oldPins).isNotEmpty();

                    // Same spelling and type, different physical Iceberg field ID.
                    table.refresh(); // The pin owner commits Iceberg metadata under a separate table handle.
                    int originalFieldId = table.schema().findField("value").fieldId();
                    table.updateSchema().deleteColumn("value").commit();
                    table.updateSchema().addColumn("value", Types.IntegerType.get()).commit();
                    assertThat(table.schema().findField("value").fieldId()).isNotEqualTo(originalFieldId);
                    assertThat(snapshot(table)).isEqualTo(old.sourceSnapshot());
                    assertThat(evolution.reconcile()).isOne();
                    var fenced = onlyIndex(indexes);
                    assertThat(fenced.staleReason()).isEqualTo("source_schema_mismatch");
                    var corrected = file(table, "new-field", 42);
                    table.newOverwrite().deleteFile(first).deleteFile(second).addFile(corrected).commit();
                    assertMaintenanceFence(indexes, checker, fenced, snapshot(table));
                    assertThat(indexes.findActiveIndexGeneration(ready.indexId())).contains(old);
                    assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", ready.indexId()))
                            .containsAll(oldPins);
                    rebuild(ddl);
                    var rebound = onlyIndex(indexes);
                    verify(indexes, serializer, rebound, 2, snapshot(table), 42);
                    assertThat(rebound.sourceSchemaFingerprint()).isNotEqualTo(ready.sourceSchemaFingerprint());
                    assertThat(rebound.sourceSchemaFingerprint()).isEqualTo(IndexSchemaFingerprint.of(
                            List.of("value"), IcebergTypeMapper.toPangrovaColumns(table.schema())));

                    verifyJournalFence(table, indexes, checker, evolution, ddl, services, resolver, serializer);
                }
            } finally {
                registry.shutdown();
            }
        }
    }

    private static void verifyJournalFence(Table table, JdbcIndexMetadataStore indexes, IndexConsistencyChecker checker,
            IndexSchemaEvolutionHandler evolution, IndexDdlContext ddl, IndexBuildServices services,
            ConnectorAccessorResolver resolver, IndexSerializer serializer) throws Exception {
        // A confirmed DDL operation can retain the indexed declaration itself;
        // it still cannot prove physical generation incarnation for automatic recovery.
        table.refresh();
        var ready = onlyIndex(indexes);
        // The journal must also fence an ordinary staging reservation. Its
        // eventual cleanup must not implicitly rebuild the schema-fenced descriptor.
        assertThat(indexes.beginIndexGeneration(ready.indexId(), ready.generation() + 1, snapshot(table),
                Instant.now(), ready.updatedAt(), ready.state(), ready.generation())).isTrue();
        var accessors = IndexSourceAuthority.forDescriptor(indexes, services, resolver, ready);
        var source = accessors.resolveTableObservation("cat", "db", "items").identity();
        var operation = evolution.prepare(SchemaChangeEvent.addColumn(TENANT, "cat", "db", "items",
                "unindexed", "INTEGER"), source);
        table.updateSchema().addColumn("unindexed", Types.IntegerType.get()).commit();
        var target = accessors.resolveTableObservation("cat", "db", "items").identity();
        assertThat(source).isPresent();
        assertThat(target).isPresent();
        evolution.committed(operation, target);
        evolution.applyCommitted(operation);
        var fenced = onlyIndex(indexes);
        assertThat(fenced.staleReason()).isEqualTo("schema_evolution");
        assertThat(fenced.sourceSchemaFingerprint()).isEqualTo(ready.sourceSchemaFingerprint());
        assertThat(indexes.findIndexBuildRecoveryCandidates()).singleElement()
                .satisfies(candidate -> assertThat(candidate.state()).isEqualTo("FAILED"));
        var recovery = new StuckBuildRecovery(new IndexCommitContext(indexes, services, resolver),
                Duration.ZERO, 1, new MaintenanceLeaderElection(new InMemoryDistributedLease(), "schema-recovery"));
        assertThat(recovery.recoverStuckBuilds()).isOne();
        assertThat(indexes.findIndexBuildRecoveryCandidates()).isEmpty();
        assertMaintenanceFence(indexes, checker, fenced, snapshot(table));
        rebuild(ddl);
        verify(indexes, serializer, onlyIndex(indexes), 3, snapshot(table), 42);
    }

    private static void assertMaintenanceFence(JdbcIndexMetadataStore indexes, IndexConsistencyChecker checker,
                                               IndexDescriptor fenced, String target) {
        assertThat(fenced.state()).isEqualTo(IndexState.STALE);
        checker.checkAll();
        checker.checkAll();
        assertThat(onlyIndex(indexes)).isEqualTo(fenced);
        assertThat(indexes.findIndexGenerationSnapshotReservation(
                fenced.indexId(), fenced.generation() + 1, target)).isEmpty();
        assertThat(indexes.beginIndexGeneration(fenced.indexId(), fenced.generation() + 1, target,
                Instant.now(), fenced.updatedAt(), fenced.state(), fenced.generation())).isFalse();
        assertThat(indexes.findPublishedIndexCandidates(TENANT, "cat", "db", "items", target, List.of("value")))
                .isEmpty();
    }

    private static void create(IndexDdlContext context) {
        try (var executor = new IndexDdlExecutor(context, null)) {
            executor.executeCreateIndex(new CreateIndexStatement(INDEX_NAME, SQL_TABLE,
                    List.of("value"), "BTREE", false, Map.of(), true), session());
        }
    }

    private static void rebuild(IndexDdlContext context) {
        try (var executor = new IndexDdlExecutor(context, null)) {
            executor.executeAlterIndex(new AlterIndexStatement(INDEX_NAME, SQL_TABLE), session());
        }
    }

    private static QuerySession session() {
        return new QuerySession("schema-maintenance-query", Map.of(),
                new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH), TENANT,
                Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static IndexDescriptor onlyIndex(JdbcIndexMetadataStore indexes) {
        return indexes.findIndexesByTable(TENANT, "cat", "db", "items").stream().findFirst().orElseThrow();
    }

    private static void verify(JdbcIndexMetadataStore indexes, IndexSerializer serializer, IndexDescriptor descriptor,
                               int generation, String snapshot, Integer... expected) throws Exception {
        assertThat(descriptor.state()).isEqualTo(IndexState.READY);
        assertThat(descriptor.generation()).isEqualTo(generation);
        assertThat(indexes.findActiveIndexGeneration(descriptor.indexId())).hasValueSatisfying(active -> {
            assertThat(active.generation()).isEqualTo(generation);
            assertThat(active.sourceSnapshot()).isEqualTo(snapshot);
        });
        var keys = new ArrayList<Comparable<?>>();
        for (IndexFileMapping mapping : indexes.getIndexFileMappings(descriptor.indexId())) {
            if (mapping.generation() != generation) continue;
            var bytes = Files.readAllBytes(Path.of(URI.create(mapping.indexFilePath())));
            var artifact = (BTreeIndexData) serializer.deserialize(bytes).orElseThrow();
            for (var page : artifact.leafPages()) keys.addAll(page.keys());
        }
        assertThat(keys).containsExactlyInAnyOrder(expected);
    }

    private static String snapshot(Table table) {
        return Long.toString(table.currentSnapshot().snapshotId());
    }

    private static DataFile file(Table table, String name, int value) throws Exception {
        var path = table.location() + "/data/" + name + ".parquet";
        var row = GenericRecord.create(table.schema());
        row.setField("id", value);
        row.setField("value", value);
        try (var out = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            out.add(row);
        }
        return DataFiles.builder(table.spec()).withPath(path).withFormat("parquet").withRecordCount(1)
                .withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
    }
}
