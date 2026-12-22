package org.pangrova.coordinator.indexing.lifecycle;

import org.apache.hadoop.conf.Configuration;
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
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.predicate.IndexPredicate;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DeferredSnapshotPinProvider;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.IndexDdlContext;
import org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor;
import org.pangrova.coordinator.indexing.ddl.IndexSourceAuthority;
import org.pangrova.indexing.api.codec.TypeSerializer;
import org.pangrova.indexing.api.data.IndexData;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.strategy.IndexStrategyProvider;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.IndexingConfig;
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
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Actual selected SDK data, exact durable attempt pin and no premature release. */
class ScalarSourceDrainIntegrationTest {
    private static final String TENANT = "scalar-drain";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");

    @TempDir Path directory;

    @Test
    void failedStrategyWithDrainedActualCursorMakesOnlyExactConstructionPinEligible() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("scalar_failed_strategy_drained");
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("warehouse").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            writeRows(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            verifyFailedBuild(db, connector, Long.toString(table.currentSnapshot().snapshotId()));
        }
    }

    private static void writeRows(Table table) throws Exception {
        String path = table.location() + "/data/two-rows.parquet";
        try (var writer = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            for (long value : List.of(3L, 9L)) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", value);
                writer.add(row);
            }
        }
        var file = DataFiles.builder(table.spec()).withPath(path).withFormat("parquet").withRecordCount(2)
                .withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
        table.newAppend().appendFile(file).commit();
    }

    private void verifyFailedBuild(DataSource db, IcebergConnector connector, String snapshot) throws Exception {
        var indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
        GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.of("id"), TABLE));
        var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
        registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of(), "", Set.of(TENANT)));
        var resolver = new ConnectorAccessorResolver(registry);
        var observedRow = new AtomicReference<List<Comparable<?>>>();
        var strategies = new IndexEngineRegistry(List.of(failingStrategy(observedRow)));
        var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(strategies.providers()), true);
        Path indexDirectory = directory.resolve("indexes");
        var config = new IndexingConfig(indexDirectory.toUri().toString(), false, null, null);
        try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, strategies,
                new IndexStorageManager(), serializer, new JdbcIndexBuildClaimRepository(db),
                new MetadataBackedGenerationChecker(indexes), new DeferredSnapshotPinProvider(indexes, null, resolver),
                null), null)) {
            var services = new IndexBuildServices(builds, null);
            try (var ddl = new IndexDdlExecutor(new IndexDdlContext(indexes, services, registry, resolver), null)) {
                ddl.executeCreateIndex(new CreateIndexStatement("failed_strategy", Identifier.of("cat", "db", "items"),
                        List.of("id"), "BTREE", false, Map.of(), true),
                        new QuerySession("scalar-drain", Map.of(),
                                new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH), TENANT,
                                Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()));
            }
            assertThat(observedRow.get()).containsExactly(3L);
            var descriptor = indexes.findIndexesByTable(TENANT, "cat", "db", "items").get(0);
            assertThat(descriptor.state()).isEqualTo(IndexState.STALE);
            assertThat(indexes.findActiveIndexGeneration(descriptor.indexId())).isEmpty();
            assertThat(indexes.getIndexFileMappings(descriptor.indexId())).isEmpty();
            if (Files.exists(indexDirectory)) {
                try (var paths = Files.walk(indexDirectory)) {
                    assertThat(paths.filter(Files::isRegularFile).toList()).isEmpty();
                }
            }
            verifyExactPin(indexes, services, resolver, descriptor, snapshot);
        } finally {
            registry.shutdown();
        }
    }

    private static void verifyExactPin(JdbcIndexMetadataStore indexes, IndexBuildServices services,
            ConnectorAccessorResolver resolver, org.pangrova.indexing.api.descriptor.IndexDescriptor descriptor,
            String snapshot) {
        var accessors = IndexSourceAuthority.forDescriptor(indexes, services, resolver, descriptor);
        var provider = accessors.resolveSnapshotPinProvider();
        var retained = provider.getSnapshotPinsForIndex("cat", "db", "items", descriptor.indexId());
        assertThat(retained).hasSize(1);
        var reference = retained.get(0);
        assertThat(reference.snapshotToken()).isEqualTo(snapshot);
        var pin = indexes.findScalarSnapshotPin(reference.owner()).orElseThrow();
        assertThat(pin.owner()).isEqualTo(reference.owner());
        assertThat(pin.snapshot()).isEqualTo(snapshot);
        assertThat(pin.physicalOwner()).isEqualTo(accessors.validateSelectedSourceOwner(
                "cat", accessors.selectScalarRead(descriptor)));
        // Only the existing terminal/no-claim and original-owner gates make
        // the exact durable attempt eligible. The connector hold still exists.
        assertThat(pin.state()).isEqualTo("DRAINED");
        assertThat(indexes.listScalarSnapshotPinCleanupCandidates(Instant.now().plusSeconds(1), 100)).containsExactly(pin);
        assertThat(provider.getSnapshotPinsForIndex("cat", "db", "items", descriptor.indexId()))
                .containsExactlyElementsOf(retained);
    }

    private static IndexStrategyProvider failingStrategy(AtomicReference<List<Comparable<?>>> observedRow) {
        var delegate = new BTreeStrategyProvider();
        return new IndexStrategyProvider() {
            @Override public IndexType supportedType() { return delegate.supportedType(); }
            @Override public TypeSerializer<?> payloadSerializer() { return delegate.payloadSerializer(); }
            @Override public IndexData build(Iterator<List<Comparable<?>>> rows, Map<String, String> props) {
                observedRow.set(List.copyOf(rows.next()));
                throw new IllegalStateException("ordinary strategy failure after first SDK row");
            }
            @Override public IndexEvalResult evaluate(IndexData data, IndexPredicate predicate) {
                return delegate.evaluate(data, predicate);
            }
        };
    }
}
