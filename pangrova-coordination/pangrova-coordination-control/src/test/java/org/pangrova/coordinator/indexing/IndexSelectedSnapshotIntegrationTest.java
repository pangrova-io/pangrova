package org.pangrova.coordinator.indexing;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DeferredSnapshotPinProvider;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.IndexDdlContext;
import org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor;
import org.pangrova.coordinator.indexing.lifecycle.MetadataBackedGenerationChecker;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.indexing.api.evaluation.IndexEvaluatedSplit;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.pruning.IndexEvalConfig;
import org.pangrova.indexing.pruning.IndexSplitFilter;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.indexing.strategies.bloom.provider.BloomFilterStrategyProvider;
import org.pangrova.indexing.strategy.IndexEngineRegistry;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.planner.analysis.ScanPredicates;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Real SDK split planning, DDL artifact creation, PG generation selection and canonical worker hints. */
class IndexSelectedSnapshotIntegrationTest {
    private static final String TENANT = "index-query-source";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final SchemaTableName RELATION = new SchemaTableName("db", "items");
    private static final ScanPredicates SCAN = new ScanPredicates(TABLE, List.of(new EqualTo("id", 10L)));

    @TempDir Path directory;

    @Test
    void icebergExactReadAndHistoricalSharedFileDoNotSharePublishedGeneration() throws Exception {
        exerciseIceberg(SharedPostgresContainer.migratedDataSource("index_selected_iceberg"));
    }

    @Test
    void paimonExactReadAndHistoricalSharedFileDoNotSharePublishedGeneration() throws Exception {
        exercisePaimon(SharedPostgresContainer.migratedDataSource("index_selected_paimon"));
    }

    void exerciseIceberg(DataSource source) throws Exception {
        try (var catalog = new HadoopCatalog(new org.apache.hadoop.conf.Configuration(),
                directory.resolve("iceberg").toUri().toString())) {
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var connector = new IcebergConnector("cat", catalog,
                    new org.apache.iceberg.hadoop.HadoopFileIO(new org.apache.hadoop.conf.Configuration()), Set.of());
            appendIceberg(table, 10L);
            var old = selected(connector, "old-iceberg");
            appendIceberg(table, 20L);
            var current = selected(connector, "new-iceberg");
            exercise(source, connector, "iceberg", old, current);
        }
    }

    void exercisePaimon(DataSource source) throws Exception {
        var options = new Options();
        String warehouse = directory.resolve("paimon").toUri().toString();
        options.setString("warehouse", warehouse);
        var tableId = Identifier.create("db", "items");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(tableId, org.apache.paimon.schema.Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("compaction.min.file-num", "50").build(), false);
            var connector = new PaimonConnectorFactory().create("cat", Map.of("warehouse", warehouse,
                    "temp-dir", directory.resolve("spill").toString()), Optional::empty);
            appendPaimon(catalog.getTable(tableId), 10L);
            var old = selected(connector, "old-paimon");
            appendPaimon(catalog.getTable(tableId), 20L);
            var current = selected(connector, "new-paimon");
            exercise(source, connector, "paimon", old, current);
        }
    }

    @Test
    void competingActivePublicationsAreSelectedByExactReadSnapshot() throws Exception {
        exerciseCompetingSnapshots(SharedPostgresContainer.migratedDataSource("index_competing_iceberg"));
    }

    void exerciseCompetingSnapshots(DataSource source) throws Exception {
        try (var catalog = new HadoopCatalog(new org.apache.hadoop.conf.Configuration(),
                directory.resolve("iceberg").toUri().toString())) {
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var connector = new IcebergConnector("cat", catalog,
                    new org.apache.iceberg.hadoop.HadoopFileIO(new org.apache.hadoop.conf.Configuration()), Set.of());
            var indexes = new JdbcIndexMetadataStore(source, TableWriteAuthorityFixture.create()::requireCurrent);
            GenerationAuthorityFixtures.provision(source, TENANT, "builder",
                    DeferredAuthorizationScope.raw(TABLE, Set.of("id"), TABLE));
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(source),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            try {
                appendIceberg(table, 10L);
                var old = selected(connector, "old-competing");
                createIndex(indexes, registry, source, "by_id_old");
                appendIceberg(table, 20L);
                var current = selected(connector, "current-competing");
                createIndex(indexes, registry, source, "by_id_current");
                assertThat(old.snapshot()).isNotEqualTo(current.snapshot());
                var fetcher = new IndexAwareSplitFetcher(registry, null, indexes);
                assertExactCandidate(indexes, fetcher, old, "by_id_old");
                assertExactCandidate(indexes, fetcher, current, "by_id_current");
                assertThat(fetcher.lookupIndexesForQuery(TENANT, TABLE.toString(), "id",
                        List.of(old.source()), Map.of(TABLE.toString(), Long.parseLong(current.snapshot())))).isEmpty();
                assertThat(fetcher.lookupIndexesForQuery(TENANT, TABLE.toString(), "id",
                        List.of(old.source(), current.source()), Map.of())).isEmpty();
            } finally {
                registry.shutdown();
            }
        }
    }

    private static void assertExactCandidate(JdbcIndexMetadataStore indexes, IndexAwareSplitFetcher fetcher,
                                             Selected read, String expectedName) {
        var published = indexes.findPublishedIndexCandidates(TENANT, "cat", "db", "items",
                read.snapshot(), List.of("id"));
        assertThat(published).singleElement().satisfies(candidate -> {
            assertThat(candidate.descriptor().indexName()).isEqualTo(expectedName);
            assertThat(candidate.sourceSnapshot()).isEqualTo(read.snapshot());
            assertThat(candidate.sourceId()).isEqualTo(read.source().readBinding().orElseThrow().sourceIdentity());
            assertThat(candidate.format().writerBuildId()).isEqualTo(IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER);
        });
        assertThat(fetcher.lookupIndexesForQuery(TENANT, TABLE.toString(), "id", List.of(read.source()), Map.of()))
                .containsExactly(published.get(0).descriptor());
    }

    private record Selected(SplitSourceDescriptor source, List<ConnectorSplit> splits) {
        String snapshot() { return Long.toString(source.readBinding().orElseThrow().snapshotId().orElseThrow()); }
    }

    private static Selected selected(Connector connector, String queryId) throws Exception {
        var query = new TestConnectorQuery(queryId, "builder", TENANT, Map.of());
        var session = query.session("cat", "db");
        var metadata = connector.getMetadata(session);
        metadata.beginQuery(query.authority());
        try {
            var binding = metadata.bindRead(session, metadata.getPhysicalTableHandle(session, RELATION));
            var source = new SplitSourceDescriptor("cat", "db", "items", Constraint.EMPTY,
                    List.of("id"), Optional.of(binding));
            List<ConnectorSplit> splits = new ArrayList<>();
            var planned = connector.getSplitManager().getBoundSplits(ConnectorTransactionHandle.empty(),
                    session, metadata, binding, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
            try {
                while (!planned.isFinished()) splits.addAll(planned.getNextBatch(100));
            } finally {
                planned.close();
            }
            return new Selected(source, List.copyOf(splits));
        } finally {
            query.seal();
            metadata.cleanupQuery(query.authority());
            query.retire();
        }
    }

    private void exercise(DataSource dataSource, Connector connector, String type,
                          Selected old, Selected current) throws Exception {
        assertThat(old.splits()).hasSize(1);
        assertThat(current.splits()).hasSize(2);
        assertThat(current.splits().stream().flatMap(split -> split.dataFilePaths().stream()).toList())
                .containsAll(old.splits().get(0).dataFilePaths());
        assertThat(old.snapshot()).isNotEqualTo(current.snapshot());
        for (Selected selected : List.of(old, current)) {
            assertThat(selected.splits()).allSatisfy(split -> {
                var typed = CanonicalConnectorSplit.from(split);
                assertThat(typed.getSourceId()).isEqualTo(TABLE.toString());
                assertThat(typed.getSourceSnapshot()).isEqualTo(selected.snapshot());
            });
        }
        var indexes = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.of("id"), TABLE));
        var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(dataSource),
                descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
        registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, type, CatalogState.ACTIVE,
                Map.of(), "", Set.of(TENANT)));
        try {
            createIndex(indexes, registry, dataSource);
            var index = indexes.findReadyIndexesForColumns(TENANT, "cat", "db", "items", List.of("id"), false).get(0);
            var active = indexes.findActiveIndexGeneration(index.indexId()).orElseThrow();
            assertThat(active.sourceSnapshot()).isEqualTo(current.snapshot());
            assertThat(active.sourceId()).isEqualTo(current.source().readBinding().orElseThrow().sourceIdentity());
            String identity = active.sourceId();
            String dataFile = current.splits().get(0).dataFilePaths().get(0);
            var selection = new org.pangrova.persistence.indexing.api.metadata.IndexFileSelection(
                    active.generation(), current.snapshot(), identity);
            assertThat(indexes.batchGetIndexArtifacts(Map.of(index.indexId(), selection), List.of(dataFile)))
                    .containsKey(index.indexId());
            var wrong = new org.pangrova.persistence.indexing.api.metadata.IndexFileSelection(
                    active.generation(), current.snapshot(), "other-source");
            assertThat(indexes.batchGetIndexArtifacts(Map.of(index.indexId(), wrong), List.of(dataFile))).isEmpty();
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    new org.pangrova.persistence.indexing.api.metadata.IndexFileSelection(
                            active.generation(), current.snapshot(), ""))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(active.format().writerBuildId()).isEqualTo(IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER);
            // A cached same-name statistic from an older schema declaration does not
            // carry stable field provenance. This fixture deliberately supplies such
            // incompatible bounds for the file containing the actual matching value.
            String presentFile = old.splits().get(0).dataFilePaths().get(0);
            indexes.batchInsertFileStatistics(TENANT, "cat", "db", "items", List.of(
                    new org.pangrova.connector.api.index.statistics.DataFileStatistics(presentFile,
                            current.snapshot(), 1, 1, List.of(
                                    new org.pangrova.connector.api.index.statistics.FileColumnStatistics(
                                            "id", 999L, 999L, 0, 1, 1, 1)))));
            try (var filter = new IndexSplitFilter(indexes, new IndexEvalConfig(null, 10000, 0))) {
                var fetcher = new IndexAwareSplitFetcher(registry, filter, indexes);
                verifyExactSelection(fetcher, old, current, indexes.getIndexFileMappings(index.indexId()));
            }
        } finally {
            registry.shutdown();
        }
    }

    private void createIndex(JdbcIndexMetadataStore indexes, CatalogRegistry registry, DataSource dataSource) {
        createIndex(indexes, registry, dataSource, "by_id");
    }

    private void createIndex(JdbcIndexMetadataStore indexes, CatalogRegistry registry, DataSource dataSource,
                             String indexName) {
        var resolver = new ConnectorAccessorResolver(registry);
        var providers = new IndexEngineRegistry(List.of(new BloomFilterStrategyProvider()));
        var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()));
        var config = new IndexingConfig(directory.resolve("indexes").toUri().toString(), false, null, null);
        try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers, new IndexStorageManager(),
                serializer, new JdbcIndexBuildClaimRepository(dataSource), new MetadataBackedGenerationChecker(indexes),
                new DeferredSnapshotPinProvider(indexes, null, resolver), null), null);
                var ddl = new IndexDdlExecutor(new IndexDdlContext(indexes,
                        new IndexBuildServices(builds, null), registry, resolver), null, null)) {
            ddl.executeCreateIndex(new CreateIndexStatement(indexName,
                    org.pangrova.parser.api.ast.Identifier.of("cat", "db", "items"), List.of("id"),
                    "BLOOM_FILTER", false, Map.of(), true), actor());
        }
    }

    private static void verifyExactSelection(IndexAwareSplitFetcher fetcher, Selected old, Selected current,
                                             List<org.pangrova.persistence.indexing.api.metadata.IndexFileMapping> mappings) {
        assertThat(apply(fetcher, old, old.splits(), Map.of())).isSameAs(old.splits());
        assertThat(apply(fetcher, current, old.splits(), Map.of())).isSameAs(old.splits());
        assertThat(apply(fetcher, current, current.splits(), Map.of(TABLE.toString(),
                Long.parseLong(old.snapshot())))).isSameAs(current.splits());
        var filtered = apply(fetcher, current, current.splits(), Map.of());
        assertThat(filtered).hasSize(2).allSatisfy(split -> {
            assertThat(split).isInstanceOf(IndexEvaluatedSplit.class);
            var evaluated = (IndexEvaluatedSplit) split;
            var wire = IndexEvalHintProtoCodec.withHints(CanonicalConnectorSplit.from(evaluated.unwrap()),
                    evaluated.evalResult());
            var mapping = mappings.stream().filter(file -> file.dataFilePath().equals(
                    evaluated.unwrap().dataFilePaths().get(0))).findFirst().orElseThrow();
            assertThat(IndexEvalHintProtoCodec.extractHints(wire)).singleElement().satisfies(hint -> {
                assertThat(hint.indexId()).isEqualTo(mapping.indexId());
                assertThat(hint.generation()).isEqualTo(mapping.generation());
                assertThat(hint.indexFilePath()).isEqualTo(mapping.indexFilePath());
                assertThat(hint.checksum()).isEqualTo(mapping.checksum());
                assertThat(hint.indexSizeBytes()).isEqualTo(mapping.indexSizeBytes());
            });
        });
        // An exact bound old snapshot is not interchangeable with a current table's active publication.
        assertThat(fetcher.filterSelectedSplits(SCAN, List.of(old.source(), current.source()),
                current.splits(), Map.of(), actor(), FileGranularity.WHOLE_OBJECT)).isSameAs(current.splits());
    }

    private static List<ConnectorSplit> apply(IndexAwareSplitFetcher fetcher, Selected selected,
                                             List<ConnectorSplit> splits, Map<String, Long> overrides) {
        return fetcher.filterSelectedSplits(SCAN, List.of(selected.source()), splits, overrides,
                actor(), FileGranularity.WHOLE_OBJECT);
    }

    private static QuerySession actor() {
        return new QuerySession("index-query-source", Map.of(),
                new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture());
    }

    private static void appendPaimon(org.apache.paimon.table.Table table, long value) throws Exception {
        var write = table.newBatchWriteBuilder();
        try (var writer = write.newWrite(); var commit = write.newCommit()) {
            writer.write(GenericRow.of(value));
            commit.commit(writer.prepareCommit());
        }
    }

    private static void appendIceberg(Table table, long value) throws Exception {
        String path = table.location() + "/data/" + value + ".parquet";
        try (var out = Parquet.write(table.io().newOutputFile(path))
                .schema(table.schema()).createWriterFunc(GenericParquetWriter::create).build()) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", value);
            out.add(row);
        }
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                .withRecordCount(1).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build()).commit();
    }
}
