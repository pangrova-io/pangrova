package org.pangrova.coordinator.indexing;

import org.pangrova.coordinator.testinfra.TestCatalogDeployments;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.strategy.IndexStrategyProvider;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.ScalarIndexPublication;
import org.pangrova.persistence.indexing.api.metadata.ScalarIndexReader;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.prepare.RelOptTableImpl;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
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
import org.pangrova.connector.api.index.predicate.CompositeEqual;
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
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.evaluation.IndexEvaluatedSplit;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.pruning.IndexEvalConfig;
import org.pangrova.indexing.pruning.IndexSplitFilter;
import org.pangrova.indexing.strategies.bloom.provider.BloomFilterStrategyProvider;
import org.pangrova.indexing.strategies.btree.provider.BTreeStrategyProvider;
import org.pangrova.indexing.api.data.btree.BTreeIndexData;
import org.pangrova.indexing.api.data.CompositeIndexKey;
import org.pangrova.indexing.strategy.IndexEngineRegistry;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.planner.analysis.PlanFragment;
import org.pangrova.planner.analysis.ScanPredicates;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Real SDK splits and file artifacts selected through the production scalar read contract. */
class IndexSelectedSnapshotIntegrationTest {
    private static final String TENANT = "index-query-source";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final SchemaTableName RELATION = new SchemaTableName("db", "items");
    private static final ScanPredicates SCAN = new ScanPredicates(TABLE, List.of(new EqualTo("id", 10L)));

    @TempDir Path directory;

    @Test
    void icebergExactReadAndHistoricalSharedFileDoNotSharePublishedGeneration() throws Exception {
        exerciseIceberg();
    }

    @Test
    void paimonExactReadAndHistoricalSharedFileDoNotSharePublishedGeneration() throws Exception {
        exercisePaimon();
    }

    @Test
    void largeIcebergSelectedPlanKeepsExactHintsInSplitOrder() throws Exception {
        exerciseIceberg(128);
    }

    void exerciseIceberg() throws Exception {
        exerciseIceberg(2);
    }

    private void exerciseIceberg(int totalFiles) throws Exception {
        try (var catalog = new HadoopCatalog(new org.apache.hadoop.conf.Configuration(),
                directory.resolve("iceberg").toUri().toString())) {
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var connector = new IcebergConnector("cat", catalog,
                    new org.apache.iceberg.hadoop.HadoopFileIO(new org.apache.hadoop.conf.Configuration()), Set.of());
            appendIceberg(table, 10L);
            var old = selected(connector, "old-iceberg");
            appendIcebergBatch(table, 20L, totalFiles - 1);
            var current = selected(connector, "new-iceberg");
            exercise(connector, "iceberg", old, current, totalFiles);
        }
    }

    @Test
    void largePaimonSelectedPlanKeepsExactHintsInSplitOrder() throws Exception {
        exercisePaimon(128);
    }

    void exercisePaimon() throws Exception {
        exercisePaimon(2);
    }

    private void exercisePaimon(int totalFiles) throws Exception {
        var options = new Options();
        String warehouse = directory.resolve("paimon").toUri().toString();
        options.setString("warehouse", warehouse);
        var tableId = Identifier.create("db", "items");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            boolean partitioned = totalFiles > 2;
            var schema = org.apache.paimon.schema.Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("compaction.min.file-num", "50");
            if (partitioned) schema.column("part", DataTypes.BIGINT()).partitionKeys("part");
            catalog.createTable(tableId, schema.build(), false);
            var connector = new PaimonConnectorFactory().create("cat", Map.of("warehouse", warehouse,
                    "temp-dir", directory.resolve("spill").toString()), Optional::empty);
            appendPaimonBatch(catalog.getTable(tableId), 10L, 1, partitioned);
            var old = selected(connector, "old-paimon");
            appendPaimonBatch(catalog.getTable(tableId), 20L, totalFiles - 1, partitioned);
            var current = selected(connector, "new-paimon");
            exercise(connector, "paimon", old, current, totalFiles);
        }
    }

    @Test
    void competingActivePublicationsAreSelectedByExactReadSnapshot() throws Exception {
        exerciseCompetingSnapshots();
    }

    void exerciseCompetingSnapshots() throws Exception {
        try (var catalog = new HadoopCatalog(new org.apache.hadoop.conf.Configuration(),
                directory.resolve("iceberg").toUri().toString())) {
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var connector = new IcebergConnector("cat", catalog,
                    new org.apache.iceberg.hadoop.HadoopFileIO(new org.apache.hadoop.conf.Configuration()), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new TestCatalogDeployments(),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            try {
                appendIceberg(table, 10L);
                var old = selected(connector, "old-competing");
                var previous = bloom(registry, connector, old, "by_id_old");
                appendIceberg(table, 20L);
                var current = selected(connector, "current-competing");
                var indexes = reader(previous, bloom(registry, connector, current, "by_id_current"));
                assertThat(old.snapshot()).isNotEqualTo(current.snapshot());
                var fetcher = new IndexAwareSplitFetcher(registry, null, indexes, new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator());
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

    @Test
    void completeCompositeEqualityUsesQualifiedExactPublishedArtifactOnly() throws Exception {
        exerciseComposite();
    }

    void exerciseComposite() throws Exception {
        try (var catalog = new HadoopCatalog(new org.apache.hadoop.conf.Configuration(),
                directory.resolve("composite").toUri().toString())) {
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "region", Types.StringType.get())));
            String path = table.location() + "/data/ordered.parquet";
            try (var out = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::create).build()) {
                for (List<Comparable<?>> values : List.<List<Comparable<?>>>of(List.of(10L, "east"),
                        List.of(20L, "west"), java.util.Arrays.asList(30L, null), List.of(10L, "east"))) {
                    var row = GenericRecord.create(table.schema());
                    row.setField("id", values.get(0));
                    row.setField("region", values.get(1));
                    out.add(row);
                }
            }
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                    .withRecordCount(4).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build()).commit();
            var connector = new IcebergConnector("cat", catalog,
                    new org.apache.iceberg.hadoop.HadoopFileIO(new org.apache.hadoop.conf.Configuration()), Set.of());
            var selected = selected(connector, "selected-composite", List.of("id", "region"));
            var registry = new CatalogRegistry(memoryTableStores(), new TestCatalogDeployments(),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            try {
                var strategy = new BTreeStrategyProvider();
                var serializer = serializer(strategy);
                var publication = publish(registry, connector, selected, "by_id_region", strategy,
                        List.of("id", "region"), Map.of("btree.page_size", "2", "btree.store_positions", "true"));
                var indexes = reader(publication);
                var mapping = publication.files().values().iterator().next();
                byte[] bytes = Files.readAllBytes(Path.of(mapping.indexFilePath()));
                var data = (BTreeIndexData) serializer.deserialize(bytes).orElseThrow();
                assertThat(data.leafPages().stream().flatMap(page -> page.keys().stream()).toList())
                        .containsExactly(new CompositeIndexKey(List.of(10L, "east")),
                                new CompositeIndexKey(List.of(10L, "east")),
                                new CompositeIndexKey(List.of(20L, "west")));
                var fragment = compositePredicateFragment();
                var scan = fragment.singleScanPredicates().orElseThrow();
                try (var filter = new IndexSplitFilter(indexes, new IndexEvalConfig(null, 10000, 0))) {
                    var fetcher = new IndexAwareSplitFetcher(registry, filter, indexes, new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator());
                    // The ordinary route remains disabled until the complete Native route is qualified.
                    assertNoCompositeHint(fetcher.filterSelectedSplits(scan, List.of(selected.source()), selected.splits(),
                            Map.of(), actor(), FileGranularity.WHOLE_OBJECT), selected.splits());
                    var qualified = fetcher.filterSelectedSplits(scan, List.of(selected.source()), selected.splits(),
                            Map.of(), actor(), FileGranularity.WHOLE_OBJECT, true);
                    assertThat(qualified).singleElement().isInstanceOfSatisfying(IndexEvaluatedSplit.class, evaluated -> {
                        var wire = IndexEvalHintProtoCodec.withHints(CanonicalConnectorSplit.from(evaluated.unwrap()),
                                evaluated.evalResult());
                        assertThat(IndexEvalHintProtoCodec.extractHints(wire)).singleElement().satisfies(hint -> {
                            assertThat(hint.predicate()).isEqualTo(new CompositeEqual(List.of("id", "region"),
                                    List.of(10L, "west")));
                            assertThat(hint.indexFilePath()).isEqualTo(mapping.indexFilePath());
                            assertThat(hint.generation()).isEqualTo(mapping.generation());
                            assertThat(hint.checksum()).isEqualTo(mapping.checksum());
                        });
                    });
                    var partial = new ScanPredicates(TABLE, List.of(new EqualTo("id", 10L)));
                    assertNoCompositeHint(fetcher.filterSelectedSplits(partial, List.of(selected.source()), selected.splits(),
                            Map.of(), actor(), FileGranularity.WHOLE_OBJECT, true), selected.splits());
                    assertThat(scan.predicates()).containsExactly(new EqualTo("region", "west"),
                            new EqualTo("id", 10L));
                    assertThat(fragment.singleScanPredicates()).contains(scan);
                }
            } finally {
                registry.shutdown();
            }
        }
    }

    private static PlanFragment compositePredicateFragment() {
        var types = new JavaTypeFactoryImpl();
        var rowType = types.builder().add("id", SqlTypeName.BIGINT).add("region", SqlTypeName.VARCHAR).build();
        var rex = new RexBuilder(types);
        var cluster = RelOptCluster.create(new VolcanoPlanner(), rex);
        var relation = RelOptTableImpl.create(null, rowType, List.of("cat", "db", "items"),
                Expressions.constant(null));
        var plan = LogicalFilter.create(LogicalTableScan.create(cluster, relation, List.of()),
                rex.makeCall(SqlStdOperatorTable.AND,
                        rex.makeCall(SqlStdOperatorTable.EQUALS,
                                rex.makeInputRef(rowType.getFieldList().get(1).getType(), 1),
                                rex.makeLiteral("west")),
                        rex.makeCall(SqlStdOperatorTable.EQUALS,
                                rex.makeInputRef(rowType.getFieldList().get(0).getType(), 0),
                                rex.makeBigintLiteral(BigDecimal.TEN))));
        return new PlanFragment(plan, 0, 0);
    }

    private static void assertNoCompositeHint(List<ConnectorSplit> actual, List<ConnectorSplit> original) {
        assertThat(actual).hasSameSizeAs(original);
        for (int index = 0; index < actual.size(); index++) {
            var split = actual.get(index);
            assertThat(split.dataFilePaths()).containsExactlyElementsOf(original.get(index).dataFilePaths());
            if (split instanceof IndexEvaluatedSplit evaluated) {
                assertThat(evaluated.unwrap()).isSameAs(original.get(index));
                assertThat(evaluated.evalResult().hasEvalHints()).isFalse();
            } else {
                assertThat(split).isSameAs(original.get(index));
            }
        }
    }

    private static void assertExactCandidate(ScalarIndexReader indexes, IndexAwareSplitFetcher fetcher,
                                             Selected read, String expectedName) {
        var published = indexes.findPublishedIndexCandidates(TENANT, "cat", "db", "items",
                read.snapshot(), List.of("id"));
        assertThat(published).singleElement().satisfies(candidate -> {
            assertThat(candidate.descriptor().indexName()).isEqualTo(expectedName);
            assertThat(candidate.sourceSnapshot()).isEqualTo(read.snapshot());
            assertThat(candidate.sourceId()).isEqualTo(read.source().readBinding().orElseThrow().sourceIdentity());
            assertThat(candidate.format().writerBuildId()).isEqualTo(IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER);
        });
        assertThat(fetcher.lookupIndexesForQuery(TENANT, TABLE.toString(), "id", List.of(read.source()), Map.of()))
                .containsExactly(published.get(0).descriptor());
    }

    private record Selected(SplitSourceDescriptor source, List<ConnectorSplit> splits) {
        String snapshot() { return Long.toString(source.readBinding().orElseThrow().snapshotId().orElseThrow()); }
    }

    private static Selected selected(Connector connector, String queryId) throws Exception {
        return selected(connector, queryId, List.of("id"));
    }

    private static Selected selected(Connector connector, String queryId, List<String> columns) throws Exception {
        var query = new TestConnectorQuery(queryId, "builder", TENANT, Map.of());
        var session = query.session("cat", "db");
        var metadata = connector.getMetadata(session);
        metadata.beginQuery(query.authority());
        try {
            var binding = metadata.bindRead(session, metadata.getPhysicalTableHandle(session, RELATION));
            var source = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("cat", "db", "items")), Constraint.EMPTY, columns, Optional.of(binding));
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

    private void exercise(Connector connector, String type,
                          Selected old, Selected current, int totalFiles) throws Exception {
        assertThat(old.splits()).hasSize(1);
        assertThat(current.splits()).hasSize(totalFiles);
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
        var registry = new CatalogRegistry(memoryTableStores(), new TestCatalogDeployments(),
                descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
        registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, type, CatalogState.ACTIVE,
                Map.of(), "", Set.of(TENANT)));
        try {
            var publication = bloom(registry, connector, current, "by_id");
            var indexes = reader(publication);
            var index = indexes.findIndexesByTable(TENANT, "cat", "db", "items").stream()
                    .filter(candidate -> candidate.columnNames().containsAll(List.of("id")))
                    .filter(candidate -> candidate.state() == IndexState.READY)
                    .findFirst().orElseThrow();
            var active = indexes.findActiveIndexGeneration(index.indexId()).orElseThrow();
            assertThat(active.sourceSnapshot()).isEqualTo(current.snapshot());
            assertThat(active.sourceId()).isEqualTo(current.source().readBinding().orElseThrow().sourceIdentity());
            String identity = active.sourceId();
            String dataFile = current.splits().get(0).dataFilePaths().get(0);
            var selection = new org.pangrova.persistence.indexing.api.metadata.IndexFileSelection(
                    active.generation(), current.snapshot(), identity, index.indexType());
            assertThat(indexes.batchGetIndexArtifacts(Map.of(index.indexId(), selection), List.of(dataFile)))
                    .containsKey(index.indexId());
            var wrong = new org.pangrova.persistence.indexing.api.metadata.IndexFileSelection(
                    active.generation(), current.snapshot(), "other-source", index.indexType());
            assertThat(indexes.batchGetIndexArtifacts(Map.of(index.indexId(), wrong), List.of(dataFile))).isEmpty();
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    new org.pangrova.persistence.indexing.api.metadata.IndexFileSelection(
                            active.generation(), current.snapshot(), "", index.indexType()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(active.format().writerBuildId()).isEqualTo(IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER);
            try (var filter = new IndexSplitFilter(indexes, new IndexEvalConfig(null, 10000, 8));
                    var serial = new IndexSplitFilter(indexes, new IndexEvalConfig(null, 10000, 0))) {
                var fetcher = new IndexAwareSplitFetcher(registry, filter, indexes, new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator());
                var serialFetcher = new IndexAwareSplitFetcher(registry, serial, indexes, new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator());
                verifyExactSelection(fetcher, old, current, List.copyOf(publication.files().values()));
                assertThat(canonicalHints(apply(fetcher, current, current.splits(), Map.of())))
                        .containsExactlyElementsOf(canonicalHints(
                                apply(serialFetcher, current, current.splits(), Map.of())));
                // An unsupported binary envelope is not admitted even when
                // writer, selected source and generation are unchanged.
                var original = active.format();
                var unsupported = new IndexGenerationFormat(original.formatId(), original.majorVersion() + 1,
                        original.minorVersion(), original.schemaSha256(), original.writerBuildId());
                org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        new IndexPublicationRequest(index.indexId(), identity,
                                active.scalarSourceAuthority().orElseThrow().ownerIdentity(),
                                active.generation(), current.snapshot(), active.artifactType(), unsupported,
                                totalFiles, index.updatedAt(), index.updatedAt()))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        } finally {
            registry.shutdown();
        }
    }

    private static ScalarIndexReader reader(ScalarIndexPublication... publications) {
        return new ScalarIndexReader(new ScalarIndexReader.Source() {
            @Override
            public List<ScalarIndexPublication> forTable(String tenant, String catalog, String schema, String table) {
                return List.of(publications);
            }

            @Override
            public Map<String, ScalarIndexPublication> forIndexes(Set<String> ids) {
                var rows = new java.util.HashMap<String, ScalarIndexPublication>();
                for (var row : publications) {
                    if (ids.contains(row.descriptor().indexId())) rows.put(row.descriptor().indexId(), row);
                }
                return Map.copyOf(rows);
            }
        });
    }

    private static IndexSerializer serializer(IndexStrategyProvider strategy) {
        var providers = new IndexEngineRegistry(List.of(strategy));
        return new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()), true);
    }

    private ScalarIndexPublication bloom(CatalogRegistry registry, Connector connector, Selected selected, String id)
            throws Exception {
        return publish(registry, connector, selected, id, new BloomFilterStrategyProvider(), List.of("id"), Map.of());
    }

    private ScalarIndexPublication publish(CatalogRegistry registry, Connector connector, Selected selected,
            String id, IndexStrategyProvider strategy, List<String> columns, Map<String, String> properties)
            throws Exception {
        var serializer = serializer(strategy);
        var binding = selected.source().readBinding().orElseThrow();
        var query = new TestConnectorQuery("build-" + id, "builder", TENANT, Map.of());
        var session = query.session("cat", "db");
        var metadata = connector.getMetadata(session);
        var mappings = new ArrayList<IndexFileMapping>();
        var created = Instant.now();
        var descriptor = new IndexDescriptor(id, id, "cat", "db", "items", columns, strategy.supportedType(),
                properties, IndexState.BUILDING, null, 0, selected.snapshot(), null, created, created, TENANT);
        metadata.beginQuery(query.authority());
        try {
            var resolver = new ConnectorAccessorResolver(registry).forSession(session);
            var inputs = resolver.selectedScalarFiles("cat", binding);
            try (var reader = resolver.resolveColumnValueReader("cat", binding, inputs)) {
                for (var file : inputs) {
                    try (var rows = reader.readColumns(file.filePath(), columns)) {
                        var encoded = serializer.serialize(strategy.build(rows, properties));
                        var path = directory.resolve(id + "-" + mappings.size() + ".idx");
                        Files.write(path, encoded);
                        mappings.add(new IndexFileMapping(id, file.filePath(), path.toString(), file.rowCount(),
                                encoded.length, org.pangrova.common.crypto.Sha256Digests.sha256Hex(encoded),
                                0, selected.snapshot(), mappings.size(), created, 0));
                    }
                }
            }
        } finally {
            query.seal();
            metadata.cleanupQuery(query.authority());
            query.retire();
        }
        var request = new IndexPublicationRequest(id, binding.sourceIdentity(),
                binding.physicalOwner().orElseThrow().identity(), descriptor.generation(), selected.snapshot(),
                strategy.supportedType().name(), IndexGenerationFormat.currentScalar(), mappings.size(), created, created);
        return ScalarIndexPublication.prepare(descriptor, request, mappings, 1);
    }

    private static void verifyExactSelection(IndexAwareSplitFetcher fetcher, Selected old, Selected current,
                                             List<org.pangrova.persistence.indexing.api.metadata.IndexFileMapping> mappings) {
        assertThat(apply(fetcher, old, old.splits(), Map.of())).isSameAs(old.splits());
        assertThat(apply(fetcher, current, old.splits(), Map.of())).isSameAs(old.splits());
        assertThat(apply(fetcher, current, current.splits(), Map.of(TABLE.toString(),
                Long.parseLong(old.snapshot())))).isSameAs(current.splits());
        var filtered = apply(fetcher, current, current.splits(), Map.of());
        assertThat(filtered).hasSameSizeAs(current.splits()).allSatisfy(split -> {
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

    private static List<com.google.protobuf.ByteString> canonicalHints(List<ConnectorSplit> splits) {
        return splits.stream().map(split -> {
            var evaluated = (IndexEvaluatedSplit) split;
            return IndexEvalHintProtoCodec.withHints(CanonicalConnectorSplit.from(evaluated.unwrap()),
                    evaluated.evalResult()).toByteString();
        }).toList();
    }

    private static List<ConnectorSplit> apply(IndexAwareSplitFetcher fetcher, Selected selected,
                                             List<ConnectorSplit> splits, Map<String, Long> overrides) {
        return fetcher.filterSelectedSplits(SCAN, List.of(selected.source()), splits, overrides,
                actor(), FileGranularity.WHOLE_OBJECT);
    }

    private static QuerySession actor() {
        return new QuerySession("index-query-source", Map.of(),
                new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static void appendPaimonBatch(org.apache.paimon.table.Table table, long start,
            int count, boolean partitioned) throws Exception {
        var write = table.newBatchWriteBuilder();
        try (var writer = write.newWrite(); var commit = write.newCommit()) {
            for (int n = 0; n < count; n++) {
                long value = start + n;
                writer.write(partitioned ? GenericRow.of(value, value) : GenericRow.of(value));
            }
            commit.commit(writer.prepareCommit());
        }
    }

    private static void appendIceberg(Table table, long value) throws Exception {
        appendIcebergBatch(table, value, 1);
    }

    private static void appendIcebergBatch(Table table, long start, int count) throws Exception {
        var append = table.newAppend();
        for (int n = 0; n < count; n++) {
            long value = start + n;
            String path = table.location() + "/data/" + value + ".parquet";
            try (var out = Parquet.write(table.io().newOutputFile(path))
                    .schema(table.schema()).createWriterFunc(GenericParquetWriter::create).build()) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", value);
                out.add(row);
            }
            append.appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                    .withRecordCount(1).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build());
        }
        append.commit();
    }
}
