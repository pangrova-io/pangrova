package org.pangrova.coordinator.query.execution;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.parser.syntax.TimeTravelSqlClauses;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.indexing.IndexAwareSplitFetcher;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.VectorElementType;
import org.pangrova.persistence.indexing.api.metadata.PublishedIndexCandidate;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.planner.rerank.RerankerPlanNode;
import org.pangrova.planner.exception.RerankerValidationException;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.types.enums.PangrovaType;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DispatchContextEnricherTest {

    private static final String BM25_SQL = """
            SELECT content FROM catalog.schema.docs
            WHERE MATCH(content, 'distributed search')
            ORDER BY BM25_SCORE(content, 'distributed search') DESC
            LIMIT 10
            """;

    @Test
    void ordinaryQueriesLeaveAuthorizedSourcesForStagePreparation() {
        String sql = "SELECT content FROM catalog.schema.docs";
        var context = context(sql);
        assertThat(enricher(metadataStore(List.of())).enrichWithReranker(
                () -> { throw new AssertionError("Ordinary queries must not resolve sources during reranker analysis"); },
                context, TimeTravelSqlClauses.extract(sql).statement(), "query-ordinary", "tenant-a"))
                .isSameAs(context);
    }

    @Test
    void vectorMetadataUsesOneExactPublicationLookupWithoutRereadingGeneration() {
        String sql = "SELECT L2_DISTANCE(embedding, ARRAY[1.25, 2.5]) AS distance"
                + " FROM catalog.schema.docs ORDER BY distance ASC LIMIT 5";
        var embedding = new ConnectorTableMetadata.Column("embedding", PangrovaType.VECTOR,
                OptionalInt.of(1), new VectorType(2, VectorElementType.FLOAT));
        var compiler = vectorCompiler(embedding);
        var plan = compiler.compileToPlannedQuery(sql);
        assertThat(plan.splitSources()).singleElement().satisfies(source ->
                assertThat(source.qualifiedName().toString()).isEqualTo("catalog.schema.docs"));
        Instant publishedAt = Instant.parse("2026-09-12T00:00:00Z");
        var descriptor = new IndexDescriptor("vector-index", "vector-index", "catalog", "schema", "docs",
                List.of("embedding"), IndexType.VECTOR,
                Map.of("algorithm", "HNSW", "dimension", "2", "metric", "L2",
                        IndexDescriptor.SOURCE_SCHEMA_FINGERPRINT_PROPERTY,
                        IndexSchemaFingerprint.of(List.of("embedding"), List.of(embedding))),
                IndexState.READY, null, 7, "9", "11", publishedAt, publishedAt, "tenant-a");
        var format = BuiltInCapabilityCatalog.vectorArtifactFormat("HNSW");
        var candidate = new PublishedIndexCandidate(descriptor, "catalog.schema.docs", "11", "VECTOR_INDEX",
                new IndexGenerationFormat(format.getFormatId(), format.getMajorVersion(), format.getMinorVersion(),
                        java.util.HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()),
                        format.getWriterBuildId()));
        var lookups = new AtomicInteger();
        IndexMetadataStore store = (IndexMetadataStore) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[] {IndexMetadataStore.class},
                (proxy, method, arguments) -> {
                    assertThat(method.getName()).isEqualTo("findPublishedIndexCandidates");
                    assertThat(arguments[4]).isEqualTo("11");
                    assertThat(lookups.incrementAndGet()).isEqualTo(1);
                    return List.of(candidate);
                });
        var ctx = new DispatchQueryContext(Map.of(), sql, compiler);
        var enriched = enricher(store).enrichWithVectorSearch(plan, ctx, "query-vector", "tenant-a");
        assertThat(enriched.vectorSearchNode()).hasValueSatisfying(node -> {
            assertThat(node.indexId()).isEqualTo("vector-index");
            assertThat(node.indexGeneration()).isEqualTo(7);
            assertThat(node.indexSnapshot()).isEqualTo("11");
            assertThat(node.sourceSnapshot()).isEqualTo("11");
            assertThat(node.indexFreshnessEpochMs()).isEqualTo(publishedAt.toEpochMilli());
        });
        var conflicting = new DispatchQueryContext(Map.of("catalog.schema.docs", 9L), sql, compiler);
        assertThat(enricher(store).enrichWithVectorSearch(plan, conflicting, "query-override", "tenant-a"))
                .isSameAs(conflicting);
        assertThat(lookups).hasValue(1);
    }

    private static SqlCompiler vectorCompiler(ConnectorTableMetadata.Column embedding) {
        var columns = List.of(embedding);
        var metadata = new ConnectorTableMetadata(
                new SchemaTableName("schema", "docs"), List.of("embedding"), columns, Map.of());
        var identity = new ConnectorReadSchemaIdentity(
                new TableIdentity("TEST", "table-uuid", "file:///docs", "schema-1"),
                "test-field-namespace", columns, FieldIdStability.SELECTED_SOURCE);
        var binding = new ConnectorReadSelection(new ConnectorTableHandle() {},
                new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT),
                TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(11),
                "source-1", Optional.of(identity), Optional.empty(), Optional.of(new PhysicalSourceOwner("a".repeat(64))));
        var root = CalciteSchema.createRootSchema(false);
        root.plus().add("catalog", new AbstractSchema()).add("schema", new AbstractSchema())
                .add("docs", new AbstractTable() {
                    @Override
                    public RelDataType getRowType(RelDataTypeFactory factory) {
                        return factory.builder().add("embedding",
                                factory.createArrayType(factory.createSqlType(SqlTypeName.REAL), -1)).build();
                    }

                    @Override
                    public <T> T unwrap(Class<T> type) {
                        return type.isInstance(binding) ? type.cast(binding) : super.unwrap(type);
                    }
                });
        return new SqlCompiler(new PangrovaPlanner(root, List.of("catalog", "schema")),
                new SubstraitConverter(), new SubstraitPlanSerializer());
    }

    @Test
    void bindsReadyNativeBm25IndexAtItsPublishedSnapshot() {
        DispatchContextEnricher enricher = enricher(metadataStore(List.of(
                descriptor("standard-v1"))));

        DispatchQueryContext enriched = enricher.enrichWithReranker(
                DispatchContextEnricherTest::sources, context(BM25_SQL), TimeTravelSqlClauses.extract(BM25_SQL).statement(),
                "query-1", "tenant-a");

        RerankerPlanNode plan = enriched.rerankerPlan().orElseThrow();
        var source = (RerankerPlanNode.FullTextSource) plan.sources().get(0);
        assertThat(source.scoringNode().indexId()).isEqualTo("text-index-1");
        assertThat(source.scoringNode().indexGeneration()).isEqualTo(11);
        assertThat(source.scoringNode().indexSnapshot()).isEqualTo("11");
        assertThat(source.scoringNode().sourceSnapshot()).isEqualTo("11");
    }

    @Test
    void higherGenerationFromAnotherSnapshotCannotStarveTheExactBm25Candidate() {
        var stale = descriptor("wrong-snapshot", 99, "12", "standard-v1");
        var eligible = descriptor("exact-snapshot", 3, "11", "standard-v1");
        var enriched = enricher(metadataStore(List.of(stale, eligible))).enrichWithReranker(
                DispatchContextEnricherTest::sources, context(BM25_SQL),
                TimeTravelSqlClauses.extract(BM25_SQL).statement(), "query-eligible", "tenant-a");
        var source = (RerankerPlanNode.FullTextSource) enriched.rerankerPlan().orElseThrow().sources().get(0);
        assertThat(source.scoringNode().indexId()).isEqualTo("exact-snapshot");
        assertThat(source.scoringNode().indexGeneration()).isEqualTo(3);
        assertThat(source.scoringNode().sourceSnapshot()).isEqualTo("11");
        assertThatThrownBy(() -> enricher(metadataStore(List.of(stale))).enrichWithReranker(
                DispatchContextEnricherTest::sources, context(BM25_SQL),
                TimeTravelSqlClauses.extract(BM25_SQL).statement(), "query-stale", "tenant-a"))
                .isInstanceOf(PangrovaException.class).hasMessageContaining("READY Native BM25 index");
    }

    @Test
    void incompatiblePublishedWriterOrSourceCannotStarveQualifiedBm25() {
        var exact = published(descriptor("eligible", 2, "11", "standard-v1"));
        var wrongSource = published(descriptor("wrong-source", 99, "11", "standard-v1"));
        var wrongWriter = published(descriptor("wrong-writer", 100, "11", "standard-v1"));
        var wrongType = published(descriptor("wrong-type", 101, "11", "standard-v1"));
        var legacy = new IndexGenerationFormat(
                wrongWriter.format().formatId(), wrongWriter.format().majorVersion(),
                wrongWriter.format().minorVersion(), wrongWriter.format().schemaSha256(), "legacy-writer");
        var candidates = List.of(
                new PublishedIndexCandidate(
                        wrongSource.descriptor(), "catalog.schema.elsewhere", "11", wrongSource.artifactType(),
                        wrongSource.format()),
                new PublishedIndexCandidate(
                        wrongWriter.descriptor(), wrongWriter.sourceId(), "11", wrongWriter.artifactType(), legacy),
                new PublishedIndexCandidate(
                        wrongType.descriptor(), wrongType.sourceId(), "11", "VECTOR_INDEX", wrongType.format()),
                exact);
        var enriched = enricher(publicationStore(candidates)).enrichWithReranker(
                DispatchContextEnricherTest::sources, context(BM25_SQL),
                TimeTravelSqlClauses.extract(BM25_SQL).statement(), "query-format", "tenant-a");
        var source = (RerankerPlanNode.FullTextSource) enriched.rerankerPlan().orElseThrow().sources().get(0);
        assertThat(source.scoringNode().indexId()).isEqualTo("eligible");
        assertThat(source.scoringNode().indexGeneration()).isEqualTo(2);
    }

    @Test
    void rejectsBm25QueryWithoutCompatibleReadyIndex() {
        DispatchContextEnricher enricher = enricher(metadataStore(List.of(
                descriptor("legacy-analyzer"))));

        assertThatThrownBy(() -> enricher.enrichWithReranker(
                DispatchContextEnricherTest::sources, context(BM25_SQL), TimeTravelSqlClauses.extract(BM25_SQL).statement(),
                "query-2", "tenant-a"))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE))
                .hasMessageContaining("READY Native BM25 index");
    }

    @Test
    void propagatesMetadataFailureInsteadOfSelectingSilentFallback() {
        IndexMetadataStore store = metadataStore(List.of());
        IndexMetadataStore failing = (IndexMetadataStore) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {IndexMetadataStore.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("findPublishedIndexCandidates")) {
                        throw new IllegalStateException("metastore unavailable");
                    }
                    return method.invoke(store, arguments);
                });

        assertThatThrownBy(() -> enricher(failing).enrichWithReranker(
                DispatchContextEnricherTest::sources, context(BM25_SQL), TimeTravelSqlClauses.extract(BM25_SQL).statement(),
                "query-3", "tenant-a"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("metastore unavailable");
    }

    @Test
    void propagatesInvalidBm25SemanticsInsteadOfDroppingReranker() {
        String sql = """
                SELECT content FROM catalog.schema.docs
                ORDER BY BM25_SCORE(content, 'distributed search') DESC
                LIMIT 10
                """;

        assertThatThrownBy(() -> enricher(metadataStore(List.of(descriptor("standard-v1"))))
                .enrichWithReranker(DispatchContextEnricherTest::sources, context(sql), TimeTravelSqlClauses.extract(sql).statement(),
                        "query-4", "tenant-a"))
                .isInstanceOf(RerankerValidationException.class)
                .hasMessageContaining("positive MATCH");
    }

    private static DispatchContextEnricher enricher(IndexMetadataStore store) {
        return new DispatchContextEnricher(new IndexAwareSplitFetcher(
                null, null, store, new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator()));
    }

    private static DispatchQueryContext context(String sql) {
        return new DispatchQueryContext(Map.of(), sql, new SqlCompiler());
    }

    private static IndexDescriptor descriptor(String analyzer) {
        return descriptor("text-index-1", 11, "11", analyzer);
    }

    private static IndexDescriptor descriptor(String id, int generation, String snapshot, String analyzer) {
        Instant now = Instant.parse("2026-09-12T00:00:00Z");
        return new IndexDescriptor(
                id, id, "catalog", "schema", "docs",
                List.of("content"), IndexType.INVERTED,
                Map.of("algorithm", "BM25", "analyzer", analyzer,
                        IndexDescriptor.SOURCE_SCHEMA_FINGERPRINT_PROPERTY,
                        IndexSchemaFingerprint.of(List.of("content"), List.of(content()))),
                IndexState.READY, null, generation, snapshot, snapshot,
                now, now, "tenant-a");
    }

    private static List<SplitSourceDescriptor> sources() {
        var column = content();
        var metadata = new ConnectorTableMetadata(
                new SchemaTableName("schema", "docs"), List.of("content"), List.of(column), Map.of());
        var identity = new ConnectorReadSchemaIdentity(
                new TableIdentity("TEST", "table-uuid", "file:///docs", "schema-1"),
                "test-field-namespace", List.of(column), FieldIdStability.SELECTED_SOURCE);
        var declaration = new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT);
        var binding = new ConnectorReadSelection(
                new ConnectorTableHandle() {}, declaration, TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(11), "source-1",
                Optional.of(identity), Optional.empty(), Optional.of(new PhysicalSourceOwner("a".repeat(64))));
        return List.of(new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("catalog", "schema", "docs")), Constraint.EMPTY, List.of("content"), Optional.of(binding)));
    }

    private static ConnectorTableMetadata.Column content() {
        return new ConnectorTableMetadata.Column("content", PangrovaType.VARCHAR, OptionalInt.of(1), null);
    }

    private static PublishedIndexCandidate published(
            IndexDescriptor descriptor) {
        var format = BuiltInCapabilityCatalog.bm25ArtifactFormat();
        return new PublishedIndexCandidate(
                descriptor, "catalog.schema.docs", descriptor.lastIndexedSnapshotId(),
                org.pangrova.generation.api.constants.GenerationOutputTypeIds.TEXT_INDEX,
                new IndexGenerationFormat(format.getFormatId(),
                        format.getMajorVersion(), format.getMinorVersion(),
                        java.util.HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()),
                        format.getWriterBuildId()));
    }

    private static IndexMetadataStore metadataStore(List<IndexDescriptor> descriptors) {
        return publicationStore(descriptors.stream().map(DispatchContextEnricherTest::published).toList());
    }

    private static IndexMetadataStore publicationStore(
            List<PublishedIndexCandidate> candidates) {
        return (IndexMetadataStore) Proxy.newProxyInstance(
                DispatchContextEnricherTest.class.getClassLoader(),
                new Class<?>[] {IndexMetadataStore.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "findPublishedIndexCandidates" -> {
                        assertThat(arguments[0]).isEqualTo("tenant-a");
                        assertThat(arguments[1]).isEqualTo("catalog");
                        assertThat(arguments[2]).isEqualTo("schema");
                        assertThat(arguments[3]).isEqualTo("docs");
                        assertThat(arguments[4]).isEqualTo("11");
                        assertThat(arguments[5]).isEqualTo(List.of("content"));
                        yield candidates.stream().filter(candidate -> candidate.sourceSnapshot().equals(arguments[4]))
                                .toList();
                    }
                    case "toString" -> "IndexMetadataStoreTestDouble";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == arguments[0];
                    default -> throw new AssertionError(
                            "Unexpected IndexMetadataStore call: " + method.getName());
                });
    }
}
