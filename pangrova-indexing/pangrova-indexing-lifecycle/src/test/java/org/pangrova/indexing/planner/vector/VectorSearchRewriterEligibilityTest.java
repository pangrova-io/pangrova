package org.pangrova.indexing.planner.vector;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.retrieval.PhysicalRetrievalIdentityRewriter;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.retrieval.RetrievalTopKSpec;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary SQL retains its exact plan whenever a real qualified scan's optional ANN budget is ineligible. */
class VectorSearchRewriterEligibilityTest {
    private static final int MAX = RetrievalTopKSpec.MAX_CANDIDATE_ROWS;

    @Test
    void validGraphBudgetsAreUnchangedButAnExplicitInsufficientBudgetPreservesExactSql() {
        assertThat(rewrite("HNSW", Map.of("ef_search", "64"), 64, "")).hasValueSatisfying(node -> {
            assertThat(node.searchBudget()).isEqualTo(64);
            assertThat(node.hybridStrategy().effectiveK()).isEqualTo(64);
            assertThat(node.retrievalCapability()).isEqualTo(BuiltInCapabilityCatalog.hnswRetrievalPlanRef());
        });
        assertThat(rewrite("HNSW", Map.of("ef_search", "64"), 65, "")).isEmpty();
        assertThat(rewrite("HNSW", Map.of(), 65, "")).hasValueSatisfying(node ->
                assertThat(node.searchBudget()).isEqualTo(260));
        assertThat(rewrite("DISK_ANN", Map.of("search_list_size", "32"), 32, "")).hasValueSatisfying(node ->
                assertThat(node.searchBudget()).isEqualTo(32));
        assertThat(rewrite("DISK_ANN", Map.of("search_list_size", "32"), 33, "")).isEmpty();
    }

    @Test
    void exactSqlAboveTheNativeTopKLimitDoesNotEvenLookUpTheIndex() {
        var compiler = compiler();
        var compiled = compiler.compileForPolicyApplication(sql(MAX + 1, ""));
        var sort = PhysicalRetrievalIdentityRewriter.retrievalSort(compiled.plan()).orElseThrow();
        assertThat(PhysicalRetrievalIdentityRewriter.supportedInput(sort.getInput())).isTrue();
        var lookups = new AtomicInteger();
        assertThat(VectorSearchRewriter.tryRewrite(sort, (table, column) -> {
            lookups.incrementAndGet();
            return List.of(index("HNSW", Map.of()));
        })).isEmpty();
        assertThat(lookups).hasValue(0);
        // The same genuine SQL is still serialized through the ordinary relational path.
        var serialized = compiler.convertValidateAndSerializeFragment(
                compiled.plan(), compiled.preOptimizationColumnNames());
        assertThat(serialized.planBytes()).isNotEmpty();
        assertThat(serialized.retrievalTopKHints()).isEmpty();
        assertThat(rewrite("HNSW", Map.of(), MAX, "")).hasValueSatisfying(node -> {
            assertThat(node.topK()).isEqualTo(MAX);
            assertThat(node.searchBudget()).isEqualTo(MAX);
        });
    }

    @Test
    void ivfAmplificationAndExplicitProbeConstraintsAreNotSilentlyReduced() {
        assertThat(rewrite("IVF_PQ", Map.of("coarse_clusters", "4", "nprobes", "4"), 10, ""))
                .hasValueSatisfying(node -> {
                    assertThat(node.searchBudget()).isEqualTo(4);
                    assertThat(node.hybridStrategy().effectiveK()).isGreaterThan(10);
                });
        assertThat(rewrite("IVF_PQ", Map.of("coarse_clusters", "4", "nprobes", "5"), 10, "")).isEmpty();
        assertThat(rewrite("IVF_PQ", Map.of(), MAX, "")).isEmpty();
    }

    @Test
    void invalidOptionalMetadataAndUnsupportedFilteredGraphLeaveOrdinarySqlAvailable() {
        assertThat(rewrite("DISK_ANN", Map.of("search_list_size", "64"), 64, " WHERE id > 0"))
                .hasValueSatisfying(node -> assertThat(node.retrievalCapability())
                        .isEqualTo(BuiltInCapabilityCatalog.filteredDiskAnnRetrievalPlanRef()));
        assertThat(rewrite("DISK_ANN", Map.of("search_list_size", "64"), 65, " WHERE id > 0")).isEmpty();
        assertThat(rewrite("HNSW", Map.of(), 10, " WHERE id > 0")).isEmpty();
        assertThat(rewrite("HNSW", Map.of("ef_search", "not-an-int"), 10, "")).isEmpty();
        assertThat(rewrite("HNSW", Map.of("ef_search", "100001"), 10, "")).isEmpty();
        assertThat(rewrite("HNSW", Map.of("dimension", "3"), 10, "")).isEmpty();
        assertThat(rewrite("HNSW", Map.of("dimension", "invalid"), 10, "")).isEmpty();
        assertThat(rewrite("unknown-legacy", Map.of(), 10, "")).isEmpty();
    }

    @Test
    void ineligibleFirstCandidatesCannotStarveAnEligibleAlternative() {
        var compiled = compiler().compileForPolicyApplication(sql(10, ""));
        var sort = PhysicalRetrievalIdentityRewriter.retrievalSort(compiled.plan()).orElseThrow();
        var unsupported = index("a-unsupported", "unknown-legacy", Map.of(), "17");
        var wrongDimension = index("b-wrong-dimension", "HNSW", Map.of("dimension", "3"), "17");
        var overBudget = index("c-over-budget", "HNSW", Map.of("ef_search", "100001"), "17");
        var good = index("d-good", "HNSW", Map.of("ef_search", "64"), "17");
        var otherGood = index("z-good", "HNSW", Map.of("ef_search", "64"), "17");
        for (var candidates : List.of(List.of(unsupported, wrongDimension, overBudget, good, otherGood),
                List.of(otherGood, overBudget, good, wrongDimension, unsupported))) {
            assertThat(VectorSearchRewriter.tryRewrite(sort, (table, column) -> candidates))
                    .hasValueSatisfying(node -> {
                        assertThat(node.indexId()).isEqualTo("d-good");
                        assertThat(node.indexSnapshot()).isEqualTo("17");
                        assertThat(node.indexGeneration()).isEqualTo(1);
                    });
        }
        assertThat(VectorSearchRewriter.tryRewrite(sort, (table, column) ->
                List.of(unsupported, wrongDimension, overBudget))).isEmpty();
    }

    private static Optional<VectorSearchNode> rewrite(
            String algorithm, Map<String, String> properties, int k, String predicate) {
        var compiled = compiler().compileForPolicyApplication(sql(k, predicate));
        var sort = PhysicalRetrievalIdentityRewriter.retrievalSort(compiled.plan()).orElseThrow();
        assertThat(PhysicalRetrievalIdentityRewriter.supportedInput(sort.getInput())).isTrue();
        String before = RelOptUtil.toString(compiled.plan());
        var result = VectorSearchRewriter.tryRewrite(sort, (table, column) -> {
            assertThat(table).endsWith("items");
            assertThat(column).isEqualTo("embedding");
            return List.of(index(algorithm, properties));
        });
        assertThat(RelOptUtil.toString(compiled.plan())).isEqualTo(before);
        return result;
    }

    private static String sql(int k, String predicate) {
        return "SELECT id, L2_DISTANCE(embedding, ARRAY[1.25, 2.5]) AS distance FROM items"
                + predicate + " ORDER BY distance ASC LIMIT " + k;
    }

    private static IndexDescriptor index(String algorithm, Map<String, String> overrides) {
        return index("idx", algorithm, overrides, null);
    }

    private static IndexDescriptor index(String id, String algorithm, Map<String, String> overrides, String snapshot) {
        var properties = new HashMap<>(Map.of("algorithm", algorithm, "metric", "L2", "dimension", "2"));
        properties.putAll(overrides);
        Instant created = Instant.parse("2026-01-01T00:00:00Z");
        return new IndexDescriptor(id, id, "catalog", "schema", "items", List.of("embedding"),
                IndexType.VECTOR, properties, IndexState.READY, null, 1, "snapshot", snapshot, created, created, "tenant");
    }

    private static SqlCompiler compiler() {
        CalciteSchema root = CalciteSchema.createRootSchema(false);
        var metadata = new ConnectorTableMetadata(new SchemaTableName("schema", "items"),
                List.of("id", "embedding"), Map.of());
        var selection = new ConnectorReadSelection(new SourceHandle(),
                new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT),
                new TableStatistics(1_000_000, 80_000_000, 2, Map.of()),
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(1), "snapshot", Optional.empty(), Optional.empty(), Optional.empty());
        root.add("items", new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT)
                        .add("embedding", factory.createArrayType(factory.createSqlType(SqlTypeName.REAL), -1))
                        .build();
            }

            @Override
            public <T> T unwrap(Class<T> type) {
                return type.isInstance(selection) ? type.cast(selection) : super.unwrap(type);
            }
        });
        return new SqlCompiler(new PangrovaPlanner(root), new SubstraitConverter(), new SubstraitPlanSerializer());
    }

    private record SourceHandle() implements ConnectorTableHandle {}
}
