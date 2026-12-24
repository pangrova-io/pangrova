package org.pangrova.coordinator.query.execution.retrieval;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import com.google.protobuf.UnknownFieldSet;
import org.pangrova.indexing.api.enums.HybridSearchMode;
import org.pangrova.execution.api.enums.RetrievalMergeStrategy;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.query.execution.DispatchQueryContext;
import org.pangrova.execution.stage.intent.RetrievalMergeIntent;
import org.pangrova.planner.rerank.FullTextScoringNode;
import org.pangrova.planner.rerank.RerankerPlanNode;
import org.pangrova.planner.retrieval.vector.VectorSearchNode;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import java.util.Optional;
import org.pangrova.indexing.api.enums.DistanceMetric;
import org.pangrova.indexing.api.vector.VectorHybridSearchStrategy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetrievalIntentCollectorTest {

    private final RetrievalIntentCollector collector = new RetrievalIntentCollector(null);

    @Test
    void originalPhysicalAnnCannotConsumeAnAsynchronousGeneratedOverlay() {
        var node = new VectorSearchNode("catalog.sales.documents", "embedding", new float[]{1.0f, 0.0f},
                2, DistanceMetric.L2, "index-1", BuiltInCapabilityCatalog.hnswRetrievalPlanRef(), 4, List.of(),
                new VectorHybridSearchStrategy(HybridSearchMode.ANN_THEN_FILTER, 2), 7, "41", "41", 0);
        var deferred = selectedSources(true, generatedMetadata(org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC));
        var synchronous = selectedSources(true, generatedMetadata(org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_SYNC));
        assertThat(collector.collectRetrievalArtifactIntents(Optional.of(node), Optional.empty(), "tenant", deferred))
                .isEmpty();
        assertThat(collector.collectRetrievalArtifactIntents(Optional.of(node), Optional.empty(), "tenant", synchronous))
                .hasSize(1);
        assertThat(collector.collectRetrievalArtifactIntents(Optional.of(node), Optional.empty(), "tenant",
                selectedSources())).hasSize(1);
        var unrelated = selectedSources(true, generatedMetadata("body",
                org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC));
        assertThat(collector.collectRetrievalArtifactIntents(Optional.of(node), Optional.empty(), "tenant", unrelated))
                .hasSize(1);
        var corrupt = selectedSources(true, Map.of(
                org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.PAYLOAD_PROPERTY, "bad"));
        assertThat(collector.collectRetrievalArtifactIntents(Optional.of(node), Optional.empty(), "tenant", corrupt))
                .isEmpty();
    }

    private static Map<String, String> generatedMetadata(org.pangrova.protocol.v2.ExecutionMode executionMode) {
        return generatedMetadata("embedding", executionMode);
    }

    private static Map<String, String> generatedMetadata(String target,
            org.pangrova.protocol.v2.ExecutionMode executionMode) {
        return org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.encode(
                org.pangrova.protocol.v2.GeneratedColumnSet.newBuilder().setSchemaVersion(1)
                        .addDefinitions(org.pangrova.protocol.v2.GeneratedColumnDefinition.newBuilder()
                                .setTargetColumn(target).setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                                .setLogicalModelName("model").addSourceColumns("title").setExecutionMode(executionMode)
                                .setOutputType(org.pangrova.protocol.type.VectorLogicalType.create(768))).build());
    }

    @Test
    void bindsAllAnnMetricsToCanonicalNativeInvocation() {
        for (var capability : List.of(BuiltInCapabilityCatalog.hnswRetrievalPlanRef(),
                BuiltInCapabilityCatalog.ivfPqRetrievalPlanRef())) {
            for (DistanceMetric metric : DistanceMetric.values()) {
                VectorSearchNode node = new VectorSearchNode(
                        "catalog.sales.documents", "embedding", new float[]{1.0f, 0.0f},
                        2, metric, "index-1", capability, 4, List.of(),
                        new VectorHybridSearchStrategy(HybridSearchMode.ANN_THEN_FILTER, 2), 7,
                        "41", "41", 0);
                DispatchQueryContext context = new DispatchQueryContext(
                        Map.of(), "SELECT ...", null).withVectorSearch(node);
                var intents = collector.collectRetrievalArtifactIntents(context.vectorSearchNode(), context.rerankerPlan(), "tenant", selectedSources());
                assertThat(intents).hasSize(1);
                assertThat(intents.get(0).capability()).isEqualTo(capability);
                assertThat(intents.get(0).sourceProof().selectedIdentity()).isEqualTo("41");
                assertThat(intents.get(0).invocationOptions())
                        .filteredOn(option -> option.getName().equals("metric"))
                        .singleElement().satisfies(option ->
                                assertThat(option.getValue().getStringValue()).isEqualTo(metric.name()));
                String parameter = capability.equals(BuiltInCapabilityCatalog.hnswRetrievalPlanRef())
                        ? "ef_search" : "nprobes";
                assertThat(intents.get(0).invocationOptions())
                        .filteredOn(option -> option.getName().equals(parameter))
                        .singleElement().satisfies(option ->
                                assertThat(option.getValue().getInt64Value()).isEqualTo(4));
            }
        }
    }

    @Test
    void bindsFilteredDiskAnnWithoutChangingCapabilityWireIdentity() {
        var capability = BuiltInCapabilityCatalog.filteredDiskAnnRetrievalPlanRef().toBuilder()
                .mergeUnknownFields(UnknownFieldSet.newBuilder()
                        .addField(100, UnknownFieldSet.Field.newBuilder().addVarint(7).build())
                        .build())
                .build();
        var node = new VectorSearchNode("catalog.sales.documents", "embedding", new float[]{1.0f, 0.0f},
                2, DistanceMetric.L2, "index-1", capability, 4, List.of("category = 'science'"),
                new VectorHybridSearchStrategy(HybridSearchMode.ANN_THEN_FILTER, 2), 7, "41", "41", 0);
        var intents = collector.collectRetrievalArtifactIntents(
                Optional.of(node), Optional.empty(), "tenant", selectedSources());
        assertThat(intents).singleElement().satisfies(intent -> {
            assertThat(intent.capability().toByteArray()).isEqualTo(capability.toByteArray());
            assertThat(intent.invocationOptions())
                    .filteredOn(option -> option.getName().equals("search_list_size"))
                    .singleElement().satisfies(option -> assertThat(option.getValue().getInt64Value()).isEqualTo(4));
        });
        var ordinaryAnn = new VectorSearchNode("catalog.sales.documents", "embedding", new float[]{1.0f, 0.0f},
                2, DistanceMetric.L2, "index-1", BuiltInCapabilityCatalog.hnswRetrievalPlanRef(), 4,
                List.of("category = 'science'"), new VectorHybridSearchStrategy(HybridSearchMode.ANN_THEN_FILTER, 2),
                7, "41", "41", 0);
        assertThat(collector.collectRetrievalArtifactIntents(
                Optional.of(ordinaryAnn), Optional.empty(), "tenant", selectedSources())).isEmpty();
    }

    @Test
    void vectorWithoutUniqueExactSelectedSourceRetainsOrdinaryExactPlan() {
        var node = new VectorSearchNode("catalog.sales.documents", "embedding", new float[]{1.0f, 0.0f},
                2, DistanceMetric.L2, "index-1", BuiltInCapabilityCatalog.hnswRetrievalPlanRef(), 4, List.of(),
                new VectorHybridSearchStrategy(HybridSearchMode.ANN_THEN_FILTER, 2), 7, "41", "41", 0);
        assertThat(collector.collectRetrievalArtifactIntents(
                Optional.of(node), Optional.empty(), "tenant", List.of())).isEmpty();
        assertThat(collector.collectRetrievalArtifactIntents(
                Optional.of(node), Optional.empty(), "tenant", selectedSources(false))).isEmpty();
        var exact = selectedSources().get(0);
        assertThat(collector.collectRetrievalArtifactIntents(
                Optional.of(node), Optional.empty(), "tenant", List.of(exact, exact))).isEmpty();
        var unbound = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("catalog", "sales", "documents")), Constraint.EMPTY, List.of("embedding"), Optional.empty());
        assertThat(collector.collectRetrievalArtifactIntents(
                Optional.of(node), Optional.empty(), "tenant", List.of(unbound))).isEmpty();
    }

    private static List<SplitSourceDescriptor> selectedSources() {
        return selectedSources(true);
    }

    private static List<SplitSourceDescriptor> selectedSources(boolean withOwner) {
        return selectedSources(withOwner, Map.of());
    }

    private static List<SplitSourceDescriptor> selectedSources(boolean withOwner, Map<String, String> properties) {
        var connector = new GeneratedBuildTestConnectors.SnapshotConnector(properties, "41", () -> {});
        var metadata = connector.getMetadata(null);
        var handle = metadata.getTableHandle(null, new SchemaTableName("sales", "documents"));
        var selected = metadata.bindRead(null, handle);
        var witnessed = new org.pangrova.connector.api.metadata.table.ConnectorReadSelection(
                selected.handle(), selected.declaration(), selected.statistics(), selected.state(), selected.snapshotId(),
                selected.sourceIdentity(), selected.schemaIdentity(), selected.statisticsVersion(),
                withOwner ? Optional.of(new org.pangrova.connector.api.metadata.table.PhysicalSourceOwner("a".repeat(64)))
                        : Optional.empty());
        return List.of(new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("catalog", "sales", "documents")), Constraint.EMPTY, witnessed.declaration().metadata().columns(), Optional.of(witnessed)));
    }

    @Test
    void bindsHybridRrfSourcesToNativeMergeIntent() {
        RerankerPlanNode plan = new RerankerPlanNode(
                new RerankerPlanNode.RrfStrategy(60),
                List.of(new RerankerPlanNode.VectorSource(
                                "embedding", new float[]{1.0f}, "l2_distance"),
                        new RerankerPlanNode.FullTextSource(
                                new FullTextScoringNode(
                                        "catalog.schema.docs", "body", "lakehouse", List.of()))),
                10, "lakehouse", List.of());
        DispatchQueryContext context = new DispatchQueryContext(
                Map.of(), "SELECT ...", null).withRerankerPlan(plan);

        RetrievalMergeIntent intent = collector.collectRetrievalMergeIntent(context.vectorSearchNode(), context.rerankerPlan()).orElseThrow();

        assertThat(intent.strategy()).isEqualTo(RetrievalMergeStrategy.RRF);
        assertThat(intent.rrfK()).isEqualTo(60);
        assertThat(intent.outputLimit()).isEqualTo(10);
        assertThat(intent.sources()).extracting(RetrievalMergeIntent.Source::sourceId)
                .containsExactly("VECTOR:embedding", "FULL_TEXT:body");
        assertThat(intent.sources()).allSatisfy(source ->
                assertThat(source.candidateLimit()).isGreaterThanOrEqualTo(10));
    }

    @Test
    void rejectsAmbiguousMultiVectorBinding() {
        RerankerPlanNode plan = new RerankerPlanNode(
                new RerankerPlanNode.RrfStrategy(60),
                List.of(new RerankerPlanNode.VectorSource(
                                "vec1", new float[]{1.0f}, "l2_distance"),
                        new RerankerPlanNode.VectorSource(
                                "vec2", new float[]{2.0f}, "l2_distance")),
                10, null, List.of("vec1", "vec2"));
        DispatchQueryContext context = new DispatchQueryContext(
                Map.of(), "SELECT ...", null).withRerankerPlan(plan);

        assertThatThrownBy(() -> collector.collectRetrievalMergeIntent(context.vectorSearchNode(), context.rerankerPlan()))
                .hasMessageContaining("Multi-vector retrieval requires");
    }
}
