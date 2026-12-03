package org.pangrova.planner.retrieval.vector;

import org.pangrova.indexing.api.enums.HybridSearchMode;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.planner.metadata.PlanTable;
import org.pangrova.planner.retrieval.PhysicalRetrievalIdentityRewriter;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.enums.DistanceMetric;
import org.pangrova.indexing.api.vector.RecallEstimationHint;
import org.pangrova.indexing.api.vector.VectorHybridSearchStrategy;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.retrieval.RetrievalTopKSpec;
import org.pangrova.protocol.v2.CapabilityRef;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.pangrova.planner.analysis.PlannedQuery;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.BiFunction;

/**
 * Detects ANN query patterns in Calcite logical plans and rewrites them
 * into {@link VectorSearchNode} instances.
 *
 * <p>Pattern: {@code ORDER BY distance_func(col, literal_vector) ASC LIMIT K}
 * where {@code distance_func} is one of L2_DISTANCE, COSINE_DISTANCE,
 * or INNER_PRODUCT.</p>
 *
 * <p>Calcite types ({@link LogicalSort}, {@link RexNode}) are used internally
 * but never leak into {@link VectorSearchNode}'s public fields.</p>
 *
 * <p>Stateless and thread-safe.</p>
 */
public final class VectorSearchRewriter {

    // COSINE_SIMILARITY is intentionally excluded: it returns higher values for
    // more similar vectors, so correct ANN usage is ORDER BY ... DESC LIMIT K.
    // Since this rewriter only matches ASC ordering, including COSINE_SIMILARITY
    // would produce incorrect results (returning the LEAST similar vectors).
    // Users should use COSINE_DISTANCE for ASC-based ANN queries.
    private static final Map<String, DistanceMetric> FUNCTION_TO_METRIC = Map.of(
            "L2_DISTANCE", DistanceMetric.L2,
            "COSINE_DISTANCE", DistanceMetric.COSINE,
            "INNER_PRODUCT", DistanceMetric.INNER_PRODUCT);

    private static final RecallEstimationHint RECALL_ESTIMATOR = EmpiricalRecallEstimator.defaultEstimator();

    /** Below this estimate the rewrite over-fetches K to compensate for ANN recall loss. */
    private static final double MIN_ACCEPTABLE_RECALL = 0.9;

    /** Upper bound for algorithm-specific exploration budgets (search_list_size/ef_search). */
    private static final int MAX_SEARCH_BUDGET = 100_000;

    /** IVF-PQ coarse-cluster cap accepted from index properties. */
    private static final int MAX_COARSE_CLUSTERS = 4_096;

    private VectorSearchRewriter() {}

    /**
     * Attempts to rewrite a plan root into a {@link VectorSearchNode} when it is a
     * vector search pattern (ORDER BY distance(column, vector) LIMIT K backed by a
     * VECTOR index). Detects the {@link LogicalSort} root internally so callers that
     * hold an opaque plan never name Calcite types.
     *
     * @param plan    the optimized query plan
     * @param indexLookup function: (tableName, columnName) → matching VECTOR IndexDescriptors
     * @return the rewritten node, or empty if the pattern does not match
     */
    public static Optional<VectorSearchNode> tryRewrite(
            PlannedQuery plan,
            BiFunction<String, String, List<IndexDescriptor>> indexLookup) {
        return PhysicalRetrievalIdentityRewriter.retrievalSort(plan.plan())
                .flatMap(sort -> tryRewrite(sort, indexLookup));
    }

    /**
     * Attempts to rewrite a {@link LogicalSort} into a {@link VectorSearchNode}.
     *
     * @param sortNode    the Calcite sort node (ORDER BY ... LIMIT K)
     * @param indexLookup function: (tableName, columnName) → matching VECTOR IndexDescriptors
     * @return the rewritten node, or empty if the pattern does not match
     */
    public static Optional<VectorSearchNode> tryRewrite(
            LogicalSort sortNode,
            BiFunction<String, String, List<IndexDescriptor>> indexLookup) {

        VectorCandidate candidate = parseCandidate(sortNode);
        if (candidate == null) {
            return Optional.empty();
        }

        String tableName = extractTableName(sortNode.getInput());
        List<String> preFilters = extractPreFilters(sortNode.getInput());
        if (!PhysicalRetrievalIdentityRewriter.supportedInput(sortNode.getInput())) {
            return Optional.empty();
        }
        // READY is necessary, not sufficient. Evaluate eligibility before
        // choosing; an unsupported or over-budget index must not starve an
        // actually eligible alternative. Stable ID order is deterministic,
        // not an unmeasured algorithm performance ranking.
        for (IndexDescriptor index : matchingIndexes(
                indexLookup, tableName, candidate.call.column, candidate.call.metric)) {
            var eligible = eligibleRetrieval(index, candidate, sortNode.getInput(), preFilters);
            if (eligible.isPresent()) {
                var retrieval = eligible.orElseThrow();
                return Optional.of(new VectorSearchNode(
                        tableName, candidate.call.column, candidate.call.queryVector,
                        candidate.topK, candidate.call.metric, index.indexId(),
                        retrieval.capability(), retrieval.searchBudget(), preFilters,
                        new VectorHybridSearchStrategy(HybridSearchMode.ANN_THEN_FILTER, retrieval.candidateLimit()),
                        index.generation(), "", index.lastIndexedSnapshotId(),
                        index.updatedAt() == null ? 0 : Math.max(0, index.updatedAt().toEpochMilli())));
            }
        }
        return Optional.empty(); // Ordinary exact SQL remains available.
    }

    private static Optional<EligibleRetrieval> eligibleRetrieval(
            IndexDescriptor descriptor, VectorCandidate candidate, RelNode input, List<String> preFilters) {
        var properties = descriptor.properties();
        String algorithm = properties.getOrDefault("algorithm", "HNSW");
        CapabilityRef capability;
        try {
            capability = BuiltInCapabilityCatalog.vectorRetrievalPlanRef(algorithm);
        } catch (IllegalArgumentException unsupported) {
            return Optional.empty(); // A legacy/unsupported index is optional for ordinary SQL.
        }
        if (BuiltInCapabilityIdentifiers.DISKANN_RETRIEVAL_ID.equals(capability.getCapabilityId())
                && candidate.call.metric != DistanceMetric.L2) {
            return Optional.empty();
        }
        if (!preFilters.isEmpty()) {
            if (!BuiltInCapabilityIdentifiers.DISKANN_RETRIEVAL_ID.equals(capability.getCapabilityId())
                    || !org.pangrova.planner.retrieval.FilteredRetrievalEligibility.supported(input)) {
                return Optional.empty();
            }
            capability = BuiltInCapabilityCatalog.filteredDiskAnnRetrievalPlanRef();
        }
        OptionalInt dimension = boundedProperty(properties, "dimension", 128, 1, Integer.MAX_VALUE);
        if (dimension.isEmpty() || (properties.containsKey("dimension")
                && dimension.getAsInt() != candidate.call.queryVector.length)) {
            return Optional.empty();
        }
        int candidateLimit = amplifiedCandidateLimit(candidate.topK, dimension.getAsInt(), algorithm, preFilters);
        if (candidateLimit > RetrievalTopKSpec.MAX_CANDIDATE_ROWS) {
            return Optional.empty(); // Never silently reduce the requested work or inflate an explicit budget.
        }
        OptionalInt budget = searchBudget(descriptor, capability, candidateLimit);
        if (budget.isEmpty()) {
            return Optional.empty(); // Keep the ordinary exact plan when the optional artifact cannot serve K.
        }
        return Optional.of(new EligibleRetrieval(capability, budget.getAsInt(), candidateLimit));
    }

    private static int amplifiedCandidateLimit(int topK, int dimension, String algorithm, List<String> preFilters) {
        if (preFilters.isEmpty()) {
            double estimatedRecall = RECALL_ESTIMATOR.estimateRecall(topK, dimension, algorithm, 0);
            if (estimatedRecall < MIN_ACCEPTABLE_RECALL) {
                return (int) Math.ceil(topK * (1.0 / estimatedRecall));
            }
        }
        return topK;
    }

    private record EligibleRetrieval(CapabilityRef capability, int searchBudget, int candidateLimit) {}

    private static OptionalInt searchBudget(
            IndexDescriptor descriptor, CapabilityRef retrievalCapability, int effectiveK) {
        Map<String, String> properties = descriptor.properties();
        int dynamic = (int) Math.min(
                (long) MAX_SEARCH_BUDGET, Math.max(64L, Math.multiplyExact((long) effectiveK, 4L)));
        String capabilityId = retrievalCapability.getCapabilityId();
        if (BuiltInCapabilityIdentifiers.HNSW_RETRIEVAL_ID.equals(capabilityId)) {
            return boundedProperty(
                    properties, "ef_search", dynamic, effectiveK, MAX_SEARCH_BUDGET);
        }
        if (BuiltInCapabilityIdentifiers.IVF_PQ_RETRIEVAL_ID.equals(capabilityId)) {
            OptionalInt clusters = boundedProperty(
                    properties, "coarse_clusters", 64, 1, MAX_COARSE_CLUSTERS);
            if (clusters.isEmpty()) {
                return OptionalInt.empty();
            }
            return boundedProperty(
                    properties, "nprobes", Math.min(8, clusters.getAsInt()), 1, clusters.getAsInt());
        }
        if (BuiltInCapabilityIdentifiers.DISKANN_RETRIEVAL_ID.equals(capabilityId)
                || BuiltInCapabilityIdentifiers.FILTERED_DISKANN_RETRIEVAL_ID.equals(capabilityId)) {
            return boundedProperty(
                    properties, "search_list_size", dynamic, effectiveK, MAX_SEARCH_BUDGET);
        }
        throw new IllegalArgumentException(
                "Unsupported Native vector retrieval capability: " + capabilityId);
    }

    private static OptionalInt boundedProperty(
            Map<String, String> properties, String key,
            int defaultValue, int minimum, int maximum) {
        final int value;
        try {
            value = Integer.parseInt(properties.getOrDefault(key, Integer.toString(defaultValue)));
        } catch (NumberFormatException failure) {
            return OptionalInt.empty();
        }
        return value >= minimum && value <= maximum ? OptionalInt.of(value) : OptionalInt.empty();
    }

    /**
     * Validates sort-key, topK, sort expression, and distance call preconditions.
     * Returns null if any guard fails.
     */
    private static VectorCandidate parseCandidate(LogicalSort sortNode) {
        if (!hasSingleAscSortKey(sortNode)) {
            return null;
        }
        int topK = extractTopK(sortNode);
        if (topK < 1 || topK > RetrievalTopKSpec.MAX_CANDIDATE_ROWS) {
            return null;
        }
        RexNode sortKey = sortNode.getCollation().getFieldCollations().get(0).getFieldIndex() >= 0
                ? extractSortExpression(sortNode)
                : null;
        if (sortKey == null) {
            return null;
        }
        DistanceCall call = parseDistanceCall(sortKey, sortNode.getInput());
        return call != null && isFiniteAnnVector(call.queryVector) ? new VectorCandidate(topK, call) : null;
    }

    private static boolean isFiniteAnnVector(float[] values) {
        if (values.length == 0) {
            return false;
        }
        for (float value : values) {
            if (!Float.isFinite(value)) {
                return false;
            }
        }
        return true;
    }

    private record VectorCandidate(int topK, DistanceCall call) {}

    private static boolean hasSingleAscSortKey(LogicalSort sort) {
        if (sort.getCollation() == null) {
            return false;
        }
        var collations = sort.getCollation().getFieldCollations();
        if (collations.size() != 1) {
            return false;
        }
        return !collations.get(0).getDirection().isDescending();
    }

    private static int extractTopK(LogicalSort sort) {
        // Indexed retrieval and its physical binder accept only the first page.
        if (sort.offset != null && (!(sort.offset instanceof RexLiteral offset)
                || !Long.valueOf(0L).equals(offset.getValueAs(Long.class)))) {
            return -1;
        }
        if (sort.fetch == null) {
            return -1;
        }
        if (sort.fetch instanceof RexLiteral literal) {
            Long val = literal.getValueAs(Long.class);
            return val != null && val > 0 && val <= Integer.MAX_VALUE ? val.intValue() : -1;
        }
        return -1;
    }

    /**
     * Extracts the sort expression from the input's project list using the
     * sort field index. The sort node references a field ordinal in its input;
     * if the input is a Project, we resolve the underlying expression.
     */
    private static RexNode extractSortExpression(LogicalSort sort) {
        int fieldIdx = sort.getCollation().getFieldCollations().get(0).getFieldIndex();
        RelNode input = sort.getInput();
        if (input instanceof org.apache.calcite.rel.logical.LogicalProject project) {
            if (fieldIdx < project.getProjects().size()) {
                return project.getProjects().get(fieldIdx);
            }
        }
        return null;
    }

    private static DistanceCall parseDistanceCall(RexNode expr, RelNode input) {
        if (!(expr instanceof RexCall call) || call.getOperands().size() != 2) {
            return null;
        }
        DistanceMetric metric = FUNCTION_TO_METRIC.get(call.getOperator().getName().toUpperCase(Locale.ROOT));
        if (metric == null) return null;
        // Try canonical order: column, vector
        String columnName = extractColumnName(call.getOperands().get(0), input);
        float[] queryVector = extractVectorLiteral(call.getOperands().get(1));
        // Try reversed order: vector, column
        if (columnName == null || queryVector == null) {
            columnName = extractColumnName(call.getOperands().get(1), input);
            queryVector = extractVectorLiteral(call.getOperands().get(0));
        }
        if (columnName == null || queryVector == null) {
            return null;
        }
        return new DistanceCall(columnName, queryVector, metric);
    }

    /**
     * Resolves the actual column name from a {@link org.apache.calcite.rex.RexInputRef}.
     *
     * <p>{@code RexInputRef.getName()} returns synthetic names like {@code $0}, {@code $1}.
     * The real column name must be resolved from the input's row type using the field index.</p>
     */
    private static String extractColumnName(RexNode node, RelNode input) {
        if (node instanceof RexCall cast && cast.getKind() == org.apache.calcite.sql.SqlKind.CAST
                && samePhysicalArrayElement(cast.getType(), cast.getOperands().get(0).getType())) {
            return extractColumnName(cast.getOperands().get(0), input);
        }
        if (node instanceof org.apache.calcite.rex.RexInputRef ref) {
            int fieldIndex = ref.getIndex();
            // Resolve from the underlying input's row type (e.g., LogicalProject or TableScan)
            RelNode resolveFrom = input;
            if (resolveFrom instanceof org.apache.calcite.rel.logical.LogicalProject project) {
                // The RexInputRef inside the distance function refers to the Project's input
                resolveFrom = project.getInput();
            }
            var rowType = resolveFrom.getRowType();
            if (fieldIndex >= 0 && fieldIndex < rowType.getFieldCount()) {
                return rowType.getFieldList().get(fieldIndex).getName();
            }
        }
        return null;
    }

    private static float[] extractVectorLiteral(RexNode node) {
        if (node instanceof RexCall cast && cast.getKind() == org.apache.calcite.sql.SqlKind.CAST
                && floatingArray(cast.getType())) {
            return extractVectorLiteral(cast.getOperands().get(0));
        }
        if (node instanceof RexCall call && "ARRAY".equalsIgnoreCase(call.getOperator().getName())) {
            return extractFromArrayCall(call);
        }
        if (node instanceof RexLiteral literal) {
            return extractFromListLiteral(literal);
        }
        return null;
    }

    private static boolean samePhysicalArrayElement(org.apache.calcite.rel.type.RelDataType left,
            org.apache.calcite.rel.type.RelDataType right) {
        var leftElement = left.getComponentType();
        var rightElement = right.getComponentType();
        if (!floatingArray(left) || !floatingArray(right) || leftElement == null || rightElement == null) return false;
        return (leftElement.getSqlTypeName() == org.apache.calcite.sql.type.SqlTypeName.DOUBLE)
                == (rightElement.getSqlTypeName() == org.apache.calcite.sql.type.SqlTypeName.DOUBLE);
    }

    private static boolean floatingArray(org.apache.calcite.rel.type.RelDataType type) {
        if (type.getSqlTypeName() != org.apache.calcite.sql.type.SqlTypeName.ARRAY) return false;
        var component = type.getComponentType();
        if (component == null) return false;
        return switch (component.getSqlTypeName()) {
            case FLOAT, REAL, DOUBLE -> true;
            default -> false;
        };
    }

    private static float[] extractFromArrayCall(RexCall call) {
        float[] result = new float[call.getOperands().size()];
        for (int i = 0; i < result.length; i++) {
            RexNode element = call.getOperands().get(i);
            if (!(element instanceof RexLiteral literal)) {
                return null;
            }
            Number val = literal.getValueAs(Number.class);
            if (val == null) {
                return null;
            }
            result[i] = val.floatValue();
        }
        return result;
    }

    private static float[] extractFromListLiteral(RexLiteral literal) {
        List<?> list = literal.getValueAs(List.class);
        if (list == null) {
            return null;
        }
        float[] result = new float[list.size()];
        for (int i = 0; i < result.length; i++) {
            if (!(list.get(i) instanceof Number num)) {
                return null;
            }
            result[i] = num.floatValue();
        }
        return result;
    }

    private static String extractTableName(RelNode input) {
        RelNode current = input;
        while (current != null) {
            if (current instanceof org.apache.calcite.rel.logical.LogicalTableScan scan) {
                return String.join(".", PlanTable.require(scan)
                        .getQualifiedName());
            }
            if (current.getInputs().isEmpty()) {
                break;
            }
            current = current.getInput(0);
        }
        return "unknown";
    }

    private static List<String> extractPreFilters(RelNode input) {
        var filters = new java.util.ArrayList<String>();
        RelNode current = input;
        while (current != null) {
            if (current instanceof LogicalFilter filter) {
                List<RexNode> conjuncts = RelOptUtil.conjunctions(filter.getCondition());
                conjuncts.stream().map(RexNode::toString).forEach(filters::add);
            }
            if (current.getInputs().isEmpty()) {
                break;
            }
            if (current.getInputs().size() != 1) {
                break;
            }
            current = current.getInput(0);
        }
        return List.copyOf(filters);
    }

    private static List<IndexDescriptor> matchingIndexes(
            BiFunction<String, String, List<IndexDescriptor>> indexLookup,
            String tableName, String column, DistanceMetric metric) {
        List<IndexDescriptor> descriptors = indexLookup.apply(tableName, column);
        if (descriptors == null) {
            return List.of();
        }
        return descriptors.stream()
                .filter(d -> d.indexType() == IndexType.VECTOR)
                .filter(d -> d.state() == IndexState.READY)
                .filter(d -> metricMatches(d, metric))
                .sorted(java.util.Comparator.comparing(IndexDescriptor::indexId))
                .toList();
    }

    private static boolean metricMatches(IndexDescriptor descriptor, DistanceMetric metric) {
        String indexMetric = descriptor.properties().get("metric");
        return indexMetric != null && indexMetric.equalsIgnoreCase(metric.name());
    }

    private record DistanceCall(String column, float[] queryVector, DistanceMetric metric) {}
}
