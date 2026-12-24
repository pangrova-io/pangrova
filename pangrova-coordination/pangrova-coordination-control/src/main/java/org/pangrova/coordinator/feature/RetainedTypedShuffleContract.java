package org.pangrova.coordinator.feature;

import io.substrait.proto.Expression;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Rel;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.type.TabularVectorSchemaContract;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.ResultColumnLogicalType;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Proves only original physical VECTOR fields through direct projections, inner joins and frozen Shuffle. */
final class RetainedTypedShuffleContract {
    private RetainedTypedShuffleContract() {}

    private record Source(NamedStruct schema, Map<Integer, LogicalType> vectors,
                          org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection) {}

    private record Stage(NamedStruct schema, Map<Integer, LogicalType> vectors) {}

    static List<ResultColumnLogicalType> require(AuthorizedRelation relation) {
        try {
            var graph = relation.stageGraph();
            requireHashShape(relation, graph);
            var sources = sources(relation);
            FeatureExportStageGraph.requireAdmitted(graph, sources.keySet());
            var complete = new HashMap<Integer, Stage>();
            var consumed = new HashSet<String>();
            for (var stage : FeatureExportStageGraph.topologicalStages(graph)) {
                complete.put(stage.stageId(), verifyStage(graph, stage, sources, complete, consumed));
            }
            if (!consumed.equals(sources.keySet())) throw invalid();
            var terminal = graph.stages().stream().filter(stage -> "OUTPUT".equals(stage.taskType()))
                    .findFirst().orElseThrow();
            var result = complete.get(terminal.stageId());
            if (!terminal.outputNames().equals(relation.outputNames()) || result.vectors().isEmpty()) throw invalid();
            for (int i = 0; i < relation.outputTypeNames().size(); i++) {
                var name = relation.outputTypeNames().get(i);
                var vector = result.vectors().get(i);
                if (TrainingDatasetVectorProjection.declared(name) != (vector != null)
                        || (vector != null && !name.equals(vector.getCanonicalSql()))) throw invalid();
            }
            return terminal.resultColumnTypes();
        } catch (IOException malformed) {
            throw invalid();
        }
    }

    /** The new release token qualifies only two physical independent producers into one complete HASH consumer. */
    private static void requireHashShape(AuthorizedRelation relation, AuthorizedStageGraph graph) {
        if (relation.sources().size() != 2 || graph.stages().size() != 3 || graph.transfers().size() != 2
                || FeatureExportStageGraph.consumesGeneratedInputs(graph)) throw invalid();
        var terminal = graph.stages().stream().filter(stage -> "OUTPUT".equals(stage.taskType()))
                .findFirst().orElseThrow();
        if (!terminal.sources().isEmpty() || graph.stages().stream().anyMatch(stage ->
                !"OUTPUT".equals(stage.taskType()) && stage.sources().size() != 1)) {
            throw invalid();
        }
        var producers = new HashSet<Integer>();
        for (var edge : graph.transfers()) {
            if (edge.shuffleType() != org.pangrova.planner.enums.ShuffleType.HASH
                    || edge.downstreamStageId() != terminal.stageId() || !edge.requireComplete()
                    || !producers.add(edge.upstreamStageId())) throw invalid();
        }
    }

    private static Map<String, Source> sources(AuthorizedRelation relation) throws IOException {
        var sources = new HashMap<String, Source>();
        for (var scan : relation.sources()) {
            var selection = scan.readBinding().orElseThrow(RetainedTypedShuffleContract::invalid);
            if (selection.snapshotId().isEmpty() || selection.declaration().declarationEvidence()
                    != TableDeclarationEvidence.EXACT) {
                throw invalid();
            }
            var declared = selection.declaration().metadata();
            if (!declared.columns().equals(declared.typedColumns().stream()
                    .map(column -> column.name()).toList())) {
                throw invalid();
            }
            var compiled = NativeDatasetSchemaCompiler.compile(declared.typedColumns());
            var expected = NamedStruct.parseFrom(relation.requireSourceSchema(scan.qualifiedName()));
            if (!expected.equals(compiled.schema())) throw invalid();
            var vectors = new TreeMap<Integer, LogicalType>();
            for (int i = 0; i < compiled.columnTypes().size(); i++) {
                var type = compiled.columnTypes().get(i);
                if (TrainingDatasetVectorProjection.declared(type.getCanonicalSql())) vectors.put(i, type);
            }
            if (sources.putIfAbsent(scan.qualifiedName(),
                    new Source(expected, Map.copyOf(vectors), selection)) != null) {
                throw invalid();
            }
        }
        return Map.copyOf(sources);
    }

    private static Stage verifyStage(AuthorizedStageGraph graph, AuthorizedStageGraph.SerializedStage stage,
            Map<String, Source> sources, Map<Integer, Stage> complete, Set<String> consumed) throws IOException {
        var plan = SubstraitPlanCodec.parse(stage.serializedPlan().planBytes());
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) throw invalid();
        var root = plan.getRelations(0).getRoot();
        var layout = SubstraitRelationLayout.describeTree(root.getInput());
        var local = new HashSet<String>();
        var vectors = trace(root.getInput(), layout, graph, stage.stageId(), sources, complete, local);
        if (stage.sources().size() != local.size() || !local.equals(stage.sources().stream()
                .map(scan -> scan.qualifiedName()).collect(java.util.stream.Collectors.toSet()))) {
            throw invalid();
        }
        for (var scan : stage.sources()) {
            var source = sources.get(scan.qualifiedName());
            if (!scan.readBinding().filter(source.selection()::equals).isPresent()) throw invalid();
        }
        for (var name : local) {
            if (!consumed.add(name)) throw invalid();
        }
        var schema = SubstraitRelationLayout.rootSchema(root);
        var observed = new TreeMap<Integer, LogicalType>();
        stage.resultColumnTypes().forEach(column -> observed.put(column.getColumnIndex(), column.getLogicalType()));
        TabularVectorSchemaContract.commitment(schema, stage.resultColumnTypes());
        if (!observed.equals(vectors)) throw invalid();
        return new Stage(schema, Map.copyOf(vectors));
    }

    private static Map<Integer, LogicalType> trace(Rel node, SubstraitRelationLayout.LayoutTree tree,
            AuthorizedStageGraph graph, int stage, Map<String, Source> sources, Map<Integer, Stage> complete,
            Set<String> local) throws IOException {
        var layout = tree.layout(node);
        Map<Integer, LogicalType> direct = switch (node.getRelTypeCase()) {
            case READ -> read(node, sources, local);
            case EXTENSION_LEAF -> exchange(node, graph, stage, complete);
            case PROJECT -> {
                var input = node.getProject().getInput();
                var values = trace(input, tree, graph, stage, sources, complete, local);
                var output = new TreeMap<>(values);
                int width = tree.layout(input).outputSchema().getStruct().getTypesCount();
                for (var expression : node.getProject().getExpressionsList()) {
                    int ordinal = directOrdinal(expression);
                    var vector = values.get(ordinal);
                    if (vector != null) output.put(width, vector);
                    width++;
                }
                yield output;
            }
            case FILTER, SORT, FETCH, EXCHANGE -> trace(switch (node.getRelTypeCase()) {
                case FILTER -> node.getFilter().getInput();
                case SORT -> node.getSort().getInput();
                case FETCH -> node.getFetch().getInput();
                default -> node.getExchange().getInput();
            }, tree, graph, stage, sources, complete, local);
            case JOIN, HASH_JOIN, MERGE_JOIN -> {
                var left = switch (node.getRelTypeCase()) {
                    case JOIN -> node.getJoin().getLeft();
                    case HASH_JOIN -> node.getHashJoin().getLeft();
                    default -> node.getMergeJoin().getLeft();
                };
                var right = switch (node.getRelTypeCase()) {
                    case JOIN -> node.getJoin().getRight();
                    case HASH_JOIN -> node.getHashJoin().getRight();
                    default -> node.getMergeJoin().getRight();
                };
                String join = switch (node.getRelTypeCase()) {
                    case JOIN -> node.getJoin().getType().name();
                    case HASH_JOIN -> node.getHashJoin().getType().name();
                    default -> node.getMergeJoin().getType().name();
                };
                if (!join.equals("JOIN_TYPE_INNER")) throw invalid();
                var output = new TreeMap<>(trace(left, tree, graph, stage, sources, complete, local));
                int width = tree.layout(left).outputSchema().getStruct().getTypesCount();
                trace(right, tree, graph, stage, sources, complete, local)
                        .forEach((ordinal, vector) -> output.put(Math.addExact(width, ordinal), vector));
                yield output;
            }
            default -> throw invalid();
        };
        var result = new TreeMap<Integer, LogicalType>();
        for (int i = 0; i < layout.outputMapping().size(); i++) {
            var vector = direct.get(layout.outputMapping().get(i));
            if (vector != null) {
                if (!vector.getSubstraitType().equals(layout.outputSchema().getStruct().getTypes(i))) throw invalid();
                result.put(i, vector);
            }
        }
        return result;
    }

    private static Map<Integer, LogicalType> read(Rel node, Map<String, Source> sources, Set<String> local) {
        var read = node.getRead();
        if (!read.hasNamedTable() || read.hasProjection()) throw invalid();
        var name = String.join(".", read.getNamedTable().getNamesList());
        var source = sources.get(name);
        if (source == null || !local.add(name) || !source.schema().equals(read.getBaseSchema())) throw invalid();
        return source.vectors();
    }

    private static Map<Integer, LogicalType> exchange(Rel node, AuthorizedStageGraph graph, int stage,
            Map<Integer, Stage> complete) throws IOException {
        var envelope = node.getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class);
        if (!envelope.hasExchangeInput()) throw invalid();
        var input = envelope.getExchangeInput();
        var edge = graph.transfers().stream().filter(candidate -> candidate.exchangeId().equals(input.getExchangeId())
                && candidate.downstreamStageId() == stage && candidate.upstreamStageId() == input.getUpstreamStageId())
                .findFirst().orElseThrow(RetainedTypedShuffleContract::invalid);
        var upstream = complete.get(edge.upstreamStageId());
        if (upstream == null || !upstream.schema().getStruct().equals(input.getOutputSchema().getStruct())
                || edge.distributionKeys().stream().anyMatch(upstream.vectors()::containsKey)) {
            throw invalid();
        }
        return upstream.vectors();
    }

    private static int directOrdinal(Expression expression) {
        if (!expression.hasSelection() || !expression.getSelection().hasRootReference()
                || !expression.getSelection().hasDirectReference()
                || !expression.getSelection().getDirectReference().hasStructField()
                || expression.getSelection().getDirectReference().getStructField().hasChild()) return -1;
        return expression.getSelection().getDirectReference().getStructField().getField();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Typed Shuffle requires exact original VECTOR field ordinals and stages");
    }
}
