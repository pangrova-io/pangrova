package org.pangrova.planner.analysis;

import io.substrait.proto.Expression;
import io.substrait.proto.Plan;
import io.substrait.proto.ProjectRel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.ai.api.enums.EmbeddingPurpose;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.planner.api.enums.AiInvocationOperation;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.api.invocation.AiInvocationPlanHint;
import org.pangrova.planner.constants.GeneratedColumnSourceEncoding;
import org.pangrova.protocol.function.declaration.FunctionBindingDeclarations;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.FunctionKind;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.security.api.authorization.SynchronousGeneratedWrite;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Compiler-owned evidence of the actual Native write input, not authorization or a successful write receipt. */
@Internal
public record GeneratedSynchronousInsertProof(WriteDeclarationSnapshot declaration, String planSha256,
                                               List<Target> targets) {
    public GeneratedSynchronousInsertProof {
        Objects.requireNonNull(declaration, "declaration");
        targets = List.copyOf(targets);
        if (!Sha256Digests.isSha256Hex(planSha256) || targets.isEmpty()) {
            throw invalid("Missing generated write-input observations");
        }
    }

    /** Converts only the original protected compiler observation into the write receipt's neutral plan. */
    public SynchronousGeneratedWrite.Plan forExecution(String executionId) {
        return new SynchronousGeneratedWrite.Plan(executionId, planSha256, targets.stream()
                .map(target -> new SynchronousGeneratedWrite.Target(target.column(), target.ordinal(),
                        target.vectorDimension(), target.logicalModelName(), target.invocationId(),
                        target.sourceOrdinals())).toList());
    }

    /** The exact managed target, ordered NEW source fields and governed wire invocation. */
    @Internal
    public record Target(String column, int ordinal, int vectorDimension,
                         String logicalModelName, String invocationId, List<Integer> sourceOrdinals) {
        public Target {
            sourceOrdinals = List.copyOf(sourceOrdinals);
            if (column.isBlank() || ordinal < 0 || vectorDimension <= 0 || logicalModelName.isBlank()
                    || invocationId.isBlank() || sourceOrdinals.isEmpty()) {
                throw invalid("Incomplete synchronous generated target observation");
            }
        }
    }

    /** Verifies the actual canonical serialized INSERT target projection and its compiler hints. */
    static Optional<GeneratedSynchronousInsertProof> observe(WriteDeclarationSnapshot declaration,
            ConnectorTableMetadata metadata, SerializedPlanFragment fragment) {
        var definitions = GeneratedColumnMetadataCodec.decode(metadata.properties());
        var synchronous = definitions.getDefinitionsList().stream()
                .filter(definition -> definition.getExecutionMode() == ExecutionMode.EXECUTION_MODE_SYNC).toList();
        if (synchronous.isEmpty()) return Optional.empty();
        if (synchronous.size() != definitions.getDefinitionsCount()) {
            throw invalid("Mixed synchronous and deferred generated INSERT requires a separate completion contract");
        }
        requireDeclaration(declaration, metadata, definitions.toByteArray());
        byte[] wire = fragment.planBytes();
        try {
            var plan = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(wire);
            var projected = new InsertProjection(plan, metadata.columns());
            var targets = synchronous.stream().map(definition -> projected.target(definition,
                    fragment.aiInvocationHints())).toList();
            if (targets.stream().map(Target::invocationId).distinct().count() != targets.size()) {
                throw invalid("Independent generated targets must have distinct original invocations");
            }
            return Optional.of(new GeneratedSynchronousInsertProof(
                    declaration, Sha256Digests.sha256Hex(wire), targets));
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Invalid canonical synchronous INSERT write input", failure);
        }
    }

    private static void requireDeclaration(WriteDeclarationSnapshot declaration,
            ConnectorTableMetadata metadata, byte[] definitions) {
        if (!declaration.hasGeneratedColumns() || !declaration.equals(WriteDeclarationSnapshot.capture(
                declaration.table(), metadata, definitions, true))) {
            throw invalid("Generated write-input proof differs from its compiled declaration");
        }
    }

    private static final class InsertProjection {
        private final Plan plan;
        private final ProjectRel project;
        private final List<String> columns;
        private final List<Integer> mapping;
        private final int inputWidth;

        private InsertProjection(Plan plan, List<String> columns) {
            this.plan = plan;
            this.columns = columns;
            if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
                throw invalid("Synchronous INSERT requires one canonical write-input root");
            }
            var root = plan.getRelations(0).getRoot();
            if (!root.getInput().hasProject() || !SubstraitRelationLayout.topLevelNames(
                    SubstraitRelationLayout.rootSchema(root)).equals(columns)) {
                throw invalid("Synchronous INSERT requires the exact complete target projection");
            }
            project = root.getInput().getProject();
            var layout = SubstraitRelationLayout.describe(root.getInput());
            mapping = layout.outputMapping();
            inputWidth = layout.expressionSchema().getStruct().getTypesCount();
        }

        private Target target(GeneratedColumnDefinition definition, List<AiInvocationPlanHint> hints) {
            int ordinal = ordinal(definition.getTargetColumn());
            var output = expression(ordinal);
            var function = requireFunction(output, "ai", "ai_embed", 4);
            if (!function.getOutputType().hasList() || !function.getOutputType().getList().getType().hasFp32()
                    || !literal(argument(function, 0)).equals(definition.getLogicalModelName())
                    || !literal(argument(function, 2)).equals(EmbeddingPurpose.DOCUMENT.name())) {
                throw invalid("Synchronous INSERT target output differs from its exact generated declaration");
            }
            String invocation = literal(argument(function, 3));
            var matching = hints.stream().filter(hint -> hint.invocationId().equals(invocation)).toList();
            if (matching.size() != 1 || !matching.get(0).equals(new AiInvocationPlanHint(invocation, "ai_embed",
                    definition.getLogicalModelName(), AiInvocationOperation.EMBEDDING, false))) {
                throw invalid("Synchronous INSERT target has no exact governed model invocation");
            }
            var sourceOrdinals = definition.getSourceColumnsList().stream().map(this::ordinal).toList();
            requireSources(argument(function, 1), sourceOrdinals);
            return new Target(columns.get(ordinal), ordinal,
                    VectorLogicalType.requireDimension(definition.getOutputType()),
                    definition.getLogicalModelName(), invocation, sourceOrdinals);
        }

        private void requireSources(Expression actual, List<Integer> sourceOrdinals) {
            var expected = new ArrayList<Expression>();
            for (int ordinal : sourceOrdinals) expected.add(expression(ordinal));
            if (expected.size() == 1) {
                if (!actual.equals(expected.get(0))) {
                    throw invalid("Synchronous INSERT NEW source differs from its row");
                }
                return;
            }
            var concat = requireFunction(actual, "string", "concat", expected.size() * 2 - 1);
            for (int i = 0; i < expected.size(); i++) {
                if (!argument(concat, i * 2).equals(expected.get(i)) || (i > 0 && !literal(argument(concat, i * 2 - 1))
                        .equals(GeneratedColumnSourceEncoding.SEPARATOR))) {
                    throw invalid("Synchronous INSERT ordered NEW sources differ from the target projection");
                }
            }
        }

        private int ordinal(String name) {
            for (int index = 0; index < columns.size(); index++) {
                if (columns.get(index).equalsIgnoreCase(name)) return index;
            }
            throw invalid("Synchronous INSERT column is absent from its exact target projection");
        }

        private Expression expression(int ordinal) {
            int direct = mapping.get(ordinal);
            return direct < inputWidth ? SubstraitRelationLayout.rootFieldReference(direct)
                    : project.getExpressions(direct - inputWidth);
        }

        private Expression.ScalarFunction requireFunction(Expression expression, String namespace,
                String name, int arguments) {
            if (!expression.hasScalarFunction()) throw invalid("Synchronous INSERT generated expression is absent");
            var function = expression.getScalarFunction();
            var references = plan.getExtensionsList().stream().filter(value -> value.hasExtensionFunction()
                    && value.getExtensionFunction().getFunctionAnchor() == function.getFunctionReference()).toList();
            if (references.size() != 1 || function.getArgumentsCount() != arguments) {
                throw invalid("Synchronous INSERT function identity or argument layout differs");
            }
            var reference = references.get(0).getExtensionFunction();
            String urn = FunctionBindingDeclarations.canonicalUrn(FunctionKind.FUNCTION_KIND_SCALAR, namespace, name);
            if (!reference.getName().equals(name + ":") || plan.getExtensionUrnsList().stream().filter(value ->
                    value.getExtensionUrnAnchor() == reference.getExtensionUrnReference()
                            && value.getUrn().equals(urn)).count() != 1) {
                throw invalid("Synchronous INSERT function differs from the declared Native binding");
            }
            return function;
        }
    }

    private static Expression argument(Expression.ScalarFunction function, int ordinal) {
        var argument = function.getArguments(ordinal);
        if (!argument.hasValue()) throw invalid("Synchronous INSERT function argument is not an expression");
        return argument.getValue();
    }

    private static String literal(Expression expression) {
        if (!expression.hasLiteral() || !expression.getLiteral().hasString()) {
            throw invalid("Synchronous INSERT requires its original literal model, invocation and purpose");
        }
        return expression.getLiteral().getString();
    }

    private static IllegalArgumentException invalid(String message) { return new IllegalArgumentException(message); }
}
