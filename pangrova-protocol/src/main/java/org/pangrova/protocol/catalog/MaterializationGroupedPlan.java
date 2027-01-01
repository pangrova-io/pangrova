package org.pangrova.protocol.catalog;

import io.substrait.proto.AggregateFunction;
import io.substrait.proto.Expression;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.Type;
import org.pangrova.types.enums.PangrovaType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Strict structural proof of one grouped aggregate relation: one simple
 * grouping set over direct source fields, bounded aggregate measures from the
 * declared catalog and a projection chain that exposes group keys and measured
 * values directly, restoring SQL SUM null semantics only from the exact
 * SUM0/COUNT pair emitted by the planner. Everything else is refused.
 */
final class MaterializationGroupedPlan {
    enum Kind { GROUP, COUNT_STAR, COUNT, SUM, MIN, MAX }
    record Output(String name, PangrovaType type, Kind kind, String sourceColumn) {
        Output {
            if (name == null || type == null || kind == null || sourceColumn != null && sourceColumn.isEmpty()
                    || kind != Kind.COUNT_STAR && kind != Kind.GROUP && sourceColumn == null
                    || kind == Kind.COUNT_STAR && sourceColumn != null) {
                throw new IllegalArgumentException("Invalid grouped materialization output column");
            }
        }
    }
    record Grouped(List<String> grouping, List<Output> output) {
        Grouped {
            grouping = List.copyOf(grouping);
            output = List.copyOf(output);
            if (grouping.isEmpty() || grouping.size() > 16 || output.isEmpty() || output.size() > 1024
                    || new HashSet<>(output.stream().map(Output::name).toList()).size() != output.size()) {
                throw new IllegalArgumentException("Invalid grouped materialization output schema");
            }
        }
    }
    record Parsed(NamedStruct sourceSchema, List<String> sourceFields, Grouped grouped,
                  Expression filter, Set<Integer> aggregateFunctions, NamedStruct outputSchema) {}

    private enum FieldKind { GROUP, COUNT_STAR, COUNT, SUM0, MIN, MAX }
    private record AggField(int ordinal, FieldKind kind, String sourceColumn, PangrovaType type,
                            Type protoType, int functionAnchor) {}
    private record AggLayout(List<AggField> fields, List<String> grouping, List<String> sourceFields,
                             NamedStruct sourceSchema, Expression filter, Set<Integer> aggregateFunctions) {}
    private record Out(Output output, Type protoType, Set<Integer> refs, boolean rawSum0) {}
    private record Layout(List<Out> outputs) {}

    private MaterializationGroupedPlan() {}

    static boolean containsAggregate(Rel rel) {
        if (rel.hasAggregate()) return true;
        if (rel.hasProject()) return containsAggregate(rel.getProject().getInput());
        if (rel.hasFilter()) return containsAggregate(rel.getFilter().getInput());
        if (rel.hasSet()) return rel.getSet().getInputsList().stream().anyMatch(MaterializationGroupedPlan::containsAggregate);
        return false;
    }

    static Parsed inspect(Rel relation, String source, List<String> rootNames, Map<Integer, String> functions) {
        var aggregate = parse(relation, source, functions, 0);
        if (rootNames == null || rootNames.isEmpty() || rootNames.size() > 1024
                || rootNames.stream().anyMatch(name -> name == null || name.isEmpty())
                || new HashSet<>(rootNames).size() != rootNames.size()) throw denied();
        var usedFunctions = new HashSet<>(aggregate.aggregateFunctions());
        var layout = project(relation, aggregate, functions, 0, usedFunctions);
        if (layout.outputs().size() != rootNames.size()) throw denied();
        var covered = new HashSet<Integer>();
        var outputs = new ArrayList<Output>();
        var types = new ArrayList<Type>();
        for (int index = 0; index < layout.outputs().size(); index++) {
            var out = layout.outputs().get(index);
            if (out.rawSum0()) throw denied();
            for (int ref : out.refs()) {
                if (ref < 0 || ref >= aggregate.fields().size() || !covered.add(ref)) throw denied();
            }
            String name = rootNames.get(index);
            if (out.output().kind() == Kind.GROUP && !name.equals(out.output().sourceColumn())) throw denied();
            outputs.add(new Output(name, out.output().type(), out.output().kind(), out.output().sourceColumn()));
            types.add(out.protoType());
        }
        if (covered.size() != aggregate.fields().size()) throw denied();
        var grouped = new Grouped(aggregate.grouping(), outputs);
        var outputSchema = NamedStruct.newBuilder().addAllNames(rootNames).setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addAllTypes(types)).build();
        return new Parsed(aggregate.sourceSchema(), aggregate.sourceFields(), grouped, aggregate.filter(),
                Set.copyOf(usedFunctions), outputSchema);
    }

    private static Layout project(Rel relation, AggLayout aggregate, Map<Integer, String> functions, int depth,
            Set<Integer> usedFunctions) {
        if (depth > 4) throw denied();
        if (relation.hasProject()) {
            var project = relation.getProject();
            if (project.hasAdvancedExtension() || !project.getUnknownFields().asMap().isEmpty()
                    || project.getExpressionsCount() <= 0 || project.getExpressionsCount() > 1024
                    || !project.hasInput() || !plainOrEmit(project.getCommon())) throw denied();
            var inner = project(project.getInput(), aggregate, functions, depth + 1, usedFunctions);
            var inputCount = inner.outputs().size();
            if (inputCount <= 0 || inputCount > 1024) throw denied();
            var combined = new ArrayList<>(inner.outputs());
            var expressionPositions = new ArrayList<Integer>();
            for (var expression : project.getExpressionsList()) {
                if (expression.getUnknownFields().asMap().isEmpty() == false) throw denied();
                var bounded = expression(expression, aggregate, inner, functions, usedFunctions);
                combined.add(bounded);
                expressionPositions.add(combined.size() - 1);
            }
            List<Integer> emit;
            var common = project.getCommon();
            if (common.hasEmit()) {
                emit = common.getEmit().getOutputMappingList();
                if (emit.isEmpty() || emit.size() > combined.size()
                        || new HashSet<>(emit).size() != emit.size()
                        || emit.stream().anyMatch(index -> index < 0 || index >= combined.size())) throw denied();
            } else {
                emit = java.util.stream.IntStream.range(0, combined.size()).boxed().toList();
            }
            if (!new HashSet<>(emit).containsAll(expressionPositions)) throw denied();
            return new Layout(emit.stream().map(combined::get).toList());
        }
        if (!relation.hasAggregate()) throw denied();
        // The aggregate relation itself exposes every group key and measure
        // directly. SUM0 is never exposed without its exact SQL NULL case.
        var outputs = new ArrayList<Out>();
        for (var field : aggregate.fields()) {
            if (field.kind() == FieldKind.SUM0) {
                outputs.add(new Out(new Output("", PangrovaType.BIGINT, Kind.SUM, field.sourceColumn()),
                        field.protoType(), Set.of(field.ordinal()), true));
            } else {
                outputs.add(new Out(descriptor(field), field.protoType(), Set.of(field.ordinal()), false));
            }
        }
        return new Layout(List.copyOf(outputs));
    }

    private static Out expression(Expression expression, AggLayout aggregate, Layout inner,
            Map<Integer, String> functions, Set<Integer> usedFunctions) {
        if (expression.hasSelection()) {
            int ordinal = fieldOrdinal(expression.getSelection(), inner.outputs().size());
            var previous = inner.outputs().get(ordinal);
            if (previous.rawSum0()) throw denied();
            return new Out(new Output("", previous.output().type(), previous.output().kind(),
                    previous.output().sourceColumn()), previous.protoType(), previous.refs(), false);
        }
        if (!expression.hasIfThen()) throw denied();
        return sumCompensation(expression.getIfThen(), aggregate, functions, usedFunctions);
    }

    private static Out sumCompensation(Expression.IfThen ifThen, AggLayout aggregate,
            Map<Integer, String> functions, Set<Integer> usedFunctions) {
        if (ifThen.getUnknownFields().asMap().isEmpty() == false
                || ifThen.getIfsCount() != 1 || !ifThen.hasElse()) throw denied();
        var clause = ifThen.getIfs(0);
        if (clause.getUnknownFields().asMap().isEmpty() == false || !clause.hasIf() || !clause.hasThen()) throw denied();
        var condition = clause.getIf();
        if (!condition.hasScalarFunction() || !condition.getUnknownFields().asMap().isEmpty()) throw denied();
        var call = condition.getScalarFunction();
        if (!"equal".equals(functions.get(call.getFunctionReference()))
                || call.getArgumentsCount() != 2 || call.getArgsCount() != 0
                || !validBoolType(call.getOutputType())
                || !call.toBuilder().clearFunctionReference().clearArguments().clearOutputType().build()
                        .equals(Expression.ScalarFunction.getDefaultInstance())
                || call.getArgumentsList().stream().anyMatch(arg -> !arg.hasValue()
                        || !arg.getUnknownFields().asMap().isEmpty())) throw denied();
        usedFunctions.add(call.getFunctionReference());
        var left = call.getArguments(0).getValue();
        var right = call.getArguments(1).getValue();
        Expression fieldSide;
        if (left.hasSelection() && isCastI32Zero(right)) fieldSide = left;
        else if (right.hasSelection() && isCastI32Zero(left)) fieldSide = right;
        else throw denied();
        int countOrdinal = fieldOrdinal(fieldSide.getSelection(), aggregate.fields().size());
        var countField = aggregate.fields().get(countOrdinal);
        if (countField.kind() != FieldKind.COUNT) throw denied();
        var then = clause.getThen();
        if (!then.hasLiteral() || !then.getLiteral().hasNull()
                || then.getLiteral().getUnknownFields().asMap().isEmpty() == false
                || !"i64".equals(scalarName(then.getLiteral().getNull()))
                || then.getLiteral().toBuilder().clearNull().build()
                        .equals(Expression.Literal.getDefaultInstance()) == false) throw denied();
        var elseBranch = ifThen.getElse();
        if (!elseBranch.hasSelection() || !elseBranch.getUnknownFields().asMap().isEmpty()) throw denied();
        int sumOrdinal = fieldOrdinal(elseBranch.getSelection(), aggregate.fields().size());
        var sumField = aggregate.fields().get(sumOrdinal);
        if (sumField.kind() != FieldKind.SUM0 || !sumField.sourceColumn().equals(countField.sourceColumn())) {
            throw denied();
        }
        var resultType = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
        var output = new Output("", PangrovaType.BIGINT, Kind.SUM, sumField.sourceColumn());
        return new Out(output, resultType, Set.of(countOrdinal, sumOrdinal), false);
    }

    private static boolean isCastI32Zero(Expression expression) {
        if (!expression.hasCast() || !expression.getUnknownFields().asMap().isEmpty()) return false;
        var cast = expression.getCast();
        if (!cast.getUnknownFields().asMap().isEmpty()
                || !cast.toBuilder().clearInput().clearType().clearFailureBehavior().build()
                        .equals(Expression.Cast.getDefaultInstance())
                || cast.getFailureBehavior() != Expression.Cast.FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION
                || !cast.getType().hasI64() || !cast.getType().getUnknownFields().asMap().isEmpty()
                || !cast.getType().getI64().getUnknownFields().asMap().isEmpty()
                || cast.getType().getI64().getTypeVariationReference() != 0
                || !cast.getInput().hasLiteral() || !cast.getInput().getUnknownFields().asMap().isEmpty()) return false;
        var literal = cast.getInput().getLiteral();
        return literal.hasI32() && literal.getI32() == 0
                && literal.toBuilder().clearI32().build().equals(Expression.Literal.getDefaultInstance());
    }

    private static Output descriptor(AggField field) {
        var kind = switch (field.kind()) {
            case GROUP -> Kind.GROUP;
            case COUNT_STAR -> Kind.COUNT_STAR;
            case COUNT -> Kind.COUNT;
            case MIN -> Kind.MIN;
            case MAX -> Kind.MAX;
            case SUM0 -> throw denied();
        };
        return new Output("", field.type(), kind, field.kind() == FieldKind.COUNT_STAR ? null : field.sourceColumn());
    }

    private static AggLayout parse(Rel relation, String source, Map<Integer, String> functions, int depth) {
        if (depth > 4) throw denied();
        if (relation.hasProject()) return parse(relation.getProject().getInput(), source, functions, depth + 1);
        if (!relation.hasAggregate()) throw denied();
        var aggregate = relation.getAggregate();
        if (aggregate.hasAdvancedExtension() || !aggregate.getUnknownFields().asMap().isEmpty()
                || aggregate.getGroupingsCount() != 1 || !aggregate.hasInput()
                || !plainOrEmit(aggregate.getCommon()) || aggregate.getCommon().hasEmit()
                || !aggregate.getGroupings(0).getUnknownFields().asMap().isEmpty()) throw denied();
        int groupCount = aggregate.getGroupingExpressionsCount();
        var groupingSet = aggregate.getGroupings(0);
        if (groupCount <= 0 || groupCount > 16
                || groupingSet.getExpressionReferencesCount() != groupCount) throw denied();
        for (int index = 0; index < groupCount; index++) {
            if (groupingSet.getExpressionReferences(index) != index) throw denied();
        }
        var input = aggregate.getInput();
        Expression filter = null;
        if (input.hasFilter()) {
            var top = input.getFilter();
            if (top.hasAdvancedExtension() || !top.hasCondition() || !plainOrEmit(top.getCommon())
                    || top.getCommon().hasEmit() || !top.getUnknownFields().asMap().isEmpty()) throw denied();
            filter = top.getCondition();
            input = top.getInput();
        }
        if (!input.hasRead()) throw denied();
        var read = input.getRead();
        if (read.hasFilter() || !plainOrEmit(read.getCommon()) || read.getCommon().hasEmit()) throw denied();
        ManagedReadPlan.requireNamedTable(read.toBuilder().clearFilter().build(), source);
        var schema = read.getBaseSchema();
        if (!schema.hasStruct() || schema.getNamesCount() == 0 || schema.getNamesCount() > 1024
                || schema.getNamesCount() != schema.getStruct().getTypesCount()
                || new HashSet<>(schema.getNamesList()).size() != schema.getNamesCount()) throw denied();
        var sourceFields = List.copyOf(schema.getNamesList());
        var sourceTypes = schema.getStruct().getTypesList();
        var usedSourceOrdinals = new HashSet<Integer>();
        var fields = new ArrayList<AggField>();
        var groupingNames = new ArrayList<String>();
        for (int index = 0; index < groupCount; index++) {
            var expression = aggregate.getGroupingExpressions(index);
            if (!expression.hasSelection() || !expression.getUnknownFields().asMap().isEmpty()) throw denied();
            int ordinal = fieldOrdinal(expression.getSelection(), sourceFields.size());
            if (!usedSourceOrdinals.add(ordinal)) throw denied();
            var type = scalar(sourceTypes.get(ordinal));
            if (!Set.of(PangrovaType.BOOLEAN, PangrovaType.INTEGER, PangrovaType.BIGINT,
                    PangrovaType.VARCHAR, PangrovaType.DATE).contains(type)) throw denied();
            fields.add(new AggField(fields.size(), FieldKind.GROUP, sourceFields.get(ordinal), type,
                    sourceTypes.get(ordinal), -1));
            groupingNames.add(sourceFields.get(ordinal));
        }
        var aggregateFunctions = new HashSet<Integer>();
        if (aggregate.getMeasuresCount() <= 0 || aggregate.getMeasuresCount() > 1016) throw denied();
        for (int index = 0; index < aggregate.getMeasuresCount(); index++) {
            var wrapper = aggregate.getMeasures(index);
            if (!wrapper.getUnknownFields().asMap().isEmpty() || wrapper.hasFilter()
                    || !wrapper.hasMeasure()) throw denied();
            var function = wrapper.getMeasure();
            int anchor = function.getFunctionReference();
            String name = functions.get(anchor);
            if (name == null || !aggregateFunctions.add(anchor) || !function.hasOutputType()
                    || !function.getUnknownFields().asMap().isEmpty()
                    || function.getPhase() != io.substrait.proto.AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_RESULT
                    || function.getInvocation() != AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_ALL
                    || function.getOptionsCount() != 0 || function.getSortsCount() != 0
                    || function.getArgsCount() != 0 || function.getArgumentsCount() != 1
                    || !function.getArguments(0).hasValue()
                    || !function.getArguments(0).getUnknownFields().asMap().isEmpty()) throw denied();
            var outputType = function.getOutputType();
            var outputScalar = scalar(outputType);
            var argument = function.getArguments(0).getValue();
            if (!argument.getUnknownFields().asMap().isEmpty()) throw denied();
            FieldKind kind;
            String sourceColumn = null;
            PangrovaType outputKind;
            switch (name) {
                case "count" -> {
                    outputKind = PangrovaType.BIGINT;
                    if (outputScalar != outputKind) throw denied();
                    if (isTrueLiteral(argument)) {
                        kind = FieldKind.COUNT_STAR;
                    } else {
                        if (!argument.hasSelection()) throw denied();
                        int ordinal = fieldOrdinal(argument.getSelection(), sourceFields.size());
                        requireScalar(argumentType(sourceTypes.get(ordinal)));
                        kind = FieldKind.COUNT;
                        sourceColumn = sourceFields.get(ordinal);
                    }
                }
                case "sum0" -> {
                    if (!argument.hasSelection()) throw denied();
                    int ordinal = fieldOrdinal(argument.getSelection(), sourceFields.size());
                    var argType = scalar(sourceTypes.get(ordinal));
                    if (argType != PangrovaType.BIGINT || outputScalar != PangrovaType.BIGINT) throw denied();
                    requireI64(outputType, true);
                    kind = FieldKind.SUM0;
                    sourceColumn = sourceFields.get(ordinal);
                    outputKind = PangrovaType.BIGINT;
                }
                case "min", "max" -> {
                    if (!argument.hasSelection()) throw denied();
                    int ordinal = fieldOrdinal(argument.getSelection(), sourceFields.size());
                    var argType = scalar(sourceTypes.get(ordinal));
                    requireScalar(argType);
                    if (outputScalar != argType) throw denied();
                    kind = name.equals("min") ? FieldKind.MIN : FieldKind.MAX;
                    sourceColumn = sourceFields.get(ordinal);
                    outputKind = argType;
                }
                default -> throw denied();
            }
            if (outputKind == PangrovaType.BIGINT) requireI64(outputType, name.equals("count") || name.equals("sum0"));
            fields.add(new AggField(fields.size(), kind, sourceColumn, outputKind, outputType, anchor));
        }
        return new AggLayout(List.copyOf(fields), List.copyOf(groupingNames), sourceFields, schema, filter,
                Set.copyOf(aggregateFunctions));
    }

    private static PangrovaType argumentType(Type type) {
        return scalar(type);
    }

    private static void requireScalar(PangrovaType type) {
        if (!Set.of(PangrovaType.BOOLEAN, PangrovaType.INTEGER, PangrovaType.BIGINT,
                PangrovaType.FLOAT, PangrovaType.DOUBLE, PangrovaType.VARCHAR, PangrovaType.DATE).contains(type)) {
            throw denied();
        }
    }

    private static void requireI64(Type outputType, boolean requiredOnly) {
        if (!outputType.hasI64() || !outputType.getI64().getUnknownFields().asMap().isEmpty()
                || outputType.getI64().getTypeVariationReference() != 0) throw denied();
        if (requiredOnly && outputType.getI64().getNullability() != Type.Nullability.NULLABILITY_REQUIRED) throw denied();
    }

    private static boolean isTrueLiteral(Expression expression) {
        if (!expression.hasLiteral() || !expression.getLiteral().hasBoolean()
                || !expression.getLiteral().getBoolean()) return false;
        return expression.getLiteral().toBuilder().clearBoolean().build()
                .equals(Expression.Literal.getDefaultInstance());
    }

    private static boolean plainOrEmit(RelCommon common) {
        return !common.hasHint() && !common.hasAdvancedExtension();
    }

    private static boolean validBoolType(Type type) {
        return type.hasBool() && type.getUnknownFields().asMap().isEmpty()
                && type.getBool().getUnknownFields().asMap().isEmpty()
                && type.getBool().getTypeVariationReference() == 0
                && (type.getBool().getNullability() == Type.Nullability.NULLABILITY_REQUIRED
                    || type.getBool().getNullability() == Type.Nullability.NULLABILITY_NULLABLE);
    }

    private static String scalarName(Type type) {
        if (type.hasI64()) return "i64";
        if (type.hasI32()) return "i32";
        if (type.hasBool()) return "bool";
        if (type.hasString()) return "string";
        if (type.hasDate()) return "date";
        throw denied();
    }

    private static PangrovaType scalar(Type type) {
        if (type == null || !type.getUnknownFields().asMap().isEmpty()) throw denied();
        if (type.hasBool()) return PangrovaType.BOOLEAN;
        if (type.hasI8()) return PangrovaType.TINYINT;
        if (type.hasI16()) return PangrovaType.SMALLINT;
        if (type.hasI32()) return PangrovaType.INTEGER;
        if (type.hasI64()) return PangrovaType.BIGINT;
        if (type.hasFp32()) return PangrovaType.FLOAT;
        if (type.hasFp64()) return PangrovaType.DOUBLE;
        if (type.hasString()) return PangrovaType.VARCHAR;
        if (type.hasDate()) return PangrovaType.DATE;
        if (type.hasBinary()) return PangrovaType.VARBINARY;
        if (type.hasUuid()) return PangrovaType.UUID;
        throw denied();
    }

    static boolean sameScalarSchema(NamedStruct left, NamedStruct right) {
        if (left == null || right == null || left.getNamesCount() != right.getNamesCount()
                || left.getNamesCount() != left.getStruct().getTypesCount()
                || right.getNamesCount() != right.getStruct().getTypesCount()) return false;
        for (int index = 0; index < left.getNamesCount(); index++) {
            if (!left.getNames(index).equals(right.getNames(index))) return false;
            try {
                if (scalar(left.getStruct().getTypes(index)) != scalar(right.getStruct().getTypes(index))) return false;
            } catch (IllegalArgumentException unsupported) {
                return false;
            }
        }
        return true;
    }

    private static int fieldOrdinal(Expression.FieldReference reference, int size) {
        if (!reference.hasRootReference() || !reference.hasDirectReference()
                || !reference.getDirectReference().hasStructField()) throw denied();
        var field = reference.getDirectReference().getStructField();
        if (field.hasChild() || field.getField() < 0 || field.getField() >= size) throw denied();
        return field.getField();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Changed grouped materialization aggregate plan");
    }
}
