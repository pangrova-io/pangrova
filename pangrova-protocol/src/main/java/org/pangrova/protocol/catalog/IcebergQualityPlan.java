package org.pangrova.protocol.catalog;

import io.substrait.proto.AggregateFunction;
import io.substrait.proto.AggregateRel;
import io.substrait.proto.ExecutionBehavior;
import io.substrait.proto.Expression;
import io.substrait.proto.FetchRel;
import io.substrait.proto.FilterRel;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;

import java.util.Comparator;
import java.util.List;

/** Rebuild the two eligible plans from their physical field and bound. Never accept a caller-supplied SQL label. */
final class IcebergQualityPlan {
    private static final RelCommon DIRECT = RelCommon.newBuilder()
            .setDirect(RelCommon.Direct.getDefaultInstance()).build();
    private static final Type.Nullability REQUIRED = Type.Nullability.NULLABILITY_REQUIRED;
    private static final Type.Nullability NULLABLE = Type.Nullability.NULLABILITY_NULLABLE;

    private IcebergQualityPlan() {}

    static void require(Plan plan, String source, int purpose, String expressionSha256) {
        if (plan.getRelationsCount() != 1 || (purpose != 1 && purpose != 2)) throw denied();
        var root = plan.getRelations(0).getRoot().getInput();
        boolean counts = purpose == 1;
        var project = root.getAggregate().getInput().getProject();
        var filter = root.getFetch().getInput().getFilter();
        var read = (counts ? project.getInput() : filter.getInput()).getRead();
        if (read.getBaseSchema().getNamesCount() != 1 || read.getNamedTable().getNamesCount() != 3
                || !String.join(".", read.getNamedTable().getNamesList()).equals(source)) throw denied();
        var field = read.getBaseSchema().getNames(0);
        if (!field.matches("[a-z_][a-z0-9_]{0,255}")) throw denied();
        Expression predicate = filter.getCondition();
        if (counts) {
            if (project.getExpressionsCount() != 1 || project.getExpressions(0).getIfThen().getIfsCount() != 1) {
                throw denied();
            }
            predicate = project.getExpressions(0).getIfThen().getIfs(0).getIf();
        }
        long minimum = bound(predicate);
        if (minimum < 0 || !Sha256Digests.sha256Hex(field + " > " + minimum).equals(expressionSha256)) {
            throw denied();
        }
        var expected = build(read.getNamedTable().getNamesList(), field, minimum, counts);
        var normalized = plan.toBuilder().clearExtensionUrns().addAllExtensionUrns(plan.getExtensionUrnsList()
                .stream().sorted(Comparator.comparingInt(SimpleExtensionURN::getExtensionUrnAnchor)).toList()).build();
        if (!expected.equals(normalized)) throw denied();
    }

    private static long bound(Expression condition) {
        var disjunction = condition.getCast().getInput().getScalarFunction();
        if (disjunction.getArgumentsCount() != 2) throw denied();
        var isNull = disjunction.getArguments(0).getValue().getScalarFunction();
        if (isNull.getArgumentsCount() != 1) throw denied();
        var comparison = isNull.getArguments(0).getValue().getScalarFunction();
        if (comparison.getArgumentsCount() != 2) throw denied();
        return comparison.getArguments(1).getValue().getLiteral().getI64();
    }

    static Plan build(List<String> table, String name, long minimum, boolean counts) {
        var scan = Rel.newBuilder().setRead(ReadRel.newBuilder().setCommon(DIRECT)
                .setBaseSchema(NamedStruct.newBuilder().addNames(name).setStruct(Type.Struct.newBuilder()
                        .setNullability(REQUIRED).addTypes(Type.newBuilder().setI64(
                                Type.I64.newBuilder().setNullability(NULLABLE)))))
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(table))).build();
        var test = function(3, NULLABLE, field(), literal(minimum));
        var failed = function(1, NULLABLE, function(2, REQUIRED, test), function(4, NULLABLE, test));
        var condition = Expression.newBuilder().setCast(Expression.Cast.newBuilder().setInput(failed)
                .setType(bool(REQUIRED)).setFailureBehavior(
                        Expression.Cast.FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION)).build();
        var root = RelRoot.newBuilder();
        if (counts) {
            root.addNames("total_rows").addNames("failed_rows").setInput(counts(scan, condition));
        } else {
            var filter = Rel.newBuilder().setFilter(FilterRel.newBuilder().setCommon(DIRECT)
                    .setInput(scan).setCondition(condition));
            root.addNames(name).setInput(Rel.newBuilder().setFetch(FetchRel.newBuilder().setCommon(DIRECT)
                    .setInput(filter).setOffsetExpr(literal(0)).setCountExpr(literal(10))));
        }
        var plan = Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .setExecutionBehavior(ExecutionBehavior.newBuilder().setVariableEvalMode(
                        ExecutionBehavior.VariableEvaluationMode.VARIABLE_EVALUATION_MODE_PER_PLAN))
                .addRelations(PlanRel.newBuilder().setRoot(root));
        urn(plan, 1, "boolean");
        urn(plan, 2, "comparison");
        if (counts) urn(plan, 3, "aggregate_generic");
        declare(plan, 1, 1, "or:");
        declare(plan, 2, 2, "is_null:");
        declare(plan, 3, 2, "gt:");
        declare(plan, 4, 1, "not:");
        if (counts) declare(plan, 5, 3, "count:");
        return plan.build();
    }

    private static Rel counts(Rel scan, Expression condition) {
        var violation = Expression.IfThen.newBuilder().addIfs(Expression.IfThen.IfClause.newBuilder()
                .setIf(condition)
                .setThen(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI32(1))))
                .setElse(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setNull(
                        Type.newBuilder().setI32(Type.I32.newBuilder().setNullability(NULLABLE)))));
        var project = Rel.newBuilder().setProject(ProjectRel.newBuilder().setInput(scan)
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addOutputMapping(1)))
                .addExpressions(Expression.newBuilder().setIfThen(violation)));
        AggregateFunction first = IcebergReadTaskContract.COUNT_ALL.toBuilder().setFunctionReference(5).build();
        var second = first.toBuilder().setArguments(0, FunctionArgument.newBuilder().setValue(field()));
        return Rel.newBuilder().setAggregate(AggregateRel.newBuilder().setCommon(DIRECT).setInput(project)
                .addGroupings(AggregateRel.Grouping.getDefaultInstance())
                .addMeasures(AggregateRel.Measure.newBuilder().setMeasure(first))
                .addMeasures(AggregateRel.Measure.newBuilder().setMeasure(second))).build();
    }

    private static void urn(Plan.Builder plan, int id, String name) {
        plan.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(id)
                .setUrn("extension:io.substrait:functions_" + name));
    }

    private static void declare(Plan.Builder plan, int id, int urn, String name) {
        plan.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(id)
                        .setExtensionUrnReference(urn).setName(name)));
    }

    private static Type bool(Type.Nullability mode) {
        return Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(mode)).build();
    }

    private static Expression field() {
        return Expression.newBuilder().setSelection(Expression.FieldReference.newBuilder()
                .setRootReference(Expression.FieldReference.RootReference.getDefaultInstance())
                .setDirectReference(Expression.ReferenceSegment.newBuilder()
                        .setStructField(Expression.ReferenceSegment.StructField.getDefaultInstance()))).build();
    }

    private static Expression literal(long value) {
        return Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(value)).build();
    }

    private static Expression function(int id, Type.Nullability mode, Expression... args) {
        var function = Expression.ScalarFunction.newBuilder().setFunctionReference(id).setOutputType(bool(mode));
        for (var arg : args) function.addArguments(FunctionArgument.newBuilder().setValue(arg));
        return Expression.newBuilder().setScalarFunction(function).build();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected an exact quality count or a bounded sample of that predicate");
    }
}
