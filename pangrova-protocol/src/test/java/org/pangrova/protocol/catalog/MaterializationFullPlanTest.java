package org.pangrova.protocol.catalog;

import io.substrait.proto.AggregateRel;
import io.substrait.proto.AggregationPhase;
import io.substrait.proto.Expression;
import io.substrait.proto.FilterRel;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.Plan;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.RelCommon;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationFullPlanTest {
    private static final MaterializationFullPlan.Expected EXPECTED=new MaterializationFullPlan.Expected(List.of("id"),
            Optional.of(new MaterializationFullPlan.Comparison("price",MaterializationFullPlan.ComparisonOp.GT,20)));

    @Test void originalFilteredOutputRequiresExactExecutablePredicateAndProjection()throws Exception {
        var valid=task("gt:",0,true);
        var schema=source(PangrovaType.BIGINT);
        MaterializationFullPlan.inspect(valid).require(schema,EXPECTED);
        // Only the Native whole-roster purpose can carry a qualified projection.
        MaterializationTaskContract.nativePrefix(valid);
        assertThatThrownBy(()->MaterializationTaskContract.prefix(valid)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationTaskContract.dependencyPrefix(valid)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationFullPlan.inspect(task("gte:",0,true)).require(schema,EXPECTED))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationFullPlan.inspect(task("gt:",1,true)).require(schema,EXPECTED))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationFullPlan.inspect(valid).require(source(PangrovaType.INTEGER),EXPECTED))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationFullPlan.inspect(task("gt:",0,false)).require(schema,EXPECTED))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static ConnectorTableMetadata source(PangrovaType price){
        return new ConnectorTableMetadata(new SchemaTableName("raw","events"),List.of("id","price"),
                List.of(new ConnectorTableMetadata.Column("id",PangrovaType.BIGINT),new ConnectorTableMetadata.Column("price",price)),Map.of());
    }
    private static TaskRequest task(String function,int projected,boolean filter)throws Exception{
        var original=IcebergWriteTaskContractTest.task(1);
        var split=IcebergReadTaskContractTest.split("source-v1");
        var plan=Plan.parseFrom(original.getSubstraitPlan()).toBuilder();
        var root=plan.getRelationsBuilder(0).getRootBuilder();
        var read=root.getInput().getRead().toBuilder().clearVirtualTable();
        read.getBaseSchemaBuilder().addNames("price").getStructBuilder().addTypes(Type.newBuilder().setI64(
                Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)));
        read.getNamedTableBuilder().addAllNames(List.of("warehouse","raw","events"));
        Rel rel=Rel.newBuilder().setRead(read).build();
        if(filter){
            var comparison=Expression.newBuilder().setScalarFunction(Expression.ScalarFunction.newBuilder().setFunctionReference(1)
                    .addArguments(FunctionArgument.newBuilder().setValue(field(1)))
                    .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(20))))
                    .setOutputType(Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED))));
            rel=Rel.newBuilder().setFilter(FilterRel.newBuilder().setInput(rel).setCondition(comparison)).build();
            plan.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1).setUrn("extension:io.substrait:functions_comparison"))
                    .addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                            .setFunctionAnchor(1).setExtensionUrnReference(1).setName(function)));
        }
        root.addNames("id").setInput(Rel.newBuilder().setProject(ProjectRel.newBuilder().setInput(rel)
                .addExpressions(field(projected)).setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addOutputMapping(2)))));
        var bytes=plan.build().toByteString();
        var task=original.toBuilder().setSubstraitPlan(bytes).setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes)).addSplits(split);
        task.getResourceGrantBuilder().setObjectStoreReadBytes(1_048_576).setObjectStoreWriteBytes(1_048_576);
        task.getExecutionOptionsBuilder().getWriteBuilder().setTargetTable("warehouse.__pangrova_materializations."
                +MaterializationTaskContract.candidate(original.getAttempt().getQueryOrJobId())).getOutputBindingBuilder().getConnectorBuilder().setCatalog(split.getCatalog());
        return task.build();
    }
    private static Expression field(int ordinal){
        return Expression.newBuilder().setSelection(Expression.FieldReference.newBuilder()
                .setRootReference(Expression.FieldReference.RootReference.getDefaultInstance())
                .setDirectReference(Expression.ReferenceSegment.newBuilder().setStructField(
                        Expression.ReferenceSegment.StructField.newBuilder().setField(ordinal)))).build();
    }

    @Test void groupedAggregatePlansRequireExactTypedGroupAndMeasureCorrespondence() throws Exception {
        var source=new ConnectorTableMetadata(new SchemaTableName("raw","events"),
                List.of("region","amount"),
                List.of(new ConnectorTableMetadata.Column("region",PangrovaType.VARCHAR),
                        new ConnectorTableMetadata.Column("amount",PangrovaType.BIGINT)),Map.of());
        var expected=new MaterializationFullPlan.Expected(List.of("region","total"),
                Optional.of(new MaterializationFullPlan.Comparison("amount",MaterializationFullPlan.ComparisonOp.GT,5)),
                Optional.of(new MaterializationFullPlan.Grouped(List.of("region"),List.of(
                        new MaterializationFullPlan.OutputColumn("region",PangrovaType.VARCHAR,
                                MaterializationFullPlan.AggregateKind.GROUP,"region"),
                        new MaterializationFullPlan.OutputColumn("total",PangrovaType.BIGINT,
                                MaterializationFullPlan.AggregateKind.SUM,"amount")))));
        var valid=groupedSumTask(true);
        MaterializationFullPlan.inspect(valid).require(source,expected);
        var declaration = valid.toBuilder().clearSplits().build();
        MaterializationFullPlan.inspect(declaration).require(source, expected);
        MaterializationEmptyTaskContract.prefix(declaration);
        assertThatThrownBy(() -> MaterializationTaskContract.nativePrefix(declaration)).isInstanceOf(IllegalArgumentException.class);
        MaterializationTaskContract.nativePrefix(valid);
        // Wrong typed output, wrong aggregate semantics or missing grouped shape fails closed.
        var wrongType=new ConnectorTableMetadata(new SchemaTableName("raw","events"),
                List.of("region","amount"),
                List.of(new ConnectorTableMetadata.Column("region",PangrovaType.VARCHAR),
                        new ConnectorTableMetadata.Column("amount",PangrovaType.INTEGER)),Map.of());
        assertThatThrownBy(() -> MaterializationFullPlan.inspect(declaration).require(wrongType,expected))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationFullPlan.inspect(valid).require(wrongType,expected))
                .isInstanceOf(IllegalArgumentException.class);
        var changedOutput=new MaterializationFullPlan.Expected(expected.projection(),expected.predicate(),
                Optional.of(new MaterializationFullPlan.Grouped(List.of("region"),List.of(
                        new MaterializationFullPlan.OutputColumn("region",PangrovaType.VARCHAR,
                                MaterializationFullPlan.AggregateKind.GROUP,"region"),
                        new MaterializationFullPlan.OutputColumn("total",PangrovaType.BIGINT,
                                MaterializationFullPlan.AggregateKind.MIN,"amount")))));
        assertThatThrownBy(()->MaterializationFullPlan.inspect(valid).require(source,changedOutput))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationFullPlan.inspect(valid).require(source,
                new MaterializationFullPlan.Expected(expected.projection(),expected.predicate())))
                .isInstanceOf(IllegalArgumentException.class);
        // A raw SUM0 measure exposed without SQL NULL compensation, a foreign
        // aggregate type or an unexecuted projection mapping is refused.
        assertThatThrownBy(()->MaterializationFullPlan.inspect(groupedSumTask(false)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationFullPlan.inspect(groupedSumTampered("type")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationFullPlan.inspect(groupedSumTampered("emit")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationFullPlan.inspect(groupedSumTampered("arg")))
                .isInstanceOf(IllegalArgumentException.class);
        // COUNT has no compensation project; an Aggregate root is still exact.
        var count=groupedCountTask();
        var countExpected=new MaterializationFullPlan.Expected(List.of("region","n"),Optional.empty(),
                Optional.of(new MaterializationFullPlan.Grouped(List.of("region"),List.of(
                        new MaterializationFullPlan.OutputColumn("region",PangrovaType.VARCHAR,
                                MaterializationFullPlan.AggregateKind.GROUP,"region"),
                        new MaterializationFullPlan.OutputColumn("n",PangrovaType.BIGINT,
                                MaterializationFullPlan.AggregateKind.COUNT_STAR,null)))));
        MaterializationFullPlan.inspect(count).require(source,countExpected);
        MaterializationTaskContract.nativePrefix(count);
    }

    private static TaskRequest groupedSumTask(boolean compensated)throws Exception {
        return groupedBase(compensated,"sum",null);
    }
    private static TaskRequest groupedCountTask()throws Exception {
        return groupedBase(false,"count",null);
    }
    private static TaskRequest groupedSumTampered(String tampered)throws Exception {
        return groupedBase(true,"sum",tampered);
    }
    private static TaskRequest groupedBase(boolean compensated,String kind,String tampered)throws Exception {
        var original=IcebergWriteTaskContractTest.task(1);
        var split=IcebergReadTaskContractTest.split("source-v1");
        var names=kind.equals("sum")?List.of("region","total"):List.of("region","n");
        var plan=Plan.newBuilder();
        var schema=io.substrait.proto.NamedStruct.newBuilder().addNames("region").addNames("amount")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE))));
        var read=ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("warehouse","raw","events")));
        if(kind.equals("sum")){
            var condition=Expression.newBuilder().setScalarFunction(Expression.ScalarFunction.newBuilder()
                    .setFunctionReference(1).addArguments(FunctionArgument.newBuilder().setValue(field(1)))
                    .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder().setLiteral(
                            Expression.Literal.newBuilder().setI64(5))))
                    .setOutputType(Type.newBuilder().setBool(Type.Boolean.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_NULLABLE))));
            var filter=Rel.newBuilder().setFilter(FilterRel.newBuilder().setInput(Rel.newBuilder().setRead(read))
                    .setCondition(condition)).build();
            var aggregate=AggregateRel.newBuilder().setInput(filter)
                    .addGroupings(AggregateRel.Grouping.newBuilder().addExpressionReferences(0))
                    .addGroupingExpressions(field(0));
            aggregate.addMeasures(AggregateRel.Measure.newBuilder().setMeasure(
                    io.substrait.proto.AggregateFunction.newBuilder().setFunctionReference(2)
                            .setPhase(AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_RESULT)
                            .setInvocation(io.substrait.proto.AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_ALL)
                            .addArguments(FunctionArgument.newBuilder().setValue(field("arg".equals(tampered)?0:1)))
                            .setOutputType("type".equals(tampered)
                                    ? Type.newBuilder().setFp64(Type.FP64.newBuilder()
                                            .setNullability(Type.Nullability.NULLABILITY_REQUIRED))
                                    : Type.newBuilder().setI64(Type.I64.newBuilder()
                                            .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))));
            aggregate.addMeasures(AggregateRel.Measure.newBuilder().setMeasure(
                    io.substrait.proto.AggregateFunction.newBuilder().setFunctionReference(3)
                            .setPhase(AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_RESULT)
                            .setInvocation(io.substrait.proto.AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_ALL)
                            .addArguments(FunctionArgument.newBuilder().setValue(field(1)))
                            .setOutputType(Type.newBuilder().setI64(Type.I64.newBuilder()
                                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))));
            var caseExpression=Expression.newBuilder().setIfThen(Expression.IfThen.newBuilder()
                    .addIfs(Expression.IfThen.IfClause.newBuilder()
                            .setIf(Expression.newBuilder().setScalarFunction(Expression.ScalarFunction.newBuilder()
                                    .setFunctionReference(4)
                                    .addArguments(FunctionArgument.newBuilder().setValue(field(2)))
                                    .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder().setCast(
                                            Expression.Cast.newBuilder().setType(Type.newBuilder().setI64(Type.I64.newBuilder()
                                                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                                                    .setInput(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI32(0)))
                                                    .setFailureBehavior(Expression.Cast.FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION))))
                                    .setOutputType(Type.newBuilder().setBool(Type.Boolean.newBuilder()
                                            .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))))
                            .setThen(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setNull(
                                    Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE))))))
                    .setElse(field(1)));
            var project=ProjectRel.newBuilder().setInput(Rel.newBuilder().setAggregate(aggregate))
                    .addExpressions(field(0)).addExpressions(compensated?caseExpression.build():field(1));
            if(!"emit".equals(tampered))project.setCommon(RelCommon.newBuilder().setEmit(
                    RelCommon.Emit.newBuilder().addOutputMapping(3).addOutputMapping(4)));
            plan.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1).setUrn("extension:io.substrait:functions_comparison"));
            plan.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(2).setUrn("extension:io.substrait:functions_aggregate_generic"));
            plan.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                    SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(1)
                            .setExtensionUrnReference(1).setName("gt:i64_i64")));
            plan.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                    SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(2)
                            .setExtensionUrnReference(2).setName("sum0:")));
            plan.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                    SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(3)
                            .setExtensionUrnReference(2).setName("count:")));
            plan.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                    SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(4)
                            .setExtensionUrnReference(1).setName("equal:i64_i64")));
            plan.addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                    .setInput(Rel.newBuilder().setProject(project)).addAllNames(names)));
        } else {
            var aggregate=AggregateRel.newBuilder().setInput(Rel.newBuilder().setRead(read))
                    .addGroupings(AggregateRel.Grouping.newBuilder().addExpressionReferences(0))
                    .addGroupingExpressions(field(0));
            aggregate.addMeasures(AggregateRel.Measure.newBuilder().setMeasure(
                    io.substrait.proto.AggregateFunction.newBuilder().setFunctionReference(1)
                            .setPhase(AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_RESULT)
                            .setInvocation(io.substrait.proto.AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_ALL)
                            .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder().setLiteral(
                                    Expression.Literal.newBuilder().setBoolean(true))))
                            .setOutputType(Type.newBuilder().setI64(Type.I64.newBuilder()
                                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))));
            plan.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1).setUrn("extension:io.substrait:functions_aggregate_generic"));
            plan.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                    SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(1)
                            .setExtensionUrnReference(1).setName("count:")));
            plan.addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                    .setInput(Rel.newBuilder().setAggregate(aggregate)).addAllNames(names)));
        }
        var bytes=plan.build().toByteString();
        var task=original.toBuilder().setSubstraitPlan(bytes).setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes)).addSplits(split);
        task.getResourceGrantBuilder().setObjectStoreReadBytes(1_048_576).setObjectStoreWriteBytes(1_048_576);
        var write=task.getExecutionOptionsBuilder().getWriteBuilder()
                .setTargetTable("warehouse.__pangrova_materializations."
                        +MaterializationTaskContract.candidate(original.getAttempt().getQueryOrJobId()))
                .getOutputBindingBuilder();
        write.getConnectorBuilder().setCatalog(split.getCatalog())
                .getOutputHandleBuilder().clearWriteColumnNames().addAllWriteColumnNames(names);
        return task.build();
    }
}