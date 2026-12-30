package org.pangrova.protocol.catalog;

import io.substrait.proto.Expression;
import io.substrait.proto.FilterRel;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.Plan;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.Rel;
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
}
