package org.pangrova.coordinator.query.execution.dispatch.dag.binding;

import io.substrait.proto.*;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.ProtectedLancePlan;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import static org.junit.jupiter.api.Assertions.*;

final class ProtectedScalarStageProjectionTest {
    @Test void stripsOnlyDeadNestedBlobKeepingOriginalTypedGuardBeforeAdmission() throws Exception {
        var i64=Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var bytes=Type.newBuilder().setBinary(Type.Binary.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
        var blob=Type.newBuilder().setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE).addTypes(bytes)).build();
        var source=ReadRel.newBuilder().setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake","default","source")))
                .setBaseSchema(NamedStruct.newBuilder().addAllNames(List.of("payload","nested","id"))
                        .setStruct(Type.Struct.newBuilder().addTypes(blob).addTypes(i64)));
        var ref=Expression.newBuilder().setSelection(Expression.FieldReference.newBuilder()
                .setRootReference(Expression.FieldReference.RootReference.getDefaultInstance())
                .setDirectReference(Expression.ReferenceSegment.newBuilder().setStructField(Expression.ReferenceSegment.StructField.newBuilder().setField(1))));
        var guard=Expression.newBuilder().setScalarFunction(Expression.ScalarFunction.newBuilder().setFunctionReference(1)
                .setOutputType(Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                .addArguments(FunctionArgument.newBuilder().setValue(ref))
                .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(101)))));
        var filtered=Rel.newBuilder().setFilter(FilterRel.newBuilder().setInput(Rel.newBuilder().setRead(source)).setCondition(guard));
        var project=Rel.newBuilder().setProject(ProjectRel.newBuilder().setInput(filtered)
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addOutputMapping(1))));
        var p=Plan.newBuilder().addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(3).setUrn("extension:io.substrait:functions_comparison"))
                .addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                        .setExtensionUrnReference(3).setFunctionAnchor(1).setName("equal:i64_i64")))
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(project).addNames("id"))).build();
        var fields=Map.of("id",7,"payload",3);var original=new BoundExecutionPlan(p.toByteArray(),List.of());
        var role=new ProtectedLancePlan.Operand("id",7,101);
        ProtectedLancePlan.require(p.toByteString(),"lake.default.source",2,fields,role,Optional.empty());
        assertThrows(IllegalArgumentException.class,()->ProtectedLancePlan.physicalProjection(p.toByteString(),"lake.default.source",2,fields,"id"));
        var after=Plan.parseFrom(ProtectedScalarStageProjection.narrow(original).planBytes());
        assertNotEquals(p,after);
        ProtectedLancePlan.require(after.toByteString(),"lake.default.source",2,fields,role,Optional.empty());
        assertEquals(List.of("id"),ProtectedLancePlan.physicalProjection(after.toByteString(),"lake.default.source",2,fields,"id"));
        assertThrows(IllegalArgumentException.class,()->ProtectedLancePlan.require(after.toByteString(),"lake.default.source",2,fields,
                new ProtectedLancePlan.Operand("id",7,102),Optional.empty()));
        assertEquals(List.of("id"),after.getRelations(0).getRoot().getNamesList());
    }
}
