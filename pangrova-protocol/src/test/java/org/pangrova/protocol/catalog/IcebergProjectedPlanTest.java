package org.pangrova.protocol.catalog;

import io.substrait.proto.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** Positive/negative pairing with a real Substrait message, not a query-string-only gate. */
class IcebergProjectedPlanTest {
    private static final RelCommon DIRECT=RelCommon.newBuilder().setDirect(RelCommon.Direct.getDefaultInstance()).build();
    @Test void immutableBigintPredicateKeepsFullProjection(){
        var expr=Expression.newBuilder().setScalarFunction(Expression.ScalarFunction.newBuilder().setFunctionReference(1)
                .setOutputType(Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder().setSelection(Expression.FieldReference.newBuilder()
                        .setRootReference(Expression.FieldReference.RootReference.getDefaultInstance())
                        .setDirectReference(Expression.ReferenceSegment.newBuilder().setStructField(Expression.ReferenceSegment.StructField.newBuilder().setField(0))))))
                .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(3))))).build();
        var ns=NamedStruct.newBuilder().addNames("user_id").addNames("name")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE))));
        var read=Rel.newBuilder().setRead(ReadRel.newBuilder().setCommon(DIRECT).setBaseSchema(ns)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addNames("lake").addNames("db").addNames("docs")));
        var root=RelRoot.newBuilder().addNames("user_id").addNames("name").setInput(Rel.newBuilder().setFilter(
            FilterRel.newBuilder().setCommon(DIRECT).setInput(read).setCondition(expr)));
        var plan=Plan.newBuilder().setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                .addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1).setUrn("extension:io.substrait:functions_comparison"))
                .addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                    .setFunctionAnchor(1).setExtensionUrnReference(1).setName("equal:")))
                .addRelations(PlanRel.newBuilder().setRoot(root)).build();
        assertEquals(new IcebergProjectedPlan.Residual(false,3),IcebergProjectedPlan.inspect(plan,"lake.db.docs"));
        assertThrows(IllegalArgumentException.class,()->IcebergProjectedPlan.inspect(plan,"lake.other.docs"));
        assertThrows(IllegalArgumentException.class,()->IcebergProjectedPlan.inspect(plan.toBuilder().setRelations(0,
                PlanRel.newBuilder().setRoot(root.clone().setInput(read))).build(),"lake.db.docs"));
        assertThrows(IllegalArgumentException.class,()->IcebergProjectedPlan.inspect(plan.toBuilder().setRelations(0,
                PlanRel.newBuilder().setRoot(root.clone().clearNames().addNames("name"))).build(),"lake.db.docs"));
    }
}
