package org.pangrova.protocol.catalog;

import io.substrait.proto.*;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import static org.junit.jupiter.api.Assertions.*;

final class ProtectedLancePlanTest {
    private static final String SOURCE="lake.default.documents";
    private static final ProtectedLancePlan.Operand ROW=new ProtectedLancePlan.Operand("id",7,101);
    private static final Type BIG=Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
    private static final Map<String,Integer> FIELDS=Map.of("id",7,"payload",16);
    private static Expression field(int n){
        return Expression.newBuilder().setSelection(Expression.FieldReference.newBuilder()
                .setRootReference(Expression.FieldReference.RootReference.getDefaultInstance()).setDirectReference(
                        Expression.ReferenceSegment.newBuilder().setStructField(Expression.ReferenceSegment.StructField.newBuilder().setField(n)))).build();
    }
    private static Expression integer(long n){return Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(n)).build();}
    private static Expression equal(Expression a,Expression b){
        return Expression.newBuilder().setScalarFunction(Expression.ScalarFunction.newBuilder().setFunctionReference(11)
                .setOutputType(Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                .addArguments(FunctionArgument.newBuilder().setValue(a)).addArguments(FunctionArgument.newBuilder().setValue(b))).build();
    }
    private static Rel read(String name){
        return Rel.newBuilder().setRead(ReadRel.newBuilder().setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake","default",name)))
                .setBaseSchema(NamedStruct.newBuilder().addAllNames(List.of("id","payload"))
                        .setStruct(Type.Struct.newBuilder().addTypes(BIG).addTypes(Type.newBuilder().setBinary(Type.Binary.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))))).build();
    }
    private static Rel filtered(Rel input,int field,long id){return Rel.newBuilder().setFilter(
            FilterRel.newBuilder().setInput(input).setCondition(equal(field(field),integer(id)))).build();}
    private static Rel column(Rel input,int selected){
        return Rel.newBuilder().setProject(ProjectRel.newBuilder().setInput(input)
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addOutputMapping(selected)))).build();
    }
    private static void require(Rel root){
        var p=Plan.newBuilder().addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(3)
                .setUrn("extension:io.substrait:functions_comparison"))
                .addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                        .setExtensionUrnReference(3).setFunctionAnchor(11).setName("equal:i64_i64")))
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(root).addNames("id"))).build();
        ProtectedLancePlan.require(p.toByteString(),SOURCE,2,FIELDS,ROW,Optional.empty());
    }
    private static Plan stable(Rel input){
        return Plan.newBuilder().addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(3)
                    .setUrn("extension:io.substrait:functions_comparison"))
                .addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                        .setExtensionUrnReference(3).setFunctionAnchor(11).setName("equal:i64_i64")))
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(input).addAllNames(List.of("id","score","pos")))).build();
    }
    private static Rel stableProjection(boolean mask,boolean reorder,boolean guard,boolean hiddenJoin){
        var names=List.of("id","score","$pangrova$stable_row_id");
        var scan=Rel.newBuilder().setRead(ReadRel.newBuilder().setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake","default","documents")))
                .setBaseSchema(NamedStruct.newBuilder().addAllNames(names).setStruct(Type.Struct.newBuilder().addTypes(BIG).addTypes(BIG).addTypes(BIG)))).build();
        var vt=ReadRel.VirtualTable.newBuilder();
        // Two occurrences of 44 keep distinct positions; 99 can be absent from this version.
        for(int i=0;i<3;i++){
            vt.addValues(Expression.Literal.Struct.newBuilder().addFields(integer(i==1?99:44).getLiteral())
                    .addFields(integer(reorder && i==1?1:i+1).getLiteral()));
        }
        var values=Rel.newBuilder().setRead(ReadRel.newBuilder().setVirtualTable(vt).setBaseSchema(
                NamedStruct.newBuilder().addAllNames(List.of("requestedId","requestedPosition"))
                        .setStruct(Type.Struct.newBuilder().addTypes(BIG).addTypes(BIG)))).build();
        var join=Rel.newBuilder().setJoin(JoinRel.newBuilder().setLeft(guard?filtered(scan,0,44):scan).setRight(values)
                .setType(JoinRel.JoinType.JOIN_TYPE_INNER).setExpression(equal(field(hiddenJoin?2:0),field(3)))).build();
        return Rel.newBuilder().setProject(ProjectRel.newBuilder().setInput(join).addExpressions(integer(0))
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addAllOutputMapping(List.of(0,mask?5:1,4))))).build();
    }
    private static void checkStable(Rel r,boolean sort){
        var exact=sort?Rel.newBuilder().setSort(SortRel.newBuilder().setInput(r).addSorts(SortField.newBuilder().setExpr(field(2))
                .setDirection(SortField.SortDirection.SORT_DIRECTION_ASC_NULLS_LAST))).build():r;
        ProtectedLancePlan.require(stable(exact).toByteString(),SOURCE,1,Map.of("id",7,"score",8),
                new ProtectedLancePlan.Operand("id",7,44),Optional.of(new ProtectedLancePlan.Operand("score",8,0)));
    }
    @Test void stableTakeNeedsOriginalOrderedOccurrencesHiddenIdentityAndActualRowPolicyAndMask(){
        var original=stableProjection(true,false,true,true);
        assertDoesNotThrow(()->checkStable(original,true));
        assertThrows(IllegalArgumentException.class,()->checkStable(original,false));
        assertThrows(IllegalArgumentException.class,()->checkStable(stableProjection(false,false,true,true),true));
        assertThrows(IllegalArgumentException.class,()->checkStable(stableProjection(true,true,true,true),true));
        assertThrows(IllegalArgumentException.class,()->checkStable(stableProjection(true,false,false,true),true));
        assertThrows(IllegalArgumentException.class,()->checkStable(stableProjection(true,false,true,false),true));
    }
    @Test void protectedBlobScalarRequiresSelectedPhysicalRowAndNoRawColumn(){
        var source=read("documents");
        assertDoesNotThrow(()->require(column(filtered(source,0,101),0)));
        assertThrows(IllegalArgumentException.class,()->require(column(source,0)));
        assertThrows(IllegalArgumentException.class,()->require(column(filtered(source,0,102),0)));
        assertThrows(IllegalArgumentException.class,()->require(column(filtered(source,0,101),1)));
        assertThrows(IllegalArgumentException.class,()->require(column(filtered(read("other"),0,101),0)));
    }
}
