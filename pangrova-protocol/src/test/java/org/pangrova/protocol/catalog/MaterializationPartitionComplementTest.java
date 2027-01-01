package org.pangrova.protocol.catalog;

import io.substrait.proto.Expression;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.materialization.PartitionChange;
import org.pangrova.connector.api.materialization.PartitionValue;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationPartitionComplementTest {
    private static final Type BOOLEAN=Type.newBuilder().setBool(Type.Boolean.newBuilder()
            .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
    private static final NamedStruct SCHEMA=NamedStruct.newBuilder().addNames("id").setStruct(
            Type.Struct.newBuilder().addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                    .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
    private static final int OR=1,AND=2,IS_NULL=3,NOT_EQUAL=4,NOT=5;

    @Test void actualChangedPartitionsProveAllNonNullAndNullEquivalenceClasses(){
        var plan=plan(Plan.newBuilder()).build();
        var changes=List.of(change("17"),change("23"));
        var partition=MaterializationPartitionComplement.requirePartition(changes,List.of("id"));
        var complement=complement();
        MaterializationPartitionComplement.require(plan,complement,SCHEMA,partition);
        var includingNull=MaterializationPartitionComplement.requirePartition(List.of(change("17"),change("23"),change(null)),List.of("id"));
        MaterializationPartitionComplement.require(plan,call(AND,complement,call(NOT,call(IS_NULL,field(0)))),SCHEMA,includingNull);
        assertThatThrownBy(()->MaterializationPartitionComplement.require(plan,complement,SCHEMA,includingNull))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationPartitionComplement.require(plan,unchanged(17),SCHEMA,partition))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationPartitionComplement.require(plan,call(AND,complement,unchanged(19)),SCHEMA,partition))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationPartitionComplement.require(plan,call(AND,complement,call(IS_NULL,field(1))),SCHEMA,partition))
                .isInstanceOf(IllegalArgumentException.class);
        var changedFunction=plan.toBuilder().setExtensions(3,extension(4,2,"gt:")).build();
        assertThatThrownBy(()->MaterializationPartitionComplement.require(changedFunction,complement,SCHEMA,partition))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static PartitionChange change(String value){
        return new PartitionChange(List.of(new PartitionValue("id",value)));
    }

    static Plan.Builder plan(Plan.Builder b){
        return b.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1)
                        .setUrn("extension:io.substrait:functions_boolean"))
                .addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(2)
                        .setUrn("extension:io.substrait:functions_comparison"))
                .addExtensions(extension(OR,1,"or:")).addExtensions(extension(AND,1,"and:"))
                .addExtensions(extension(IS_NULL,2,"is_null:")).addExtensions(extension(NOT_EQUAL,2,"not_equal:"))
                .addExtensions(extension(NOT,1,"not:"));
    }

    static Expression complement(){return call(AND,unchanged(17),unchanged(23));}
    private static Expression unchanged(long value){
        return call(OR,call(IS_NULL,field(0)),call(NOT_EQUAL,field(0),literal(value)));
    }
    private static Expression literal(long value){return Expression.newBuilder()
            .setLiteral(Expression.Literal.newBuilder().setI64(value)).build();}
    private static Expression field(int ordinal){return Expression.newBuilder()
            .setSelection(Expression.FieldReference.newBuilder().setRootReference(Expression.FieldReference.RootReference.getDefaultInstance())
                    .setDirectReference(Expression.ReferenceSegment.newBuilder().setStructField(
                            Expression.ReferenceSegment.StructField.newBuilder().setField(ordinal)))).build();}
    private static Expression call(int anchor,Expression... args){
        var b=Expression.ScalarFunction.newBuilder().setFunctionReference(anchor).setOutputType(BOOLEAN);
        for(var arg:args)b.addArguments(FunctionArgument.newBuilder().setValue(arg));
        return Expression.newBuilder().setScalarFunction(b).build();
    }
    private static SimpleExtensionDeclaration extension(int anchor,int urn,String name){
        return SimpleExtensionDeclaration.newBuilder().setExtensionFunction(SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                .setFunctionAnchor(anchor).setExtensionUrnReference(urn).setName(name)).build();
    }
}
