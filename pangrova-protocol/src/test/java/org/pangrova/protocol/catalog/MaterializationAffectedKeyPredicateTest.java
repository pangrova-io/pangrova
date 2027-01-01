package org.pangrova.protocol.catalog;

import io.substrait.proto.Expression;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ChangeSetMode;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationAffectedKeyPredicateTest {
    private static final UUID TABLE=new UUID(3,4);
    private static final int AND=1,OR=2,NOT=3,IS_NULL=4,IS_NOT_NULL=5,EQUAL=6;
    private static final List<List<String>> KEYS=List.of(
            List.of("17","eu","true","2024-01-01"),
            java.util.Arrays.asList("18",null,"false","2024-02-29"));

    @Test void multiTypeMembershipIsProvedWithNullSafeCastsAndExactComplement(){
        var grouped=grouped(ChangeSetMode.AFFECTED_KEY);
        var e=new Expressions();
        var target=e.affected(KEYS);
        var base=e.call(NOT,target);
        var plan=e.plan();
        assertThatCode(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,plan,base,target,
                schema(),grouped)).doesNotThrowAnyException();
    }

    @Test void foreignTupleWrongTypeUnknownFunctionAndMissingComplementAreRejected(){
        var grouped=grouped(ChangeSetMode.AFFECTED_KEY);
        var e=new Expressions();
        var target=e.affected(KEYS);
        var plan=e.plan();
        var wrongBase=e.affected(KEYS);
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,plan,
                wrongBase,target,schema(),grouped)).isInstanceOf(IllegalArgumentException.class);
        // A foreign key value is not this membership even when typed correctly.
        var foreign=new Expressions();
        var foreignTarget=foreign.affected(List.of(List.of("17","eu","true","2024-01-02"),KEYS.get(1)));
        var foreignBase=foreign.call(NOT,foreignTarget);
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,
                foreign.plan(),foreignBase,foreignTarget,schema(),grouped)).isInstanceOf(IllegalArgumentException.class);
        // A string literal for a BIGINT field is not silently accepted without its exact cast.
        var badType=new Expressions();
        var badTerm=badType.call(AND,badType.call(IS_NOT_NULL,badType.field(0)),
                badType.call(EQUAL,badType.field(0),badType.literalString("17")));
        var badTarget=badType.call(OR,badTerm,badType.affected(List.of(KEYS.get(1))));
        var badBase=badType.call(NOT,badTarget);
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,
                badType.plan(),badBase,badTarget,schema(),grouped)).isInstanceOf(IllegalArgumentException.class);
        // Equal with a foreign function name is refused even in the comparison URN.
        var badFunction=new Expressions();
        var functionTarget=badFunction.affected(KEYS);
        var functionBase=badFunction.call(NOT,functionTarget);
        var badPlan=badFunction.planWithName(EQUAL,"gt:i64_i64");
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,
                badPlan,functionBase,functionTarget,schema(),grouped)).isInstanceOf(IllegalArgumentException.class);
        // Empty membership is never a keyed interval predicate.
        var empty=MaterializationGroupedMembership.create(ChangeSetMode.AFFECTED_KEY,UUID.randomUUID(),1,2,"tenant",
                "lake","db","events",TABLE,grouped.fields(),List.of());
        var emptyPlan=new Expressions();
        var emptyTarget=emptyPlan.affected(KEYS);
        var emptyBase=emptyPlan.call(NOT,emptyTarget);
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,
                emptyPlan.plan(),emptyBase,emptyTarget,schema(),empty)).isInstanceOf(IllegalArgumentException.class);
    }

    private static MaterializationGroupedMembership grouped(ChangeSetMode mode){
        return MaterializationGroupedMembership.create(mode,TABLE,10,20,"tenant","lake","db","events",TABLE,
                List.of(new MaterializationGroupedMembership.Field(1,"id",MaterializationGroupedMembership.Scalar.LONG),
                        new MaterializationGroupedMembership.Field(2,"region",MaterializationGroupedMembership.Scalar.STRING),
                        new MaterializationGroupedMembership.Field(3,"active",MaterializationGroupedMembership.Scalar.BOOLEAN),
                        new MaterializationGroupedMembership.Field(4,"day",MaterializationGroupedMembership.Scalar.DATE)),
                KEYS);
    }

    private static NamedStruct schema(){
        var b=NamedStruct.newBuilder().addNames("id").addNames("region").addNames("active").addNames("day");
        b.getStructBuilder()
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .addTypes(Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .addTypes(Type.newBuilder().setDate(Type.Date.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)));
        return b.build();
    }

    private static final class Expressions {
        private final Set<Integer> used=new LinkedHashSet<>();
        private Expression affected(List<List<String>> keys){
            var terms=new ArrayList<Expression>();
            for(var key:keys){
                var fields=new ArrayList<Expression>();
                for(int index=0;index<key.size();index++){
                    var value=key.get(index);
                    if(value==null){fields.add(call(IS_NULL,field(index)));continue;}
                    fields.add(call(IS_NOT_NULL,field(index)));
                    fields.add(switch(index){
                        case 0->call(EQUAL,field(0),cast("i64",literalString(value)));
                        case 1->call(EQUAL,field(1),literalString(value));
                        case 2->call(EQUAL,field(2),literalBoolean(Boolean.parseBoolean(value)));
                        default->call(EQUAL,field(3),literalDate(value));
                    });
                }
                terms.add(call(AND,fields.toArray(Expression[]::new)));
            }
            return terms.size()==1?terms.get(0):call(OR,terms.toArray(Expression[]::new));
        }
        Expression call(int anchor,Expression... args){
            used.add(anchor);
            var b=Expression.ScalarFunction.newBuilder().setFunctionReference(anchor).setOutputType(
                    Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)));
            for(var arg:args)b.addArguments(FunctionArgument.newBuilder().setValue(arg));
            return Expression.newBuilder().setScalarFunction(b).build();
        }
        Expression field(int ordinal){return Expression.newBuilder()
                .setSelection(Expression.FieldReference.newBuilder().setRootReference(Expression.FieldReference.RootReference.getDefaultInstance())
                        .setDirectReference(Expression.ReferenceSegment.newBuilder().setStructField(
                                Expression.ReferenceSegment.StructField.newBuilder().setField(ordinal)))).build();}
        Expression literalString(String value){return Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setString(value)).build();}
        Expression literalBoolean(boolean value){return Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setBoolean(value)).build();}
        Expression literalDate(String value){return Expression.newBuilder().setLiteral(Expression.Literal.newBuilder()
                .setDate((int)LocalDate.parse(value).toEpochDay())).build();}
        Expression cast(String type,Expression input){
            Type t=switch(type){case "i64"->Type.newBuilder().setI64(Type.I64.newBuilder()).build();default->throw new IllegalArgumentException();};
            return Expression.newBuilder().setCast(Expression.Cast.newBuilder().setInput(input).setType(t)
                    .setFailureBehavior(Expression.Cast.FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION)).build();
        }
        Plan plan(){return planWithName(null,null);}
        Plan planWithName(Integer anchor,String name){
            var b=Plan.newBuilder();
            var names=List.of(AND,OR,NOT,IS_NULL,IS_NOT_NULL,EQUAL);
            b.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1).setUrn("extension:io.substrait:functions_boolean"));
            b.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(2).setUrn("extension:io.substrait:functions_comparison"));
            for(var a:used){
                String n=switch(a){
                    case AND->"and:";case OR->"or:";case NOT->"not:";
                    case IS_NULL->"is_null:i64";case IS_NOT_NULL->"is_not_null:i64";case EQUAL->"equal:i64_i64";
                    default->throw new IllegalArgumentException();
                };
                if(anchor!=null&&anchor==a)n=name;
                b.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                        SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(a)
                                .setExtensionUrnReference(a<=NOT?1:2).setName(n)));
            }
            return b.build();
        }
    }
}
