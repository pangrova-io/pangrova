package org.pangrova.protocol.catalog;

import io.substrait.proto.AggregateRel;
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
    private static final int AND=1,OR=2,NOT=3,IS_NULL=4,IS_NOT_NULL=5,EQUAL=6,NOT_EQUAL=7,SUM0=8,COUNT=9;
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
        // An empty membership cannot authorize a nonempty target predicate.
        var empty=MaterializationGroupedMembership.create(ChangeSetMode.AFFECTED_KEY,UUID.randomUUID(),1,2,"tenant",
                "lake","db","events",TABLE,grouped.fields(),List.of());
        var emptyPlan=new Expressions();
        var emptyTarget=emptyPlan.affected(KEYS);
        var emptyBase=emptyPlan.call(NOT,emptyTarget);
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,
                emptyPlan.plan(),emptyBase,emptyTarget,schema(),empty)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test void provenEmptyRequiresTheWholeBaseAndNoTargetRowsEvenForNullableGroups() {
        for (var mode : List.of(ChangeSetMode.AFFECTED_KEY, ChangeSetMode.CDC)) {
            var full = grouped(mode);
            var empty = MaterializationGroupedMembership.create(mode, UUID.randomUUID(), 1, 2, "tenant",
                    "lake", "db", "events", TABLE, full.fields(), List.of());
            var e = new Expressions();
            var absent = e.call(IS_NULL, e.field(0));
            var present = e.call(IS_NOT_NULL, e.field(0));
            var target = e.call(EQUAL, absent, present);
            var base = e.call(NOT_EQUAL, absent, present);
            var plan = e.plan();
            assertThatCode(() -> MaterializationAffectedKeyPredicate.require(mode, plan, base, target, schema(), empty))
                    .doesNotThrowAnyException();
            for (var invalid : List.of(full, empty)) {
                assertThatThrownBy(() -> MaterializationAffectedKeyPredicate.require(mode, plan, target, base,
                        schema(), invalid)).isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> MaterializationAffectedKeyPredicate.require(mode, plan, base, target,
                    schema(), full)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> MaterializationAffectedKeyPredicate.require(mode, plan, base, target,
                    schema(), null)).isInstanceOf(IllegalArgumentException.class);
            var foreign = e.call(EQUAL, absent, e.call(IS_NOT_NULL, e.field(1)));
            assertThatThrownBy(() -> MaterializationAffectedKeyPredicate.require(mode, plan, base, foreign,
                    schema(), empty)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test void optimizerSimplifiedSargAndDistributedComplementRemainExactProofs(){
        var grouped=grouped(ChangeSetMode.CDC);
        var e=new Expressions();
        var target=e.optimizedAffected(KEYS);
        var base=e.expectedComplement(KEYS);
        assertThatCode(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.CDC,e.plan(),base,target,
                schema(),grouped)).doesNotThrowAnyException();
        // A single missing literal or an extra unrelated accepted value is still refused.
        var narrowed=new Expressions();
        var badTarget=narrowed.optimizedAffected(List.of(KEYS.get(0)));
        var badBase=narrowed.expectedComplement(List.of(KEYS.get(0)));
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.CDC,
                narrowed.plan(),badBase,badTarget,schema(),grouped))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test void aggregateExtensionsAreBoundToExactPlanMeasuresAndMalformedOnesRejected(){
        var grouped=grouped(ChangeSetMode.AFFECTED_KEY);
        var good=new Expressions();
        var target=good.affected(KEYS);
        var base=good.call(NOT,target);
        assertThatCode(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,
                good.planWithAggregate("sum0:",true,true,false),base,target,schema(),grouped))
                .doesNotThrowAnyException();
        // A declared aggregate function that no plan measure consumes is refused.
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,
                good.planWithAggregate("sum0:",false,true,false),base,target,schema(),grouped))
                .isInstanceOf(IllegalArgumentException.class);
        // Unknown aggregate names in the aggregate URN are refused.
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,
                good.planWithAggregate("median:",true,false,false),base,target,schema(),grouped))
                .isInstanceOf(IllegalArgumentException.class);
        // An aggregate function anchor may not be used as a scalar predicate.
        var scalar=new Expressions();
        var badTerm=scalar.call(SUM0,scalar.field(0));
        var badTarget=scalar.call(OR,badTerm,scalar.affected(List.of(KEYS.get(1))));
        var badBase=scalar.call(NOT,badTarget);
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,
                scalar.planWithAggregateForScalar(badTerm),badBase,badTarget,schema(),grouped))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test void baseAndTargetSchemasUseTheirOwnOrdinalsForTheSameGroupingKey() throws Exception {
        var grouped=MaterializationGroupedMembership.create(ChangeSetMode.AFFECTED_KEY,UUID.randomUUID(),1,2,
                "tenant","lake","db","events",TABLE,
                List.of(new MaterializationGroupedMembership.Field(1,"region",
                        MaterializationGroupedMembership.Scalar.STRING)),
                List.of(List.of("eu")));
        var baseSchema=NamedStruct.newBuilder().addNames("region").addNames("total").setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
        var targetSchema=NamedStruct.newBuilder().addNames("id").addNames("region").addNames("amount")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                        .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
        var e=new Expressions();
        var baseCondition=e.call(OR,e.call(IS_NULL,e.field(0)),e.call(NOT_EQUAL,e.field(0),e.literalString("eu")));
        var targetTarget=e.call(EQUAL,e.field(1),e.literalString("eu"));
        assertThatCode(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,e.plan(),
                baseCondition,targetTarget,baseSchema,targetSchema,grouped)).doesNotThrowAnyException();
        // Using the base ordinal for the pushed-down target filter is not accepted.
        var wrongTarget=e.call(EQUAL,e.field(0),e.literalString("eu"));
        assertThatThrownBy(()->MaterializationAffectedKeyPredicate.require(ChangeSetMode.AFFECTED_KEY,e.plan(),
                baseCondition,wrongTarget,baseSchema,targetSchema,grouped)).isInstanceOf(IllegalArgumentException.class);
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
        Expression value(int index,String value){
            return switch(index){
                case 0->cast("i64",literalString(value));
                case 1->literalString(value);
                case 2->literalBoolean(Boolean.parseBoolean(value));
                default->literalDate(value);
            };
        }
        Expression optimizedAffected(List<List<String>> keys){
            var terms=new ArrayList<Expression>();
            for(var key:keys){
                var fields=new ArrayList<Expression>();
                for(int index=0;index<key.size();index++){
                    var value=key.get(index);
                    fields.add(value==null?call(IS_NULL,field(index)):call(EQUAL,field(index),value(index,value)));
                }
                terms.add(call(AND,fields.toArray(Expression[]::new)));
            }
            return terms.size()==1?terms.get(0):call(OR,terms.toArray(Expression[]::new));
        }
        Expression expectedComplement(List<List<String>> keys){
            var terms=new ArrayList<Expression>();
            for(var key:keys){
                var fields=new ArrayList<Expression>();
                for(int index=0;index<key.size();index++){
                    var value=key.get(index);
                    fields.add(value==null?call(IS_NOT_NULL,field(index))
                            :call(OR,call(IS_NULL,field(index)),call(NOT_EQUAL,field(index),value(index,value))));
                }
                terms.add(call(OR,fields.toArray(Expression[]::new)));
            }
            return terms.size()==1?terms.get(0):call(AND,terms.toArray(Expression[]::new));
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
                    case NOT_EQUAL->"not_equal:i64_i64";
                    default->throw new IllegalArgumentException();
                };
                if(anchor!=null&&anchor==a)n=name;
                b.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                        SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(a)
                                .setExtensionUrnReference(a<=NOT?1:2).setName(n)));
            }
            return b.build();
        }
        Plan planWithAggregate(String aggregateName,boolean bindMeasures,boolean bindCount,boolean unusedExtra){
            var b=Plan.newBuilder();
            b.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1).setUrn("extension:io.substrait:functions_boolean"));
            b.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(2).setUrn("extension:io.substrait:functions_comparison"));
            b.addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(3).setUrn("extension:io.substrait:functions_aggregate_generic"));
            for(var a:used){
                String n=switch(a){
                    case AND->"and:";case OR->"or:";case NOT->"not:";
                    case IS_NULL->"is_null:i64";case IS_NOT_NULL->"is_not_null:i64";
                    case EQUAL->"equal:i64_i64";case NOT_EQUAL->"not_equal:i64_i64";
                    default->throw new IllegalArgumentException();
                };
                b.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                        SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(a)
                                .setExtensionUrnReference(a<=NOT?1:2).setName(n)));
            }
            b.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                    SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(SUM0)
                            .setExtensionUrnReference(3).setName(aggregateName)));
            if(bindCount){
                b.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                        SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(COUNT)
                                .setExtensionUrnReference(3).setName("count:")));
            }
            if(bindMeasures){
                var measures=AggregateRel.Measure.newBuilder().setMeasure(io.substrait.proto.AggregateFunction.newBuilder()
                        .setFunctionReference(SUM0)
                        .setPhase(io.substrait.proto.AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_RESULT)
                        .setInvocation(io.substrait.proto.AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_ALL)
                        .addArguments(FunctionArgument.newBuilder().setValue(field(0)))
                        .setOutputType(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED))));
                var aggregate=AggregateRel.newBuilder().addMeasures(measures);
                if(bindCount){
                    aggregate.addMeasures(AggregateRel.Measure.newBuilder().setMeasure(io.substrait.proto.AggregateFunction.newBuilder()
                            .setFunctionReference(COUNT)
                            .setPhase(io.substrait.proto.AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_RESULT)
                            .setInvocation(io.substrait.proto.AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_ALL)
                            .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder().setLiteral(
                                    Expression.Literal.newBuilder().setBoolean(true))))
                            .setOutputType(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)))));
                }
                b.addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(io.substrait.proto.RelRoot.newBuilder()
                        .setInput(io.substrait.proto.Rel.newBuilder().setAggregate(aggregate))));
            }
            return b.build();
        }
        Plan planWithAggregateForScalar(Expression unusedTerm){
            return planWithAggregate("sum0:",true,false,false);
        }
    }
}
