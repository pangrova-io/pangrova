package org.pangrova.protocol.catalog;

import io.substrait.proto.Expression;
import io.substrait.proto.Plan;
import io.substrait.proto.Type;
import org.pangrova.connector.api.materialization.PartitionChange;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Independent typed proof of the original private base-copy predicate.
 * For one BIGINT identity field, equality/inequality and SQL three-valued
 * boolean algebra partition the entire domain into the changed values,
 * all remaining non-null values, and NULL. Prove every class; a broad or
 * incomplete base copy cannot masquerade as a partition replacement.
 */
public final class MaterializationPartitionComplement {
    private static final String COMPARISON="extension:io.substrait:functions_comparison";
    private static final String BOOLEAN="extension:io.substrait:functions_boolean";
    private static final int MAX_PARTITIONS=128,MAX_EXPRESSION_BYTES=16*1024;
    private MaterializationPartitionComplement(){}

    public record Partition(String column,Set<Long> values,boolean hasNull){
        public Partition{values=Set.copyOf(values);}
    }

    public static Partition requirePartition(List<PartitionChange> changes,List<String> fields){
        if(changes.isEmpty()||changes.size()>MAX_PARTITIONS)throw denied();
        String column=null;var values=new HashSet<Long>();boolean hasNull=false;
        for(var change:changes){
            if(change.values().size()!=1)throw denied();
            var value=change.values().get(0);
            if(column==null)column=value.column();
            if(!column.equals(value.column())||fields.stream().filter(value.column()::equals).count()!=1)throw denied();
            if(value.literal()==null){
                if(hasNull)throw denied();hasNull=true;
            }else{
                long n;
                try{n=Long.parseLong(value.literal());}catch(NumberFormatException e){throw denied();}
                if(!Long.toString(n).equals(value.literal())||!values.add(n))throw denied();
            }
        }
        return new Partition(column,values,hasNull);
    }

    public static void require(Plan plan,Expression condition,io.substrait.proto.NamedStruct schema,Partition partition){
        if(condition.getSerializedSize()>MAX_EXPRESSION_BYTES)throw denied();
        int ordinal=schema.getNamesList().indexOf(partition.column());
        if(ordinal<0||schema.getNamesCount()!=schema.getStruct().getTypesCount()
                ||!schema.getStruct().getTypes(ordinal).hasI64()
                ||schema.getStruct().getTypes(ordinal).getI64().getTypeVariationReference()!=0)throw denied();
        var functions=functions(plan);
        for(long value:partition.values())if(!Boolean.FALSE.equals(eval(condition,functions,ordinal,partition,value,0)))throw denied();
        long other=0;
        while(partition.values().contains(other))other++;
        if(!Boolean.TRUE.equals(eval(condition,functions,ordinal,partition,other,0))
                ||!Boolean.valueOf(!partition.hasNull()).equals(eval(condition,functions,ordinal,partition,null,0)))throw denied();
    }

    /** The worker independently rechecks exact original SDK members and the
     * changed set. Shape alone at task signing does not confer qualification. */
    public static Map<Integer,String> functions(Plan plan){
        if(plan.getExtensionsCount()==0||plan.getExtensionsCount()>16||plan.getExtensionUrnsCount()>2)throw denied();
        var urns=new HashMap<Integer,String>();
        for(var urn:plan.getExtensionUrnsList()){
            if(!urn.getUnknownFields().asMap().isEmpty()||!Set.of(COMPARISON,BOOLEAN).contains(urn.getUrn())
                    ||urns.put(urn.getExtensionUrnAnchor(),urn.getUrn())!=null)throw denied();
        }
        var functions=new HashMap<Integer,String>();
        for(var ext:plan.getExtensionsList()){
            if(!ext.hasExtensionFunction()||!ext.getUnknownFields().asMap().isEmpty())throw denied();
            var f=ext.getExtensionFunction();String full=f.getName();
            int split=full.indexOf(':');if(split<1||!f.getUnknownFields().asMap().isEmpty())throw denied();
            String name=full.substring(0,split),signature=full.substring(split+1);
            String urn=urns.get(f.getExtensionUrnReference());
            boolean allowed=switch(name){
                case "equal","not_equal"->COMPARISON.equals(urn)&&(signature.isEmpty()||signature.equals("i64_i64"));
                case "is_null","is_not_null"->COMPARISON.equals(urn)&&(signature.isEmpty()||signature.equals("i64")||signature.equals("bool"));
                case "and","or","not"->BOOLEAN.equals(urn)&&(signature.isEmpty()||signature.matches("bool(_bool){0,127}"));
                default->false;
            };
            if(!allowed||functions.put(f.getFunctionAnchor(),name)!=null)throw denied();
        }
        return Map.copyOf(functions);
    }

    private static Object eval(Expression e,Map<Integer,String> functions,int ordinal,Partition partition,Long value,int depth){
        if(depth>=64||!e.getUnknownFields().asMap().isEmpty())throw denied();
        if(e.hasSelection()){
            var exact=Expression.FieldReference.newBuilder().setRootReference(Expression.FieldReference.RootReference.getDefaultInstance())
                    .setDirectReference(Expression.ReferenceSegment.newBuilder().setStructField(
                            Expression.ReferenceSegment.StructField.newBuilder().setField(ordinal))).build();
            if(!e.getSelection().equals(exact))throw denied();return value;
        }
        if(e.hasLiteral()){
            var literal=e.getLiteral();
            long number;
            if(literal.hasI64()&&literal.toBuilder().clearI64().build().equals(Expression.Literal.getDefaultInstance()))number=literal.getI64();
            else if(literal.hasI32()&&literal.toBuilder().clearI32().build().equals(Expression.Literal.getDefaultInstance()))number=literal.getI32();
            else throw denied();
            if(!partition.values().contains(number))throw denied();
            return number;
        }
        if(e.hasCast()){
            var cast=e.getCast();var type=cast.getType();
            if(!cast.toBuilder().clearInput().clearType().clearFailureBehavior().build().equals(Expression.Cast.getDefaultInstance())
                    ||cast.getFailureBehavior()!=Expression.Cast.FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION)throw denied();
            Object input=eval(cast.getInput(),functions,ordinal,partition,value,depth+1);
            if(type.hasBool()&&validBool(type)&&(input==null||input instanceof Boolean))return input;
            if(type.hasI64()&&type.getUnknownFields().asMap().isEmpty()&&type.getI64().getUnknownFields().asMap().isEmpty()&&type.getI64().getTypeVariationReference()==0
                    &&(input==null||input instanceof Long))return input;
            throw denied();
        }
        if(!e.hasScalarFunction())throw denied();
        var call=e.getScalarFunction();var name=functions.get(call.getFunctionReference());
        if(name==null||!validBool(call.getOutputType())
                ||!call.toBuilder().clearFunctionReference().clearArguments().clearOutputType().build().equals(Expression.ScalarFunction.getDefaultInstance())
                ||call.getArgumentsList().stream().anyMatch(arg->!arg.hasValue()||!arg.getUnknownFields().asMap().isEmpty()))throw denied();
        var args=call.getArgumentsList().stream().map(arg->arg.getValue()).toList();
        if(name.equals("is_null")||name.equals("is_not_null")||name.equals("not")){
            if(args.size()!=1)throw denied();Object v=eval(args.get(0),functions,ordinal,partition,value,depth+1);
            if(name.equals("is_null"))return v==null;
            if(name.equals("is_not_null"))return v!=null;
            if(v!=null&&!(v instanceof Boolean))throw denied();return v==null?null:!((Boolean)v);
        }
        if(name.equals("equal")||name.equals("not_equal")){
            if(args.size()!=2||!(field(args.get(0))&&constant(args.get(1))||field(args.get(1))&&constant(args.get(0))))throw denied();
            // Evaluate both expressions even when the field is NULL. Their
            // canonical kind and only-authorized literal remain mandatory.
            Object a=eval(args.get(0),functions,ordinal,partition,value,depth+1),b=eval(args.get(1),functions,ordinal,partition,value,depth+1);
            if(a==null||b==null)return null;
            if(!(a instanceof Long)||!(b instanceof Long))throw denied();
            return name.equals("equal")==a.equals(b);
        }
        if(!name.equals("and")&&!name.equals("or")||args.size()<2||args.size()>MAX_PARTITIONS)throw denied();
        boolean and=name.equals("and"),dominating=false,unknown=false;
        for(var arg:args){
            Object v=eval(arg,functions,ordinal,partition,value,depth+1);
            if(v==null)unknown=true;
            else if(v instanceof Boolean b)dominating|=b!=and;
            else throw denied();
        }
        if(dominating)return !and;
        if(unknown)return null;
        return and;
    }
    private static boolean field(Expression e){return e.hasSelection();}
    private static boolean constant(Expression e){
        return e.hasLiteral()||e.hasCast()&&e.getCast().getInput().hasLiteral();
    }
    private static boolean validBool(Type t){
        if(!t.hasBool()||!t.getUnknownFields().asMap().isEmpty()||!t.getBool().getUnknownFields().asMap().isEmpty()
                ||t.getBool().getTypeVariationReference()!=0)return false;
        return t.getBool().getNullability()==Type.Nullability.NULLABILITY_REQUIRED
                ||t.getBool().getNullability()==Type.Nullability.NULLABILITY_NULLABLE;
    }
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Changed original materialization partition complement");}
}
