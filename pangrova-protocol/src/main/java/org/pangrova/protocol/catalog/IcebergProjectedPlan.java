package org.pangrova.protocol.catalog;

import com.google.protobuf.Message;
import io.substrait.proto.Expression;
import io.substrait.proto.Plan;
import io.substrait.proto.RelCommon;
import io.substrait.proto.Type;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Exact bare projection and still-executable leaf filter. This is not a general SQL expression evaluator. */
final class IcebergProjectedPlan {
    record Residual(boolean spatial, long value) {}
    private static final Set<String> NAMES=Set.of("and","equal","gte","lte");
    private IcebergProjectedPlan() {}

    static Residual inspect(Plan plan,String source) {
        org.pangrova.protocol.substrait.SubstraitProtocolVersion.validate(plan);
        if(plan.getRelationsCount()!=1||!plan.getRelations(0).hasRoot()||plan.hasAdvancedExtensions()
                ||plan.getExtensionsCount()<1||plan.getExtensionsCount()>3||plan.getExtensionUrnsCount()>2) throw denied();
        strict(plan,0);
        var urns=new HashMap<Integer,String>();
        for(var u:plan.getExtensionUrnsList()) if(urns.putIfAbsent(u.getExtensionUrnAnchor(),u.getUrn())!=null) throw denied();
        var names=new HashMap<Integer,String>();
        for(var decl:plan.getExtensionsList()){
            if(!decl.hasExtensionFunction()) throw denied();
            var f=decl.getExtensionFunction();String[] parts=f.getName().split(":",-1);
            if(parts.length!=2||!NAMES.contains(parts[0])||!java.util.Objects.equals(urns.get(f.getExtensionUrnReference()),
                    "extension:io.substrait:functions_"+(parts[0].equals("and")?"boolean":"comparison"))
                    ||(!parts[1].isEmpty()&&!parts[1].equals(switch(parts[0]){
                        case "and"->"bool_bool";case "equal"->"i64_i64";default->"fp64_fp64";}))
                    ||names.putIfAbsent(f.getFunctionAnchor(),parts[0])!=null) throw denied();
        }
        var root=plan.getRelations(0).getRoot();
        var rel=root.getInput();var project=rel.hasProject()?rel.getProject():null;
        if(project!=null)rel=project.getInput();
        if(!rel.hasFilter())throw denied();
        var f=rel.getFilter();if(!f.getInput().hasRead()||!f.getCommon().hasDirect())throw denied();
        var read=f.getInput().getRead();ManagedReadPlan.requireNamedTable(read,source);
        if(!read.getCommon().hasDirect())throw denied();
        var fields=read.getBaseSchema().getNamesList();var types=read.getBaseSchema().getStruct().getTypesList();
        boolean rect=fields.equals(List.of("id","x","y")); var output=rect?List.of("id"):List.of("user_id","name");
        if(!root.getNamesList().equals(output)||(!rect&&!fields.equals(output))||types.size()!=fields.size()
                || !types.get(0).hasI64() || (rect?(!types.get(1).hasFp64()||!types.get(2).hasFp64()):!types.get(1).hasString()))
            throw denied();
        var actual=new ArrayList<String>(fields);
        if(project!=null) {
            for(var e:project.getExpressionsList())actual.add(fields.get(field(e,fields.size())));
            if(project.getCommon().hasEmit()) {
                var layout=List.copyOf(actual);actual.clear();
                for(int i:project.getCommon().getEmit().getOutputMappingList()){
                    if(i<0||i>=layout.size())throw denied(); actual.add(layout.get(i));
                }
            } else if(!project.getCommon().hasDirect())throw denied();
        }
        if(!actual.equals(output))throw denied();
        var seen=new HashMap<String,Number>();var used=new HashSet<Integer>();
        check(f.getCondition(),names,fields,rect,seen,used,0);
        if(!used.equals(names.keySet()))throw denied();
        if(rect){
            if(!seen.equals(Map.of("x:gte",-0.5d,"x:lte",0d,"y:gte",0d,"y:lte",0.5d)))throw denied();
            return new Residual(true,0);
        }
        if(seen.size()!=1||!(seen.get("user_id:equal") instanceof Long val))throw denied();
        return new Residual(false,val);
    }

    private static void check(Expression e,Map<Integer,String> names,List<String> fields,boolean box,
            Map<String,Number> seen,Set<Integer> used,int depth){
        if(depth>4||!e.hasScalarFunction())throw denied();var f=e.getScalarFunction();
        if(f.getArgumentsCount()!=2||f.getOptionsCount()!=0||!f.getOutputType().hasBool()
                || !f.getArguments(0).hasValue() || !f.getArguments(1).hasValue())throw denied();
        var a=f.getArguments(0).getValue();var b=f.getArguments(1).getValue();
        String fn=names.get(f.getFunctionReference());if(fn==null)throw denied();used.add(f.getFunctionReference());
        if(fn.equals("and")){
            if(!box)throw denied(); check(a,names,fields,true,seen,used,depth+1);check(b,names,fields,true,seen,used,depth+1);return;
        }
        boolean reverse=a.hasLiteral();var literal=reverse?a:b;String column=fields.get(field(reverse?b:a,fields.size()));
        if(!literal.hasLiteral())throw denied();var l=literal.getLiteral();Number n;
        if(box){
            if(!Set.of("x","y").contains(column)||!Set.of("gte","lte").contains(fn)||!l.hasFp64())throw denied();
            double d=l.getFp64();if(!Double.isFinite(d))throw denied();n=d==0?0d:d;
            if(reverse)fn=fn.equals("gte")?"lte":"gte";
        } else {
            if(!fn.equals("equal")||!column.equals("user_id")||!l.hasI64())throw denied();n=l.getI64();
        }
        if(seen.putIfAbsent(column+":"+fn,n)!=null)throw denied();
    }
    private static int field(Expression e,int count){
        if(!e.hasSelection()||!e.getSelection().hasRootReference()||!e.getSelection().hasDirectReference()
                ||!e.getSelection().getDirectReference().hasStructField())throw denied();
        var f=e.getSelection().getDirectReference().getStructField();
        if(f.hasChild()||f.getField()<0||f.getField()>=count)throw denied();return f.getField();
    }
    // Reject any unrecognized protobuf data or embedded executable/policy/context extension, recursively.
    private static void strict(Message m,int depth){
        if(depth>36||!m.getUnknownFields().asMap().isEmpty())throw denied();
        for(var e:m.getAllFields().entrySet()){
            String name=e.getKey().getName();
            if(Set.of("advanced_extension","advanced_extensions","hint","extension_uri","options","mask_expression","type_variation_reference").contains(name))
                throw denied();
            if(e.getValue() instanceof Message child)strict(child,depth+1);
            else if(e.getValue() instanceof List<?> list)for(Object child:list)if(child instanceof Message n)strict(n,depth+1);
        }
    }
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Unexpected original projected index read plan");}
}
