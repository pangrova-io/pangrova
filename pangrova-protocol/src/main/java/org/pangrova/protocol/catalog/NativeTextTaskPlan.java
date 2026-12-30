package org.pangrova.protocol.catalog;

import com.google.protobuf.Message;
import com.google.protobuf.ByteString;
import io.substrait.proto.*;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.retrieval.FullTextRetrievalMarkers;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.RetrievalSourceDetail;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TypedValue;
import org.pangrova.protocol.v2.ScoreDirection;
import org.pangrova.common.crypto.Sha256Digests;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Extract physical operands, not flags set by the SQL planner. The independent state machine
 * reconstructs this seal from the original SQL before releasing a text-index storage window. */
final class NativeTextTaskPlan {
    private NativeTextTaskPlan(){}
    private record Dist(String column,List<Float> vector){}
    private static final class Graph {
        final List<RetrievalSourceDetail> sources=new ArrayList<>();
        final List<Rel> projects=new ArrayList<>();
        final List<List<String>> scans=new ArrayList<>();
        final Map<Integer,String> functions=new HashMap<>();
        int budget=50000;
        void walk(Message m,int depth)throws com.google.protobuf.InvalidProtocolBufferException{
            if(depth>96||--budget<0)throw invalid();
            if(m instanceof Rel r){if(r.hasProject())projects.add(r);
                if(r.hasRead()){if(!r.getRead().hasNamedTable())throw invalid();scans.add(r.getRead().getNamedTable().getNamesList());}}
            if(m instanceof ExtensionSingleRel e){if(!e.getDetail().is(RelationDetailEnvelope.class))throw invalid();
                var d=e.getDetail().unpack(RelationDetailEnvelope.class);if(!d.hasRetrievalSource())throw invalid();sources.add(d.getRetrievalSource());}
            for(var f:m.getAllFields().entrySet()){if(f.getKey().getJavaType()!=com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE)continue;
                if(f.getKey().isRepeated()){for(var x:(List<?>)f.getValue())walk((Message)x,depth+1);}else walk((Message)f.getValue(),depth+1);}
        }
    }
    static ByteString shape(TaskRequest t,String text){
        if(!text.matches("[a-zA-Z_][a-zA-Z_0-9]{0,127}")||t.getOperatorBindingsCount()<1||t.getOperatorBindingsCount()>2)throw invalid();
        Graph g=new Graph();
        try{FullTextRetrievalMarkers.requireResolved(t.getSubstraitPlan().toByteArray());
            var p=Plan.parseFrom(t.getSubstraitPlan());if(p.getRelationsCount()!=1)throw invalid();
            for(var d:p.getExtensionsList())if(d.hasExtensionFunction()){var f=d.getExtensionFunction();var n=f.getName().split(":",2)[0].toLowerCase(Locale.ROOT);
                if(g.functions.put(f.getFunctionAnchor(),n)!=null)throw invalid();}
            g.walk(p.getRelations(0),0);
        }catch(com.google.protobuf.InvalidProtocolBufferException bad){throw new IllegalArgumentException("Invalid Native text Substrait",bad);}
        if(g.sources.size()!=t.getOperatorBindingsCount()||g.scans.size()!=g.sources.size()
            ||g.scans.stream().anyMatch(n->!String.join(".",n).equals(t.getSplits(0).getSourceId())))throw invalid();
        Set<String> nodes=new HashSet<>();
        RetrievalSourceDetail bm=null,exact=null;
        for(var d:g.sources){var matches=t.getOperatorBindingsList().stream().filter(o->o.getPlanNodeId().equals(d.getPlanNodeId())).toList();
            if(matches.size()!=1||!nodes.add(d.getPlanNodeId()))throw invalid();var o=matches.get(0);
            if(!d.getInvocation().getCapability().equals(o.getCapability())||d.getInvocation().getArgumentsCount()!=1
                ||!d.getInvocation().getArguments(0).getName().equals("score")||!d.getInvocation().getArguments(0).hasExpression()
                ||o.hasModel()||o.hasOutputArtifact()||o.getResources().getObjectStoreWriteBytes()!=0||d.getOutputLimit()<1||d.getOutputLimit()>4096
                ||d.getCandidateLimit()<d.getOutputLimit()||d.getOutputContract().getSchemaVersion()!=2||d.getOutputContract().getStableKeyFieldsCount()!=1)throw invalid();
            if(o.getCapability().equals(BuiltInCapabilityCatalog.bm25RetrievalPlanRef())){
                if(bm!=null||o.getArtifactsCount()!=1||o.getResources().getObjectStoreReadBytes()<=0||!d.getSourceId().equals(t.getSplits(0).getSourceId())
                    ||d.getOutputContract().getScoreDirection()!=ScoreDirection.SCORE_DIRECTION_HIGHER_IS_BETTER)throw invalid();
                bm=d;
            }else if(o.getCapability().equals(BuiltInCapabilityCatalog.exactTopKPlanRef())){
                if(exact!=null||o.getArtifactsCount()!=0||d.getInvocation().getOptionsCount()!=0
                    ||d.getOutputContract().getScoreDirection()!=ScoreDirection.SCORE_DIRECTION_LOWER_IS_BETTER)throw invalid();
                exact=d;
            }else throw invalid();
        }
        if(bm==null)throw invalid();boolean hybrid=exact!=null;String id=bm.getOutputContract().getStableKeyFields(0).toLowerCase(Locale.ROOT);
        if(!id.matches("[a-z_][a-z_0-9]{0,127}")||hybrid&&(!exact.getOutputContract().getStableKeyFieldsList().equals(bm.getOutputContract().getStableKeyFieldsList())
            ||exact.getOutputLimit()!=bm.getOutputLimit()))throw invalid();
        var opts=new HashMap<String,TypedValue>();for(var o:bm.getInvocation().getOptionsList())if(opts.put(o.getName(),o.getValue())!=null)throw invalid();
        if(!opts.keySet().equals(Set.of("query_text","analyzer","k1","b"))||!opts.get("analyzer").getStringValue().equals("standard-v1")
            ||Double.compare(opts.get("k1").getDoubleValue(),1.2)!=0||Double.compare(opts.get("b").getDoubleValue(),0.75)!=0)throw invalid();
        var term=opts.get("query_text").getStringValue();if(!term.matches("[A-Za-z0-9_]{1,128}"))throw invalid();
        Set<Dist> operands=new HashSet<>();for(var r:g.projects){var proj=r.getProject();
            for(var expr:proj.getExpressionsList()){var x=expr;if(x.hasCast())x=x.getCast().getInput();
                if(!x.hasScalarFunction())continue;
                var sf=x.getScalarFunction();
                if(!"l2_distance".equals(g.functions.get(sf.getFunctionReference())))continue;
                if(sf.getArgumentsCount()!=2||!sf.getArguments(0).hasValue()||!sf.getArguments(1).hasValue())throw invalid();
                var field=sf.getArguments(0).getValue().getSelection();
                if(!field.hasRootReference()||!field.hasDirectReference()||!field.getDirectReference().hasStructField()||field.getDirectReference().getStructField().hasChild())throw invalid();
                var schema=SubstraitRelationLayout.describe(proj.getInput()).outputSchema();int n=field.getDirectReference().getStructField().getField();
                if(n<0||n>=schema.getNamesCount())throw invalid();var name=schema.getNames(n).toLowerCase(Locale.ROOT);
                if(!name.matches("[a-z_][a-z_0-9]{0,127}"))throw invalid();
                operands.add(new Dist(name,vector(sf.getArguments(1).getValue(),g.functions)));}}
        if(operands.size()!=(hybrid?1:0))throw invalid();var dist=hybrid?operands.iterator().next():new Dist("",List.of());
        var md=Sha256Digests.sha256();md.update("PANGROVA-TEXT-ORIGINAL-QUERY-V1\0".getBytes(StandardCharsets.US_ASCII));md.update((byte)(hybrid?2:1));
        for(var v:List.of(id,text.toLowerCase(Locale.ROOT),term,dist.column())){var raw=v.getBytes(StandardCharsets.US_ASCII);md.update(ByteBuffer.allocate(2).putShort((short)raw.length).array());md.update(raw);}
        md.update(ByteBuffer.allocate(4).putShort((short)bm.getOutputLimit()).putShort((short)dist.vector().size()).array());
        for(var v:dist.vector())md.update(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(v).array());
        return ByteString.copyFrom(md.digest());
    }
    private static List<Float> vector(Expression expression,Map<Integer,String> names){
        var x=expression;
        if(x.hasCast()){var t=x.getCast().getType();if(!t.hasList()||!t.getList().getType().hasFp32()&&!t.getList().getType().hasFp64())throw invalid();x=x.getCast().getInput();}
        ArrayList<Float> out=new ArrayList<>();
        if(x.hasLiteral()&&x.getLiteral().hasList()){for(var v:x.getLiteral().getList().getValuesList())out.add(number(v));}
        else if(x.hasNested()&&x.getNested().hasList()){for(var el:x.getNested().getList().getValuesList())out.add(scalar(el));}
        else if(x.hasScalarFunction()&&Set.of("array","array_constructor","list_value").contains(names.getOrDefault(x.getScalarFunction().getFunctionReference(),""))){
            for(var v:x.getScalarFunction().getArgumentsList()){if(!v.hasValue())throw invalid();out.add(scalar(v.getValue()));}
        }else throw invalid();
        if(out.isEmpty()||out.size()>2048)throw invalid();return List.copyOf(out);
    }
    private static float scalar(Expression x){if(x.hasCast()){if(!x.getCast().getType().hasFp32()&&!x.getCast().getType().hasFp64())throw invalid();x=x.getCast().getInput();}if(!x.hasLiteral())throw invalid();return number(x.getLiteral());}
    private static float number(Expression.Literal n){float v;if(n.hasFp32())v=n.getFp32();else if(n.hasFp64())v=(float)n.getFp64();else if(n.hasI32())v=n.getI32();else if(n.hasI64())v=n.getI64();else throw invalid();
        if(!Float.isFinite(v))throw invalid();return v;}
    private static IllegalArgumentException invalid(){return NativeTextTaskEvidence.invalid();}
}
