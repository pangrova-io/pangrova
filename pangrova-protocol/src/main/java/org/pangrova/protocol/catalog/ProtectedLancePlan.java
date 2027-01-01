package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.*;
import java.util.*;

/** Re-prove policy effects from the executable Substrait tree, not SQL text, names or the plan digest alone. */
public final class ProtectedLancePlan {
    private ProtectedLancePlan(){}
    public record Operand(String name,int id,long value){}
    private enum Kind {ROW, RAW, HIDDEN, REQUEST, POSITION, CONSTANT}
    private record Column(Kind kind,long value) {
        Column(Kind kind){this(kind,0);}
    }
    private record Relation(List<Column> columns,boolean authorized,boolean data,boolean requests,boolean joined){}
    public static void require(ByteString bytes,String source,int mode,Map<String,Integer> fields,Operand row,Optional<Operand> mask){
        if(fields.isEmpty() || !Objects.equals(fields.get(row.name()),row.id()) ||
                mask.isPresent() && !Objects.equals(fields.get(mask.get().name()),mask.get().id()))throw denied();
        var plan=ManagedReadPlan.parse(bytes);
        if(plan.getRelationsCount()!=1 || !plan.getRelations(0).hasRoot() || plan.hasAdvancedExtensions()
                || !plan.getUnknownFields().asMap().isEmpty())throw denied();
        var urn=new HashMap<Integer,String>();for(var u:plan.getExtensionUrnsList())
            if(urn.put(u.getExtensionUrnAnchor(),u.getUrn())!=null)throw denied();
        var funcs=new HashMap<Integer,String>();
        for(var e:plan.getExtensionsList()){
            if(!e.hasExtensionFunction())throw denied();var f=e.getExtensionFunction();var n=f.getName().split(":",2)[0];
            var space=urn.get(f.getExtensionUrnReference());
            if(!("equal".equals(n)&&"extension:io.substrait:functions_comparison".equals(space))
                    && !("and".equals(n)&&"extension:io.substrait:functions_boolean".equals(space))
                    || funcs.put(f.getFunctionAnchor(),n)!=null)throw denied();
        }
        var root=plan.getRelations(0).getRoot();var result=new Checker(source,mode,fields,row,funcs).visit(root.getInput(),0);
        if(!result.authorized() || !result.data() || result.requests() || root.getNamesCount()!=result.columns().size())throw denied();
        // The Blob test is a scalar SELECT, not an extent resolver, range read or arbitrary media projection.
        if(mode==2){
            if(result.joined() || result.columns().size()!=1 || result.columns().get(0).kind()!=Kind.ROW)throw denied();
        }else{
            if(mode!=1 || !root.getInput().hasSort() || mask.isEmpty() || !result.joined() || result.columns().size()!=3
                    || result.columns().get(0).kind()!=Kind.ROW || !result.columns().get(1).equals(new Column(Kind.CONSTANT,mask.get().value()))
                    || result.columns().get(2).kind()!=Kind.POSITION)throw denied();
        }
    }
    /** Exact columns requested by the actual lowered ReadRel, including the protected row identity.
     * Never load a Blob payload to implement a scalar projection. */
    public static List<String> physicalProjection(ByteString bytes,String source,int mode,Map<String,Integer> fields,String row){
        var work=new ArrayDeque<Rel>();work.add(ManagedReadPlan.parse(bytes).getRelations(0).getRoot().getInput());
        List<String> found=null;
        while(!work.isEmpty()){
            var r=work.remove();
            if(r.hasRead()){
                var read=r.getRead();if(read.hasVirtualTable())continue;
                if(found!=null || !read.hasNamedTable() || !String.join(".",read.getNamedTable().getNamesList()).equals(source))throw denied();
                found=List.copyOf(NativeDatasetReadPlanCodec.physicalReadFields(read));
            }else if(r.hasProject())work.add(r.getProject().getInput());
            else if(r.hasSort())work.add(r.getSort().getInput());
            else if(r.hasFilter())work.add(r.getFilter().getInput());
            else if(r.hasJoin()){work.add(r.getJoin().getLeft());work.add(r.getJoin().getRight());}
            else throw denied();
        }
        if(found==null || found.isEmpty() || found.size()>256 || found.size()!=new HashSet<>(found).size()
                || !found.contains(row) || mode==2 && !found.equals(List.of(row))
                || mode==1 && (!found.contains("$pangrova$stable_row_id") || !found.stream().allMatch(n->fields.containsKey(n)||n.equals("$pangrova$stable_row_id")))) throw denied();
        return found;
    }
    private record Checker(String source,int mode,Map<String,Integer> fields,Operand predicate,Map<Integer,String> functions){
        Relation visit(Rel node,int depth){
            if(depth>32 || !node.getUnknownFields().asMap().isEmpty())throw denied();
            if(node.hasRead()){
                var r=node.getRead();if(r.hasAdvancedExtension() || r.hasBestEffortFilter() || r.hasProjection())throw denied();
                var schema=r.getBaseSchema();var names=org.pangrova.protocol.substrait.SubstraitRelationLayout.topLevelNames(schema);
                if(names.size()!=schema.getStruct().getTypesCount() || names.isEmpty() || names.size()>257
                        || new HashSet<>(names).size()!=names.size())throw denied();
                if(r.hasVirtualTable()){
                    if(mode!=1 || r.hasFilter() || names.size()!=2 || schema.getStruct().getTypesList().stream().anyMatch(t->!t.hasI64()))throw denied();
                    var v=r.getVirtualTable();int count=v.getValuesCount()+v.getExpressionsCount();
                    if(count<1 || count>4096 || v.getValuesCount()!=0 && v.getExpressionsCount()!=0)throw denied();
                    int pos=0;
                    for(var pair:v.getValuesList()){
                        if(pair.getFieldsCount()!=2)throw denied();pair(pair.getFields(0),pair.getFields(1),++pos);
                    }
                    for(var pair:v.getExpressionsList()){
                        if(pair.getFieldsCount()!=2 || !pair.getFields(0).hasLiteral() || !pair.getFields(1).hasLiteral())throw denied();
                        pair(pair.getFields(0).getLiteral(),pair.getFields(1).getLiteral(),++pos);
                    }
                    return emit(r.getCommon(),new Relation(List.of(new Column(Kind.REQUEST),new Column(Kind.POSITION)),false,false,true,false));
                }
                if(!r.hasNamedTable() || r.getNamedTable().hasAdvancedExtension() || !String.join(".",r.getNamedTable().getNamesList()).equals(source))throw denied();
                var cols=new ArrayList<Column>();
                for(int i=0;i<names.size();i++){
                    var name=names.get(i);
                    if(mode==1 && name.equals("$pangrova$stable_row_id") && schema.getStruct().getTypes(i).hasI64())cols.add(new Column(Kind.HIDDEN));
                    else if(!fields.containsKey(name))throw denied();
                    else if(name.equals(predicate.name())){if(!schema.getStruct().getTypes(i).hasI64())throw denied();cols.add(new Column(Kind.ROW));}
                    else cols.add(new Column(Kind.RAW));
                }
                return emit(r.getCommon(),new Relation(cols,r.hasFilter() && guarded(r.getFilter(),cols,0),true,false,false));
            }
            if(node.hasFilter()){
                var r=node.getFilter();var in=visit(r.getInput(),depth+1);
                if(r.hasAdvancedExtension()||!in.data()||in.requests()||!guarded(r.getCondition(),in.columns(),0))throw denied();
                return emit(r.getCommon(),new Relation(in.columns(),true,true,false,in.joined()));
            }
            if(node.hasProject()){
                var r=node.getProject();var in=visit(r.getInput(),depth+1);if(r.hasAdvancedExtension())throw denied();
                var out=new ArrayList<>(in.columns());for(var e:r.getExpressionsList())out.add(value(e,in.columns()));
                if(out.size()>1024)throw denied();
                return emit(r.getCommon(),new Relation(out,in.authorized(),in.data(),in.requests(),in.joined()));
            }
            if(node.hasJoin()){
                var r=node.getJoin();if(mode!=1 || r.hasPostJoinFilter() || r.hasAdvancedExtension()
                        || r.getType()!=JoinRel.JoinType.JOIN_TYPE_INNER)throw denied();
                var a=visit(r.getLeft(),depth+1);var b=visit(r.getRight(),depth+1);
                if(a.requests()==b.requests() || a.data()==b.data() || !((a.data()?a:b).authorized()) || a.joined()||b.joined())throw denied();
                var all=new ArrayList<>(a.columns());all.addAll(b.columns());var c=binary(r.getExpression(),"equal");
                var l=value(c.get(0),all).kind();var t=value(c.get(1),all).kind();
                if(!(l==Kind.HIDDEN && t==Kind.REQUEST || t==Kind.HIDDEN && l==Kind.REQUEST))throw denied();
                return emit(r.getCommon(),new Relation(all,true,true,false,true));
            }
            if(node.hasSort()){
                var s=node.getSort();var in=visit(s.getInput(),depth+1);if(s.hasAdvancedExtension()||!in.authorized()||s.getSortsCount()!=1)throw denied();
                var order=s.getSorts(0);var k=value(order.getExpr(),in.columns()).kind();
                if(order.hasComparisonFunctionReference()||order.getDirection()!=SortField.SortDirection.SORT_DIRECTION_ASC_NULLS_FIRST
                        && order.getDirection()!=SortField.SortDirection.SORT_DIRECTION_ASC_NULLS_LAST||k!=(mode==1?Kind.POSITION:Kind.ROW))throw denied();
                return emit(s.getCommon(),in);
            }
            throw denied();
        }
        private void pair(Expression.Literal id,Expression.Literal ordinal,int pos){
            if(!id.hasI64()||!ordinal.hasI64()||id.getI64()<0||ordinal.getI64()!=pos)throw denied();
        }
        private List<Expression> binary(Expression exp,String name){
            if(!exp.hasScalarFunction())throw denied();var f=exp.getScalarFunction();
            if(!name.equals(functions.get(f.getFunctionReference()))||f.getArgumentsCount()!=2||f.getOptionsCount()!=0
                    || !f.getOutputType().hasBool()||f.getArgumentsList().stream().anyMatch(a->!a.hasValue()))throw denied();
            return List.of(f.getArguments(0).getValue(),f.getArguments(1).getValue());
        }
        private boolean guarded(Expression e,List<Column> cols,int d){
            if(d>8 || !e.hasScalarFunction())throw denied();
            if("and".equals(functions.get(e.getScalarFunction().getFunctionReference()))){
                var args=binary(e,"and");return guarded(args.get(0),cols,d+1)&&guarded(args.get(1),cols,d+1);
            }
            var args=binary(e,"equal");var l=value(args.get(0),cols);var r=value(args.get(1),cols);var required=new Column(Kind.CONSTANT,predicate.value());
            if(!(l.kind()==Kind.ROW && r.equals(required) || r.kind()==Kind.ROW && l.equals(required)))throw denied();
            return true;
        }
        private Column value(Expression e,List<Column> cols){
            if(e.hasLiteral() && e.getLiteral().hasI64())return new Column(Kind.CONSTANT,e.getLiteral().getI64());
            if(!e.hasSelection() || !e.getSelection().hasRootReference()||!e.getSelection().hasDirectReference()
                    || !e.getSelection().getDirectReference().hasStructField())throw denied();
            var f=e.getSelection().getDirectReference().getStructField();if(f.hasChild() || f.getField()<0 || f.getField()>=cols.size())throw denied();
            return cols.get(f.getField());
        }
        private Relation emit(RelCommon c,Relation in){
            if(c.hasAdvancedExtension()||c.hasHint())throw denied();
            if(!c.hasEmit())return in;var out=new ArrayList<Column>();
            for(int n:c.getEmit().getOutputMappingList()){if(n<0||n>=in.columns().size()||out.size()>=512)throw denied();out.add(in.columns().get(n));}
            return new Relation(out,in.authorized(),in.data(),in.requests(),in.joined());
        }
    }
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Executable plan does not enforce the selected protected Lance policy");}
}
