package org.pangrova.protocol.catalog;

import com.google.protobuf.Message;
import io.substrait.proto.Expression;
import io.substrait.proto.Plan;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.Type;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.types.enums.PangrovaType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Executable private full-refresh read shape. Its original SQL owner supplies
 * the expected projection and typed predicate before compiling the inserted
 * query. The qualified Worker independently inspects the signed plan against
 * the actual SDK declaration (and reads the complete exact original roster).
 */
public final class MaterializationFullPlan {
    private static final String BOOLEAN="extension:io.substrait:functions_boolean";
    private static final String COMPARISON="extension:io.substrait:functions_comparison";
    private static final String AGGREGATE="extension:io.substrait:functions_aggregate_generic";
    private static final Set<String> COMPARISONS=Set.of("equal","not_equal","lt","lte","gt","gte");
    private static final Set<String> AGGREGATES=Set.of("count","sum0","min","max");
    private MaterializationFullPlan(){}

    public enum ComparisonOp {
        EQUAL,NOT_EQUAL,LT,LTE,GT,GTE;
        public ComparisonOp reverse(){return switch(this){case LT->GT;case LTE->GTE;case GT->LT;case GTE->LTE;default->this;};}
    }
    public enum BooleanOp {AND,OR}
    public sealed interface Predicate permits Comparison,Group{}
    public record Comparison(String column,ComparisonOp op,long literal) implements Predicate{
        public Comparison{if(column==null||column.isBlank()||op==null)throw denied();}
    }
    public record Group(BooleanOp op,List<Predicate> predicates) implements Predicate{
        public Group{
            if(op==null||predicates.size()<2||predicates.size()>64)throw denied();
            var normalized=new ArrayList<Predicate>();
            for(var predicate:predicates){
                if(predicate instanceof Group group&&group.op()==op)normalized.addAll(group.predicates());
                else normalized.add(predicate);
            }
            if(normalized.size()>64)throw denied();
            predicates=normalized.stream().distinct().sorted(java.util.Comparator.comparing(Object::toString)).toList();
        }
    }
    public static Predicate group(BooleanOp op,List<Predicate> predicates){
        if(predicates.size()<2)throw denied();
        var normalized=new Group(op,predicates);
        return normalized.predicates().size()==1?normalized.predicates().get(0):normalized;
    }

    /** Declared SQL shape, not a separately granted source. */
    public enum AggregateKind { GROUP, COUNT_STAR, COUNT, SUM, MIN, MAX }
    public record OutputColumn(String name,PangrovaType type,AggregateKind kind,String sourceColumn){
        public OutputColumn{
            if(name==null||name.isEmpty()||type==null||kind==null)throw denied();
            if(kind==AggregateKind.GROUP&&!name.equals(sourceColumn))throw denied();
            if(kind!=AggregateKind.GROUP&&kind!=AggregateKind.COUNT_STAR&&(sourceColumn==null||sourceColumn.isEmpty()))throw denied();
            if(kind==AggregateKind.COUNT_STAR&&sourceColumn!=null)throw denied();
        }
    }
    public record Grouped(List<String> grouping,List<OutputColumn> output){
        public Grouped{
            grouping=List.copyOf(grouping);
            output=List.copyOf(output);
            if(grouping.isEmpty()||grouping.size()>16||output.isEmpty()||output.size()>1024
                    ||new HashSet<>(grouping).size()!=grouping.size()
                    ||new HashSet<>(output.stream().map(OutputColumn::name).toList()).size()!=output.size())throw denied();
            var groups=output.stream().filter(column->column.kind()==AggregateKind.GROUP).map(OutputColumn::name).collect(java.util.stream.Collectors.toSet());
            if(groups.size()!=grouping.size()||!groups.containsAll(grouping))throw denied();
        }
        public boolean matches(Grouped other){
            return other!=null&&new HashSet<>(grouping).equals(new HashSet<>(other.grouping))&&output.equals(other.output);
        }
    }
    public record Expected(List<String> projection,Optional<Predicate> predicate,Optional<Grouped> grouped){
        public Expected{
            projection=List.copyOf(projection);
            predicate=java.util.Objects.requireNonNull(predicate);
            grouped=java.util.Objects.requireNonNull(grouped);
            if(projection.isEmpty()||projection.size()>1024||new HashSet<>(projection).size()!=projection.size())throw denied();
            if(grouped.isPresent()){
                var exact=grouped.get();
                if(!projection.equals(exact.output().stream().map(OutputColumn::name).toList()))throw denied();
            }
        }
        public Expected(List<String> projection,Optional<Predicate> predicate){this(projection,predicate,Optional.empty());}
    }

    public record Shape(List<String> physicalFields,List<Type> physicalTypes,Expected result,boolean directIdentity){
        public Shape{physicalFields=List.copyOf(physicalFields);physicalTypes=List.copyOf(physicalTypes);}
        public void require(ConnectorTableMetadata actual,Expected expected){
            boolean sameShape=result.projection().equals(expected.projection())
                    &&result.predicate().equals(expected.predicate())
                    &&result.grouped().isPresent()==expected.grouped().isPresent()
                    &&(result.grouped().isEmpty()||result.grouped().get().matches(expected.grouped().orElse(null)));
            if(!sameShape||!actual.columns().containsAll(physicalFields))throw denied();
            if(result.grouped().isEmpty()&&!actual.columns().containsAll(result.projection()))throw denied();
            // Exact original order matters: do not infer ordinals from the
            // requested output. A pruned physical roster is a subsequence.
            var selected=actual.columns().stream().filter(physicalFields::contains).toList();
            if(!selected.equals(physicalFields))throw denied();
            if(directIdentity&&physicalFields.equals(actual.columns()))return; // preserve the prior original full identity path
            var columns=actual.typedColumns();
            if(columns.size()!=actual.columns().size())throw denied();
            for(int i=0;i<physicalFields.size();i++){
                String field=physicalFields.get(i);var column=columns.get(actual.columns().indexOf(field));
                if(!column.name().equals(field)||!compatible(column.type(),physicalTypes.get(i)))throw denied();
            }
            result.predicate().ifPresent(p->requirePredicateFields(p,columns));
            if(result.grouped().isPresent())requireGroupedFields(actual,result.grouped().get());
        }
    }

    private static void requireGroupedFields(ConnectorTableMetadata actual,Grouped grouped){
        var columns=actual.typedColumns();
        if(columns.size()!=actual.columns().size())throw denied();
        var source=new HashMap<String,PangrovaType>();
        for(var column:columns)if(source.put(column.name(),column.type())!=null)throw denied();
        for(var output:grouped.output()){
            var type=output.type();
            switch(output.kind()){
                case GROUP -> { if(!type.equals(source.get(output.sourceColumn())))throw denied(); }
                case COUNT_STAR -> { if(type!=PangrovaType.BIGINT)throw denied(); }
                case COUNT -> { if(!source.containsKey(output.sourceColumn())||type!=PangrovaType.BIGINT)throw denied(); }
                case SUM -> {
                    if(source.get(output.sourceColumn())!=PangrovaType.BIGINT||type!=PangrovaType.BIGINT)throw denied();
                }
                case MIN,MAX -> { if(type!=source.get(output.sourceColumn()))throw denied(); }
            }
        }
    }

    public static Shape inspect(TaskRequest task){
        if (task.getSplitsCount() == 0) return MaterializationEmptyTaskContract.plan(task).shape();
        return inspect(task, task.getSplits(0).getSourceId(), ManagedReadPlan.parse(task.getSubstraitPlan()));
    }

    static Shape inspect(TaskRequest task, String source, Plan plan) {
        if(plan.getRelationsCount()!=1||!plan.getRelations(0).hasRoot()||plan.hasAdvancedExtensions()
                ||plan.getExtensionsCount()>64||plan.getExtensionUrnsCount()>3)throw denied();
        var root=plan.getRelations(0).getRoot();
        var relation=root.getInput();
        var output=task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getOutputHandle().getWriteColumnNamesList();
        // The established identity path needs no new executable function or
        // projection contract. Preserve every previous default invariant.
        if(relation.hasRead()&&!relation.getRead().hasFilter()&&!relation.getRead().getCommon().hasEmit()
                &&plan.getExtensionsCount()==0&&plan.getExtensionUrnsCount()==0){
            var read=relation.getRead();ManagedReadPlan.requireNamedTable(read,source);
            var schema=read.getBaseSchema();
            if(!plan.getUnknownFields().asMap().isEmpty()||!schema.hasStruct()||output.isEmpty()
                    ||!output.equals(root.getNamesList())||!output.equals(schema.getNamesList())
                    ||schema.getStruct().getTypesCount()!=output.size())throw denied();
            return new Shape(schema.getNamesList(),schema.getStruct().getTypesList(),new Expected(output,Optional.empty()),true);
        }
        strict(plan,0);
        var declaredFunctions=functions(plan);
        if(MaterializationGroupedPlan.containsAggregate(root.getInput())){
            var parsed=MaterializationGroupedPlan.inspect(root.getInput(),source,root.getNamesList(),declaredFunctions);
            var checker=new Checker(source,declaredFunctions);
            checker.fields=parsed.sourceFields();checker.types=parsed.sourceSchema().getStruct().getTypesList();
            var predicate=parsed.filter()==null?null:checker.predicate(parsed.filter(),parsed.sourceFields(),0);
            var used=new HashSet<>(checker.used);
            if(!union(used,parsed.aggregateFunctions()).equals(declaredFunctions.keySet()))throw denied();
            if(!output.equals(root.getNamesList()))throw denied();
            var grouped=new Grouped(parsed.grouped().grouping(),parsed.grouped().output().stream()
                    .map(column->new OutputColumn(column.name(),column.type(),
                            AggregateKind.valueOf(column.kind().name()),column.sourceColumn())).toList());
            var expected=new Expected(root.getNamesList(),Optional.ofNullable(predicate),Optional.of(grouped));
            return new Shape(parsed.sourceFields(),parsed.sourceSchema().getStruct().getTypesList(),expected,false);
        }
        var checker=new Checker(source,declaredFunctions);
        var selected=checker.visit(root.getInput(),0);
        if(checker.fields==null||!checker.used.equals(checker.functions.keySet())
                ||!selected.names.equals(root.getNamesList()))throw denied();
        if(!output.equals(selected.names))throw denied();
        return new Shape(checker.fields,checker.types,new Expected(selected.names,Optional.ofNullable(selected.predicate)),
                root.getInput().hasRead()&&selected.predicate==null&&selected.names.equals(checker.fields));
    }

    private record Layout(List<String> names,Predicate predicate){}
    private static final class Checker {
        private final String source;
        private final Map<Integer,String> functions;
        private final Set<Integer> used=new HashSet<>();
        private List<String> fields;
        private List<Type> types;
        private Checker(String source,Map<Integer,String> functions){this.source=source;this.functions=functions;}

        Layout visit(Rel rel,int depth){
            if(depth>4)throw denied();
            if(rel.hasRead()){
                var read=rel.getRead();
                ManagedReadPlan.requireNamedTable(read.toBuilder().clearFilter().build(),source);
                if(fields!=null||!read.getBaseSchema().hasStruct())throw denied();
                fields=List.copyOf(read.getBaseSchema().getNamesList());types=List.copyOf(read.getBaseSchema().getStruct().getTypesList());
                if(fields.isEmpty()||fields.size()>1024||fields.size()!=types.size()||new HashSet<>(fields).size()!=fields.size())throw denied();
                var predicate=read.hasFilter()?predicate(read.getFilter(),fields,0):null;
                return new Layout(emit(read.getCommon(),fields),predicate);
            }
            if(rel.hasFilter()){
                var filter=rel.getFilter();var input=visit(filter.getInput(),depth+1);
                if(input.predicate()!=null||!filter.hasCondition())throw denied();
                return new Layout(emit(filter.getCommon(),input.names()),predicate(filter.getCondition(),input.names(),0));
            }
            if(rel.hasProject()){
                var project=rel.getProject();var input=visit(project.getInput(),depth+1);
                if(project.getExpressionsCount()>1024)throw denied();
                var columns=new ArrayList<>(input.names());
                for(var expression:project.getExpressionsList())columns.add(input.names().get(field(expression,input.names().size())));
                return new Layout(emit(project.getCommon(),columns),input.predicate());
            }
            throw denied();
        }
        private Predicate predicate(Expression expression,List<String> names,int depth){
            if(depth>12)throw denied();
            if(expression.hasCast()){
                var cast=expression.getCast();
                if(!cast.getType().hasBool()||cast.getFailureBehavior()!=Expression.Cast.FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION)throw denied();
                return predicate(cast.getInput(),names,depth+1);
            }
            if(!expression.hasScalarFunction())throw denied();
            var call=expression.getScalarFunction();String name=functions.get(call.getFunctionReference());
            if(name==null||!call.getOutputType().hasBool()||call.getArgsCount()!=0
                    ||call.getArgumentsList().stream().anyMatch(arg->!arg.hasValue()))throw denied();
            used.add(call.getFunctionReference());
            var args=call.getArgumentsList().stream().map(arg->arg.getValue()).toList();
            if(("and".equals(name)||"or".equals(name))&&args.size()>=2&&args.size()<=64){
                // For a SQL WHERE, Calcite commonly lowers IS TRUE as
                // IS_NOT_NULL(x) AND x. Prove this exact same pair before
                // removing the wrapper. No arbitrary unary function survives.
                if(name.equals("and")&&args.size()==2){
                    if(isNotNullOf(args.get(0),args.get(1)))return predicate(args.get(1),names,depth+1);
                    if(isNotNullOf(args.get(1),args.get(0)))return predicate(args.get(0),names,depth+1);
                }
                return group(name.equals("and")?BooleanOp.AND:BooleanOp.OR,args.stream().map(e->predicate(e,names,depth+1)).toList());
            }
            if(!COMPARISONS.contains(name)||args.size()!=2)throw denied();
            boolean reverse=!args.get(0).hasSelection();
            var id=names.get(field(args.get(reverse?1:0),names.size()));
            var n=literal(args.get(reverse?0:1));
            if(!types.get(fields.indexOf(id)).hasI64())throw denied();
            var op=ComparisonOp.valueOf(name.toUpperCase(java.util.Locale.ROOT));
            return new Comparison(id,reverse?op.reverse():op,n);
        }
        private boolean isNotNullOf(Expression e,Expression expected){
            if(!e.hasScalarFunction())return false;
            var f=e.getScalarFunction();String n=functions.get(f.getFunctionReference());
            if(n==null||f.getArgumentsCount()!=1||f.getArgsCount()!=0||!f.getArguments(0).hasValue()
                    ||!f.getOutputType().hasBool())return false;
            var inner=f.getArguments(0).getValue();
            if(n.equals("is_not_null")&&inner.equals(expected)){used.add(f.getFunctionReference());return true;}
            if(n.equals("not")&&inner.hasScalarFunction()){
                var test=inner.getScalarFunction();
                if("is_null".equals(functions.get(test.getFunctionReference()))&&test.getArgumentsCount()==1
                        &&test.getArgsCount()==0&&test.getArguments(0).hasValue()&&test.getOutputType().hasBool()
                        &&test.getArguments(0).getValue().equals(expected)){
                    used.add(f.getFunctionReference());used.add(test.getFunctionReference());return true;
                }
            }
            return false;
        }
    }

    private static Set<Integer> union(Set<Integer> left,Set<Integer> right){
        var all=new HashSet<Integer>(left);all.addAll(right);return all;
    }

    private static int field(Expression e,int size){
        if(!e.hasSelection()||!e.getSelection().hasRootReference()||!e.getSelection().hasDirectReference()
                ||!e.getSelection().getDirectReference().hasStructField())throw denied();
        var f=e.getSelection().getDirectReference().getStructField();
        if(f.hasChild()||f.getField()<0||f.getField()>=size)throw denied();
        return f.getField();
    }

    private static long literal(Expression e){
        if(e.hasCast()){
            var c=e.getCast();
            if(!c.getType().hasI64()||!c.getInput().hasLiteral()
                    ||c.getFailureBehavior()!=Expression.Cast.FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION)throw denied();
            return literal(c.getInput());
        }
        if(!e.hasLiteral())throw denied();
        var l=e.getLiteral();
        if(l.hasI64()&&l.toBuilder().clearI64().build().equals(Expression.Literal.getDefaultInstance()))return l.getI64();
        if(l.hasI32()&&l.toBuilder().clearI32().build().equals(Expression.Literal.getDefaultInstance()))return l.getI32();
        throw denied();
    }

    private static List<String> emit(RelCommon common,List<String> fields){
        if(!common.hasEmit())return List.copyOf(fields);
        var result=new ArrayList<String>();
        for(int ordinal:common.getEmit().getOutputMappingList()){
            if(ordinal<0||ordinal>=fields.size())throw denied();result.add(fields.get(ordinal));
        }
        if(result.isEmpty())throw denied();return List.copyOf(result);
    }

    static Map<Integer,String> functions(Plan plan){
        var urns=new HashMap<Integer,String>();
        for(var urn:plan.getExtensionUrnsList()){
            if(!Set.of(BOOLEAN,COMPARISON,AGGREGATE).contains(urn.getUrn())||urns.put(urn.getExtensionUrnAnchor(),urn.getUrn())!=null)throw denied();
        }
        var map=new HashMap<Integer,String>();
        for(var ext:plan.getExtensionsList()){
            if(!ext.hasExtensionFunction())throw denied();var f=ext.getExtensionFunction();var name=f.getName().split(":",-1);
            if(name.length!=2)throw denied();
            var urn=urns.get(f.getExtensionUrnReference());var kind=name[0];var signature=name[1];
            boolean wellFormed=signature.isEmpty()||signature.matches("[a-z0-9]+(_[a-z0-9]+)*");
            boolean allowed=wellFormed&&(COMPARISONS.contains(kind)&&COMPARISON.equals(urn)
                    ||Set.of("and","or","not").contains(kind)&&BOOLEAN.equals(urn)
                    ||Set.of("is_null","is_not_null").contains(kind)&&COMPARISON.equals(urn)
                    ||AGGREGATES.contains(kind)&&AGGREGATE.equals(urn));
            if(!allowed||map.put(f.getFunctionAnchor(),kind)!=null)throw denied();
        }
        return Map.copyOf(map);
    }

    // Reject unknown executable fields, custom functions, non-standard types,
    // hidden projections, and advisory filters throughout the signed plan.
    private static void strict(Message m,int depth){
        if(depth>52||!m.getUnknownFields().asMap().isEmpty())throw denied();
        for(var e:m.getAllFields().entrySet()){
            var name=e.getKey().getName();
            if(Set.of("advanced_extension","advanced_extensions","hint","extension_uri","options","mask_expression",
                    "type_variation_reference","best_effort_filter").contains(name))throw denied();
            if(e.getValue() instanceof Message child)strict(child,depth+1);
            else if(e.getValue() instanceof List<?> list)for(var value:list)if(value instanceof Message child)strict(child,depth+1);
        }
    }

    static boolean compatible(PangrovaType actual,Type type){
        return switch(actual){
            case BOOLEAN->type.hasBool();case TINYINT->type.hasI8();case SMALLINT->type.hasI16();case INTEGER->type.hasI32();
            case BIGINT->type.hasI64();case FLOAT->type.hasFp32();case DOUBLE->type.hasFp64();case VARCHAR->type.hasString();
            case DATE->type.hasDate();case VARBINARY->type.hasBinary();case UUID->type.hasUuid();
            default->false; // unsupported projected typed shapes stay closed, including parameterized decimal coercion
        };
    }

    private static void requirePredicateFields(Predicate p,List<ConnectorTableMetadata.Column> columns){
        if(p instanceof Comparison c){
            if(columns.stream().noneMatch(field->field.name().equals(c.column())&&field.type()==PangrovaType.BIGINT))throw denied();
        }else if(p instanceof Group g)for(var term:g.predicates())requirePredicateFields(term,columns);
        else throw denied();
    }
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Changed original private FULL materialization plan");}
}
