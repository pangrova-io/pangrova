package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.AggregateRel;
import io.substrait.proto.AggregationPhase;
import io.substrait.proto.Expression;
import io.substrait.proto.FilterRel;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.Plan;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Rel;
import io.substrait.proto.SetRel;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationIntervalTaskContractTest {
    private static final UUID GENERATION=new UUID(3,4);
    private static final String BASE="__pangrova_mat_"+GENERATION.toString().replace("-","");
    private static final ByteString DIGEST=ProtocolChecksums.sha256(new byte[]{1}).getDigest();
    private static final Type BOOLEAN=Type.newBuilder().setBool(Type.Boolean.newBuilder()
            .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
    private static final int AND=1,OR=2,NOT=3,IS_NULL=4,IS_NOT_NULL=5,EQUAL=6,COUNT=7;
    private static final Map<Integer,Extension> EXTENSIONS=Map.of(
            AND,new Extension("extension:io.substrait:functions_boolean","and:"),
            OR,new Extension("extension:io.substrait:functions_boolean","or:"),
            NOT,new Extension("extension:io.substrait:functions_boolean","not:"),
            IS_NULL,new Extension("extension:io.substrait:functions_comparison","is_null:i64"),
            IS_NOT_NULL,new Extension("extension:io.substrait:functions_comparison","is_not_null:i64"),
            EQUAL,new Extension("extension:io.substrait:functions_comparison","equal:i64_i64"),
            COUNT,new Extension("extension:io.substrait:functions_aggregate_generic","count:"));
    private record Extension(String urn,String name){}

    private static final class Expressions {
        private final Set<Integer> used=new LinkedHashSet<>();

        Expression field(int ordinal){return Expression.newBuilder()
                .setSelection(Expression.FieldReference.newBuilder().setRootReference(Expression.FieldReference.RootReference.getDefaultInstance())
                        .setDirectReference(Expression.ReferenceSegment.newBuilder().setStructField(
                                Expression.ReferenceSegment.StructField.newBuilder().setField(ordinal)))).build();}
        Expression literal(long value){return Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(value)).build();}
        Expression call(int anchor,Expression... args){
            used.add(anchor);
            var b=Expression.ScalarFunction.newBuilder().setFunctionReference(anchor).setOutputType(BOOLEAN);
            for(var arg:args)b.addArguments(FunctionArgument.newBuilder().setValue(arg));
            return Expression.newBuilder().setScalarFunction(b).build();
        }
        Expression affected(List<List<String>> keys){
            var terms=new ArrayList<Expression>();
            for(var key:keys){
                if(key.size()!=1)throw new IllegalArgumentException("one column test fixture");
                String value=key.get(0);
                terms.add(value==null?call(IS_NULL,field(0))
                        :call(AND,call(IS_NOT_NULL,field(0)),call(EQUAL,field(0),literal(Long.parseLong(value)))));
            }
            if(terms.size()==1)return terms.get(0);
            return call(OR,terms.toArray(Expression[]::new));
        }
        void addExtensions(Plan.Builder plan){
            var urns=new ArrayList<String>();
            if(used.stream().anyMatch(anchor->EXTENSIONS.get(anchor).urn().contains("functions_boolean"))){
                urns.add("extension:io.substrait:functions_boolean");
            }
            if(used.stream().anyMatch(anchor->EXTENSIONS.get(anchor).urn().contains("functions_comparison"))){
                urns.add("extension:io.substrait:functions_comparison");
            }
            if(used.contains(COUNT)){
                urns.add("extension:io.substrait:functions_aggregate_generic");
            }
            for(int i=0;i<urns.size();i++)plan.addExtensionUrns(SimpleExtensionURN.newBuilder()
                    .setExtensionUrnAnchor(i+1).setUrn(urns.get(i)));
            for(var anchor:used){
                var extension=EXTENSIONS.get(anchor);
                int urn=urns.indexOf(extension.urn())+1;
                plan.addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                        SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setFunctionAnchor(anchor)
                                .setExtensionUrnReference(urn).setName(extension.name())));
            }
        }
    }

    @Test void originalTwoRoleTaskCannotFallBackToSingleSourceAuthority()throws Exception{
        var task=task();var approval=approval(task);
        var selected=MaterializationIntervalTaskContract.selected(task,approval);
        assertThat(selected.baseGeneration()).isEqualTo(GENERATION);
        assertThat(MaterializationTaskContract.selected(task,approval).tableUuid()).isEqualTo(new UUID(31,41));
        assertThat(SubmitTaskRequest.decode(SubmitTaskRequest.from(task).encode(approval)).taskApproval()).isEqualTo(approval);
        var roles=MaterializationIntervalTaskContract.roles(task);
        assertThat(roles.base()).hasSize(1);
        assertThat(roles.target()).hasSize(1);
        assertThat(roles.partitionFilter()).isEmpty();
        assertThat(roles.keyedFilter()).isEmpty();
        assertThatThrownBy(()->MaterializationTaskContract.nativePrefix(task)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationTaskContract.dependencyPrefix(task)).isInstanceOf(IllegalArgumentException.class);
        for(var changed:List.of(task.toBuilder().clearSplits().addSplits(task.getSplits(1)).addSplits(task.getSplits(0)).build(),
                task.toBuilder().addSplits(task.getSplits(1)).build(),task.toBuilder().clearSplits().addSplits(task.getSplits(0)).build())){
            assertThatThrownBy(()->MaterializationTaskContract.require(changed,approval)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test void exactPartitionReplacementDoesNotAliasAppendAuthority()throws Exception{
        var original=task();
        var next=MaterializationPartitionComplementTest.plan(Plan.parseFrom(original.getSubstraitPlan()).toBuilder());
        var set=next.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getSetBuilder();
        var base=set.getInputs(0);
        set.setInputs(0,Rel.newBuilder().setFilter(FilterRel.newBuilder().setInput(base)
                .setCondition(MaterializationPartitionComplementTest.complement())));
        var partitioned=withPlan(original,next.build());
        var qualified=MaterializationIntervalTaskContract.selected(partitioned,approval(partitioned,2));
        assertThat(qualified.mode()).isEqualTo(ChangeSetMode.PARTITION_REPLACE);
        assertThat(MaterializationIntervalTaskContract.roles(partitioned).partitionFilter()).isPresent();
        assertThat(MaterializationIntervalTaskContract.roles(partitioned).keyedFilter()).isEmpty();
        assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(partitioned,approval(partitioned,1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(original,approval(original,2))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test void keyedAndCdcDualPredicatesBindExactMembershipAndRejectForeignOrMalformedPlans()throws Exception{
        var keys=java.util.Arrays.asList(java.util.Collections.<String>singletonList(null),List.<String>of("17"));
        var keyed=keyedTask(keys);
        var roles=MaterializationIntervalTaskContract.roles(keyed);
        assertThat(roles.keyedFilter()).isPresent();
        assertThat(roles.partitionFilter()).isEmpty();
        for(var mode:List.of(ChangeSetMode.AFFECTED_KEY,ChangeSetMode.CDC)){
            var selected=MaterializationIntervalTaskContract.selected(keyed,approval(keyed,mode,keys));
            assertThat(selected.mode()).isEqualTo(mode);
            assertThat(selected.grouped()).isEqualTo(grouped(keyed,mode,keys));
            MaterializationIntervalTaskContract.requireKeyedPlan(roles,mode,grouped(keyed,mode,keys));
        }
        for(var mode:List.of(ChangeSetMode.AFFECTED_KEY,ChangeSetMode.CDC)){
            assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(keyed,approval(keyed,mode,keys,false,mode)))
                    .isInstanceOf(IllegalArgumentException.class);
            var foreign=mode==ChangeSetMode.AFFECTED_KEY?ChangeSetMode.CDC:ChangeSetMode.AFFECTED_KEY;
            assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(keyed,approval(keyed,mode,keys,true,foreign)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(keyed,
                    approval(keyed,mode,List.of(List.of("99"))))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(keyed,
                    approval(keyed,mode,List.of(List.of("17"),List.of("23"))))).isInstanceOf(IllegalArgumentException.class);
        }
        // An unfiltered two-read plan is not a keyed interval.
        assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(task(),approval(task(),3,keys)))
                .isInstanceOf(IllegalArgumentException.class);
        // A target filter without the base complement is refused.
        var swapped=withoutBaseFilter(keyed);
        assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(swapped,approval(swapped,3,keys)))
                .isInstanceOf(IllegalArgumentException.class);
        // Both predicates must be the exact membership and its complement.
        var same=withConditions(keyed,keys,true,true);
        assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(same,approval(same,3,keys)))
                .isInstanceOf(IllegalArgumentException.class);
        var wider=replaceTarget(keyed,List.<List<String>>of(List.of("17")));
        assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(wider,approval(wider,3,keys)))
                .isInstanceOf(IllegalArgumentException.class);
        for(var invalid:List.of(0,5,255))
            assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(keyed,approval(keyed,invalid,keys)))
                    .isInstanceOf(IllegalArgumentException.class);
    }

    private static TaskRequest task()throws IOException{
        var original=IcebergWriteTaskContractTest.task(1);var target=IcebergReadTaskContractTest.split("target");
        String source="warehouse.__pangrova_materializations."+BASE;String root="s3://bucket/warehouse/base";
        String uri=root+"/data/base.parquet";
        var file=target.getFileDetail().toBuilder();file.getIcebergBuilder().setSnapshotId(71);
        var unbound=DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("iceberg",source,"71",
                uri,uri,0,380,Map.of(),file.build()));
        DataSplit base=ExactSourceReadContract.attachIceberg(unbound.toBuilder().setCatalog(target.getCatalog()).build(),
                new ExactObjectRevision(StorageType.S3,"18".repeat(32),"warehouse/base/data/base.parquet","base-original",380),root);
        var plan=Plan.parseFrom(original.getSubstraitPlan());var read=plan.getRelations(0).getRoot().getInput().getRead().toBuilder().clearVirtualTable();
        var baseRead=read.clone().getNamedTableBuilder().addAllNames(List.of("warehouse","__pangrova_materializations",BASE)).build();
        var rb=read.clone().setNamedTable(baseRead);
        var rt=read.clone();rt.getNamedTableBuilder().addAllNames(List.of("warehouse","raw","events"));
        var set=SetRel.newBuilder().setOp(SetRel.SetOp.SET_OP_UNION_ALL)
                .addInputs(Rel.newBuilder().setRead(rb)).addInputs(Rel.newBuilder().setRead(rt));
        var next=plan.toBuilder();next.getRelationsBuilder(0).getRootBuilder().addNames("id").getInputBuilder().setSet(set);
        var bytes=next.build().toByteString();
        var task=original.toBuilder().setSubstraitPlan(bytes).setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes)).addSplits(base).addSplits(target);
        task.getResourceGrantBuilder().setObjectStoreReadBytes(1_048_576).setObjectStoreWriteBytes(1_048_576);
        task.getExecutionOptionsBuilder().getWriteBuilder().setTargetTable("warehouse.__pangrova_materializations."
                +MaterializationTaskContract.candidate(original.getAttempt().getQueryOrJobId())).getOutputBindingBuilder().getConnectorBuilder().setCatalog(target.getCatalog());
        return task.build();
    }

    private static TaskRequest keyedTask(List<List<String>> keys)throws IOException{
        var original=task();
        var plan=Plan.parseFrom(original.getSubstraitPlan()).toBuilder();
        var set=plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getSetBuilder();
        var baseRead=set.getInputs(0).getRead().toBuilder()
                .setBaseSchema(outputSchema()).build();
        var rawRead=set.getInputs(1).getRead().toBuilder()
                .setBaseSchema(sourceSchema()).build();
        var sourceRead=Rel.newBuilder().setRead(rawRead).build();
        var expressions=new Expressions();
        var target=expressions.affected(keys);
        var base=expressions.call(NOT,target);
        var targetFilter=Rel.newBuilder().setFilter(FilterRel.newBuilder().setInput(sourceRead).setCondition(target)).build();
        set.setInputs(0,Rel.newBuilder().setFilter(FilterRel.newBuilder()
                        .setInput(Rel.newBuilder().setRead(baseRead)).setCondition(base)))
                .setInputs(1,groupedTarget(expressions,targetFilter));
        expressions.addExtensions(plan);
        plan.getRelationsBuilder(0).getRootBuilder().clearNames().addNames("id").addNames("total");
        return withOutput(withTaskPlan(original,plan.build()),List.of("id","total"));
    }

    private static NamedStruct outputSchema(){
        return NamedStruct.newBuilder().addNames("id").addNames("total").setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
    }
    private static NamedStruct sourceSchema(){
        return NamedStruct.newBuilder().addNames("id").addNames("amount").setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
    }
    private static Rel groupedTarget(Expressions expressions,Rel filteredSource){
        expressions.used.add(COUNT);
        var count=AggregateRel.Measure.newBuilder().setMeasure(io.substrait.proto.AggregateFunction.newBuilder()
                .setFunctionReference(COUNT)
                .setPhase(AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_RESULT)
                .setInvocation(io.substrait.proto.AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_ALL)
                .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder()
                        .setLiteral(Expression.Literal.newBuilder().setBoolean(true))))
                .setOutputType(Type.newBuilder().setI64(Type.I64.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED))));
        return Rel.newBuilder().setAggregate(AggregateRel.newBuilder().setInput(filteredSource)
                .addGroupings(AggregateRel.Grouping.newBuilder().addExpressionReferences(0))
                .addGroupingExpressions(expressions.field(0))
                .addMeasures(count)).build();
    }
    private static TaskRequest withOutput(TaskRequest task,List<String> names){
        var execution=task.getExecutionOptions().toBuilder();
        var write=execution.getWriteBuilder();
        var binding=write.getOutputBindingBuilder();
        var connector=binding.getConnectorBuilder();
        connector.getOutputHandleBuilder().clearWriteColumnNames().addAllWriteColumnNames(names);
        return task.toBuilder().setExecutionOptions(execution.build()).build();
    }

    private static TaskRequest withoutBaseFilter(TaskRequest keyed)throws IOException{
        var plan=Plan.parseFrom(keyed.getSubstraitPlan());
        var set=plan.getRelations(0).getRoot().getInput().getSet();
        var baseRead=set.getInputs(0).getFilter().getInput().getRead();
        var grouped=set.getInputs(1);
        var b=plan.toBuilder();
        var out=b.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getSetBuilder();
        out.setInputs(0,Rel.newBuilder().setRead(baseRead)).setInputs(1,grouped);
        return withTaskPlan(keyed,b.build());
    }

    private static TaskRequest withConditions(TaskRequest keyed,List<List<String>> keys,boolean baseAffected,boolean targetAffected)throws IOException{
        var plan=Plan.parseFrom(keyed.getSubstraitPlan()).toBuilder();
        var set=plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getSetBuilder();
        var baseRead=set.getInputs(0).getFilter().getInput().getRead().toBuilder();
        var targetFilter=set.getInputs(1).getAggregate().getInput().getFilter();
        var rawRead=targetFilter.getInput().getRead().toBuilder();
        var expressions=new Expressions();
        var affected=expressions.affected(keys);
        var base=baseAffected?affected:expressions.call(NOT,affected);
        var target=targetAffected?affected:expressions.call(NOT,affected);
        expressions.addExtensions(plan);
        var baseFilter=Rel.newBuilder().setFilter(FilterRel.newBuilder()
                .setInput(Rel.newBuilder().setRead(baseRead)).setCondition(base)).build();
        var targetFilterRel=Rel.newBuilder().setFilter(FilterRel.newBuilder()
                .setInput(Rel.newBuilder().setRead(rawRead)).setCondition(target)).build();
        set.setInputs(0,baseFilter).setInputs(1,groupedTarget(expressions,targetFilterRel));
        return withTaskPlan(keyed,plan.build());
    }

    private static TaskRequest replaceTarget(TaskRequest keyed,List<List<String>> planKeys)throws IOException{
        var plan=Plan.parseFrom(keyed.getSubstraitPlan()).toBuilder();
        var set=plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getSetBuilder();
        var baseRead=set.getInputs(0).getFilter().getInput().getRead().toBuilder();
        var rawRead=set.getInputs(1).getAggregate().getInput().getFilter().getInput().getRead().toBuilder();
        var expressions=new Expressions();
        var target=expressions.affected(planKeys);
        var base=expressions.call(NOT,target);
        expressions.addExtensions(plan);
        var baseFilter=Rel.newBuilder().setFilter(FilterRel.newBuilder()
                .setInput(Rel.newBuilder().setRead(baseRead)).setCondition(base)).build();
        var targetFilterRel=Rel.newBuilder().setFilter(FilterRel.newBuilder()
                .setInput(Rel.newBuilder().setRead(rawRead)).setCondition(target)).build();
        set.setInputs(0,baseFilter).setInputs(1,groupedTarget(expressions,targetFilterRel));
        return withTaskPlan(keyed,plan.build());
    }

    private static TaskRequest withPlan(TaskRequest original,Plan plan){
        return withTaskPlan(original,plan);
    }

    private static TaskRequest withTaskPlan(TaskRequest original,Plan plan){
        var bytes=plan.toByteString();
        return original.toBuilder().setSubstraitPlan(bytes).setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes)).build();
    }

    private static ByteString approval(TaskRequest task)throws IOException{return approval(task,1,null);}
    private static ByteString approval(TaskRequest task,int mode)throws IOException{return approval(task,mode,null);}
    private static ByteString approval(TaskRequest task,ChangeSetMode mode,List<List<String>> keys)throws IOException{
        return approval(task,tag(mode),keys);
    }
    private static ByteString approval(TaskRequest task,ChangeSetMode mode,List<List<String>> keys,boolean withGrouped,ChangeSetMode grouped)throws IOException{
        return approval(task,tag(mode),keys,withGrouped,tag(grouped));
    }
    private static ByteString approval(TaskRequest task,int mode,List<List<String>> keys)throws IOException{
        return approval(task,mode,keys,true,mode);
    }
    private static int tag(ChangeSetMode mode){
        return switch(mode){case APPEND_ONLY->1;case PARTITION_REPLACE->2;case AFFECTED_KEY->3;case CDC->4;};
    }
    private static ByteString approval(TaskRequest task,int mode,List<List<String>> keys,boolean withGrouped,int groupedMode)throws IOException{
        var bytes=new ByteArrayOutputStream();var out=new DataOutputStream(bytes);
        MaterializationIntervalTaskContract.prefix(task).writeTo(out);out.writeLong(2);out.writeLong(1);
        DIGEST.writeTo(out);out.writeLong(9);out.writeLong(8);DIGEST.writeTo(out);DIGEST.writeTo(out);
        out.writeByte(mode);
        if(withGrouped){
            var grouped=grouped(task,modeOf(groupedMode),keys==null?List.of(List.of("17")):keys);
            if(grouped!=null)grouped.write(out);
        }
        out.writeLong(3);out.writeLong(4);out.writeLong(91-1);
        endpoint(out,11,21,71,"__pangrova_materializations",BASE);
        endpoint(out,12,22,91,"raw","events");
        text(out,"warehouse");text(out,"iceberg-inc");out.writeLong(31);out.writeLong(41);DIGEST.writeTo(out);
        ProtocolChecksums.sha256(task.getExecutionOptions().getWrite().getOutputBinding().toByteString()).getDigest().writeTo(out);
        DIGEST.writeTo(out);text(out,task.getSecurity().getTenantId());text(out,task.getSecurity().getPrincipal());
        DIGEST.writeTo(out);text(out,"original-test-signature-tail");return ByteString.copyFrom(bytes.toByteArray());
    }
    private static ChangeSetMode modeOf(int mode){
        return switch(mode){case 1->ChangeSetMode.APPEND_ONLY;case 2->ChangeSetMode.PARTITION_REPLACE;
            case 3->ChangeSetMode.AFFECTED_KEY;case 4->ChangeSetMode.CDC;default->null;};
    }
    private static MaterializationGroupedMembership grouped(TaskRequest task,ChangeSetMode mode,List<List<String>> keys){
        if(mode!=ChangeSetMode.AFFECTED_KEY&&mode!=ChangeSetMode.CDC)return null;
        return MaterializationGroupedMembership.create(mode,GENERATION,90,91,task.getSecurity().getTenantId(),"warehouse","raw","events",
                new UUID(12,22),
                List.of(new MaterializationGroupedMembership.Field(1,"id",MaterializationGroupedMembership.Scalar.LONG)),
                keys);
    }
    private static void endpoint(DataOutputStream out,long a,long b,long snapshot,String schema,String table)throws IOException{
        out.writeLong(a);out.writeLong(b);out.writeLong(3);out.writeLong(snapshot);DIGEST.writeTo(out);DIGEST.writeTo(out);
        text(out,schema);text(out,table);
    }
    private static void text(DataOutputStream out,String value)throws IOException{
        var v=ByteString.copyFromUtf8(value);out.writeInt(v.size());v.writeTo(out);
    }
}
