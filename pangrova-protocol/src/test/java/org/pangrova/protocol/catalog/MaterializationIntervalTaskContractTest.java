package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.Plan;
import io.substrait.proto.Rel;
import io.substrait.proto.SetRel;
import org.junit.jupiter.api.Test;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationIntervalTaskContractTest {
    private static final UUID GENERATION=new UUID(3,4);
    private static final String BASE="__pangrova_mat_"+GENERATION.toString().replace("-","");
    private static final ByteString DIGEST=ProtocolChecksums.sha256(new byte[]{1}).getDigest();

    @Test void originalTwoRoleTaskCannotFallBackToSingleSourceAuthority()throws Exception{
        var task=task();var approval=approval(task);
        var selected=MaterializationIntervalTaskContract.selected(task,approval);
        assertThat(selected.baseGeneration()).isEqualTo(GENERATION);
        assertThat(MaterializationTaskContract.selected(task,approval).tableUuid()).isEqualTo(new UUID(31,41));
        assertThat(SubmitTaskRequest.decode(SubmitTaskRequest.from(task).encode(approval)).taskApproval()).isEqualTo(approval);
        assertThat(MaterializationIntervalTaskContract.roles(task).base()).hasSize(1);
        assertThat(MaterializationIntervalTaskContract.roles(task).target()).hasSize(1);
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
        set.setInputs(0,Rel.newBuilder().setFilter(io.substrait.proto.FilterRel.newBuilder().setInput(base)
                .setCondition(MaterializationPartitionComplementTest.complement())));
        var bytes=next.build().toByteString();
        var partitioned=original.toBuilder().setSubstraitPlan(bytes).setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes)).build();
        var qualified=MaterializationIntervalTaskContract.selected(partitioned,approval(partitioned,2));
        assertThat(qualified.mode()).isEqualTo(org.pangrova.connector.api.enums.ChangeSetMode.PARTITION_REPLACE);
        assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(partitioned,approval(partitioned,1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(original,approval(original,2))).isInstanceOf(IllegalArgumentException.class);
    }
    @Test void keyedAndCdcApprovalTagsPreserveExactModeAndRejectUnknownOrUnfilteredTasks()throws Exception{
        var original=task();
        var next=MaterializationPartitionComplementTest.plan(Plan.parseFrom(original.getSubstraitPlan()).toBuilder());
        var set=next.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getSetBuilder();
        var base=set.getInputs(0);
        set.setInputs(0,Rel.newBuilder().setFilter(io.substrait.proto.FilterRel.newBuilder().setInput(base)
                .setCondition(MaterializationPartitionComplementTest.complement())));
        var bytes=next.build().toByteString();
        var filtered=original.toBuilder().setSubstraitPlan(bytes).setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes)).build();
        for(var mode:List.of(3,4)){
            var selected=MaterializationIntervalTaskContract.selected(filtered,approval(filtered,mode));
            assertThat(selected.mode()).isEqualTo(mode==3
                    ?org.pangrova.connector.api.enums.ChangeSetMode.AFFECTED_KEY
                    :org.pangrova.connector.api.enums.ChangeSetMode.CDC);
            assertThat(selected.grouped()).isEqualTo(grouped(filtered,mode));
        }
        assertThat(MaterializationIntervalTaskContract.selected(original,approval(original,1)).grouped()).isNull();
        // A keyed kind without its exact grouped section, or with another
        // kind's membership, is never accepted as this interval.
        for(var mode:List.of(3,4)){
            assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(filtered,approval(filtered,mode,false)))
                    .isInstanceOf(IllegalArgumentException.class);
            var foreign=mode==3?4:3;
            assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(filtered,approval(filtered,mode,true,foreign)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for(var invalid:List.of(0,5,255))
            assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(filtered,approval(filtered,invalid)))
                    .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->MaterializationIntervalTaskContract.selected(original,approval(original,3)))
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
    private static ByteString approval(TaskRequest task)throws IOException{return approval(task,1);}
    private static ByteString approval(TaskRequest task,int mode)throws IOException{return approval(task,mode,true,mode);}
    private static ByteString approval(TaskRequest task,int mode,boolean withGrouped)throws IOException{
        return approval(task,mode,withGrouped,mode);
    }
    private static ByteString approval(TaskRequest task,int mode,boolean withGrouped,int groupedMode)throws IOException{
        var bytes=new ByteArrayOutputStream();var out=new DataOutputStream(bytes);
        MaterializationIntervalTaskContract.prefix(task).writeTo(out);out.writeLong(2);out.writeLong(1);
        DIGEST.writeTo(out);out.writeLong(9);out.writeLong(8);DIGEST.writeTo(out);DIGEST.writeTo(out);
        out.writeByte(mode);
        if(withGrouped){
            var grouped=grouped(task,groupedMode);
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
    private static MaterializationGroupedMembership grouped(TaskRequest task,int mode)throws IOException{
        var kind=switch(mode){
            case 3->org.pangrova.connector.api.enums.ChangeSetMode.AFFECTED_KEY;
            case 4->org.pangrova.connector.api.enums.ChangeSetMode.CDC;
            default->null;
        };
        if(kind==null)return null;
        return MaterializationGroupedMembership.create(kind,GENERATION,90,91,task.getSecurity().getTenantId(),
                "warehouse","raw","events",new UUID(12,22),
                List.of(new MaterializationGroupedMembership.Field(7,"city",MaterializationGroupedMembership.Scalar.STRING)),
                List.of(java.util.Collections.singletonList("eu")));
    }
    private static void endpoint(DataOutputStream out,long a,long b,long snapshot,String schema,String table)throws IOException{
        out.writeLong(a);out.writeLong(b);out.writeLong(3);out.writeLong(snapshot);DIGEST.writeTo(out);DIGEST.writeTo(out);
        text(out,schema);text(out,table);
    }
    private static void text(DataOutputStream out,String value)throws IOException{
        var v=ByteString.copyFromUtf8(value);out.writeInt(v.size());v.writeTo(out);
    }
}
