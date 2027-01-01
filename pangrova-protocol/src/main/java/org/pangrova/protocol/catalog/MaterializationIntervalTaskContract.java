package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.Expression;
import io.substrait.proto.SetRel;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

/** Original interval: one immutable base and the target's exact SDK delta/replacement file roster. */
public final class MaterializationIntervalTaskContract {
    public static final ByteString MARKER=ByteString.copyFrom(new byte[]{(byte)0xff,'M','I','V'});
    private static final String BASE_SCHEMA="__pangrova_materializations";
    private static final int PREFIX_BYTES=4+32+32+8;
    private MaterializationIntervalTaskContract(){}

    public record PartitionFilter(io.substrait.proto.Plan plan,io.substrait.proto.NamedStruct schema,
            io.substrait.proto.Expression condition){}
    /** Keyed/CDC dual predicates over the signed exact grouped membership.
     * Base filters apply to the materialized output schema; target filters are
     * pushed below aggregation and apply to the original source schema. */
    public record KeyedFilter(io.substrait.proto.Plan plan,io.substrait.proto.NamedStruct baseSchema,
            io.substrait.proto.NamedStruct targetSchema,
            io.substrait.proto.Expression baseCondition,io.substrait.proto.Expression targetCondition){
        public KeyedFilter(io.substrait.proto.Plan plan,io.substrait.proto.NamedStruct schema,
                io.substrait.proto.Expression baseCondition,io.substrait.proto.Expression targetCondition){
            this(plan,schema,schema,baseCondition,targetCondition);
        }
    }
    public record Roles(List<DataSplit> base,List<DataSplit> target,java.util.Optional<PartitionFilter> partitionFilter,
            java.util.Optional<KeyedFilter> keyedFilter){
        public Roles{base=List.copyOf(base);target=List.copyOf(target);}
        public Roles(List<DataSplit> base,List<DataSplit> target,java.util.Optional<PartitionFilter> partitionFilter){
            this(base,target,partitionFilter,java.util.Optional.empty());
        }
    }

    /** Shape only; the independent original SDK verifies base closure and actual delta. */
    public static Roles roles(TaskRequest task){
        int n=task.getSplitsCount();
        if(n<2||n>512||task.getResourceGrant().getObjectStoreReadBytes()<=0||task.getResourceGrant().getObjectStoreWriteBytes()<=0
                ||!LiteralInsertTask.envelope(task,"iceberg").toBuilder().addAllSplits(task.getSplitsList()).build().equals(task))throw denied();
        var first=task.getSplits(0);var baseId=first.getSourceId();
        var catalog=first.getCatalog();
        if(!baseId.startsWith(catalog.getCatalogName()+"."+BASE_SCHEMA+".__pangrova_mat_"))throw denied();
        String targetId=null;
        var base=new java.util.ArrayList<DataSplit>();var target=new java.util.ArrayList<DataSplit>();
        var locations=new HashSet<String>();var ids=new HashSet<String>();
        for(var split:task.getSplitsList()){
            var exact=ExactSourceReadContract.require(split);var file=split.getFileDetail();
            if(!split.getCatalog().equals(catalog)||!split.hasIcebergExactTableRoot()||split.hasExternalIcebergRead()
                    ||file.getIceberg().getSnapshotId()<=0||file.getIceberg().getDeleteFilesCount()!=0
                    ||file.getFileFormat()!=org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_PARQUET
                    ||split.getStartOffset()!=0||split.getLength()!=exact.sizeBytes()||!locations.add(split.getOpaqueLocation())
                    ||!ids.add(split.getSplitId()))throw denied();
            if(split.getSourceId().equals(baseId)){
                if(targetId!=null)throw denied();base.add(split);
            }else{
                if(targetId==null)targetId=split.getSourceId();
                if(!targetId.equals(split.getSourceId())||targetId.startsWith(catalog.getCatalogName()+"."+BASE_SCHEMA+"."))throw denied();
                target.add(split);
            }
        }
        if(base.isEmpty()||target.isEmpty()||first.getIcebergExactTableRoot().equals(target.get(0).getIcebergExactTableRoot())
                ||!sameRole(base)||!sameRole(target))throw denied();
        var plan=ManagedReadPlan.parse(task.getSubstraitPlan());
        if(plan.getRelationsCount()!=1||!plan.getRelations(0).hasRoot()
                ||plan.hasAdvancedExtensions()||!plan.getUnknownFields().asMap().isEmpty())throw denied();
        var root=plan.getRelations(0).getRoot();
        var set=root.getInput().getSet();
        if(!root.getInput().hasSet()||set.getOp()!=SetRel.SetOp.SET_OP_UNION_ALL||set.getInputsCount()!=2
                ||set.getCommon().hasEmit()||set.hasAdvancedExtension())throw denied();
        var baseRel=set.getInputs(0);var targetRel=set.getInputs(1);
        Expression baseCondition=null;
        if(baseRel.hasFilter()){
            var filter=baseRel.getFilter();
            if(filter.hasAdvancedExtension()||filter.getCommon().hasEmit()||!filter.hasCondition()
                    ||!filter.getUnknownFields().asMap().isEmpty())throw denied();
            baseCondition=filter.getCondition();baseRel=filter.getInput();
        }
        if(!baseRel.hasRead())throw denied();
        var baseRead=baseRel.getRead();
        if(baseRead.hasFilter()){
            if(baseCondition!=null)throw denied();
            baseCondition=baseRead.getFilter();
        }
        if(!baseRead.getUnknownFields().asMap().isEmpty())throw denied();
        ManagedReadPlan.requireNamedTable(baseRead.toBuilder().clearFilter().build(),baseId);
        if(MaterializationGroupedPlan.containsAggregate(targetRel)){
            if(baseCondition==null)throw denied();
            var functions=MaterializationFullPlan.functions(plan);
            var parsed=MaterializationGroupedPlan.inspect(targetRel,targetId,root.getNamesList(),functions);
            if(parsed.filter()==null)throw denied();
            var write=task.getExecutionOptions().getWrite();var binding=write.getOutputBinding().getConnector();
            var names=binding.getOutputHandle().getWriteColumnNamesList();
            if(names.isEmpty()||!names.equals(root.getNamesList())
                    ||!names.equals(baseRead.getBaseSchema().getNamesList())
                    ||!MaterializationGroupedPlan.sameScalarSchema(baseRead.getBaseSchema(),parsed.outputSchema())
                    ||base.stream().anyMatch(split->!MaterializationTaskContract.validIdentityPartitions(split,names))
                    ||target.stream().anyMatch(split->!MaterializationTaskContract.validIdentityPartitions(split,parsed.sourceFields()))
                    ||baseRead.getCommon().hasEmit()||!binding.getCatalog().equals(catalog)
                    ||!String.join(".",catalog.getCatalogName(),BASE_SCHEMA,MaterializationTaskContract.candidate(task.getAttempt().getQueryOrJobId()))
                            .equals(write.getTargetTable()))throw denied();
            var keyed=new KeyedFilter(plan,baseRead.getBaseSchema(),parsed.sourceSchema(),baseCondition,parsed.filter());
            return new Roles(base,target,java.util.Optional.<PartitionFilter>empty(),java.util.Optional.of(keyed));
        }
        Expression targetCondition=null;
        if(targetRel.hasFilter()){
            var filter=targetRel.getFilter();
            if(filter.hasAdvancedExtension()||filter.getCommon().hasEmit()||!filter.hasCondition()
                    ||!filter.getUnknownFields().asMap().isEmpty())throw denied();
            targetCondition=filter.getCondition();targetRel=filter.getInput();
        }
        if(!targetRel.hasRead())throw denied();
        var targetRead=targetRel.getRead();
        if(!targetRead.getUnknownFields().asMap().isEmpty())throw denied();
        if(targetCondition!=null&&baseCondition==null)throw denied();
        if(targetCondition!=null)throw denied();
        ManagedReadPlan.requireNamedTable(targetRead,targetId);
        if(targetCondition==null){
            if(baseCondition==null){
                if(plan.getExtensionsCount()!=0||plan.getExtensionUrnsCount()!=0)throw denied();
            }else MaterializationPartitionComplement.functions(plan);
        }
        var write=task.getExecutionOptions().getWrite();var binding=write.getOutputBinding().getConnector();
        var names=binding.getOutputHandle().getWriteColumnNamesList();
        if(names.isEmpty()||!names.equals(root.getNamesList())||!names.equals(baseRead.getBaseSchema().getNamesList())
                ||!names.equals(targetRead.getBaseSchema().getNamesList())||base.stream().anyMatch(split->!MaterializationTaskContract.validIdentityPartitions(split,names))
                ||target.stream().anyMatch(split->!MaterializationTaskContract.validIdentityPartitions(split,names))||baseRead.getCommon().hasEmit()||targetRead.getCommon().hasEmit()
                ||!baseRead.getBaseSchema().equals(targetRead.getBaseSchema())||!binding.getCatalog().equals(catalog)
                ||!String.join(".",catalog.getCatalogName(),BASE_SCHEMA,MaterializationTaskContract.candidate(task.getAttempt().getQueryOrJobId()))
                        .equals(write.getTargetTable()))throw denied();
        var partitionFilter=targetCondition==null
                ?java.util.Optional.ofNullable(baseCondition).map(predicate->new PartitionFilter(plan,baseRead.getBaseSchema(),predicate))
                :java.util.Optional.<PartitionFilter>empty();
        var keyedFilter=targetCondition==null
                ?java.util.Optional.<KeyedFilter>empty()
                :java.util.Optional.of(new KeyedFilter(plan,baseRead.getBaseSchema(),targetRead.getBaseSchema(),baseCondition,targetCondition));
        return new Roles(base,target,partitionFilter,keyedFilter);
    }

    /** Independent predicate recheck for coordinator approval and Worker evidence. */
    public static void requireKeyedPlan(Roles roles,org.pangrova.connector.api.enums.ChangeSetMode mode,
            MaterializationGroupedMembership grouped){
        if(mode!=org.pangrova.connector.api.enums.ChangeSetMode.AFFECTED_KEY
                &&mode!=org.pangrova.connector.api.enums.ChangeSetMode.CDC)throw denied();
        var keyed=roles.keyedFilter().orElseThrow(MaterializationIntervalTaskContract::denied);
        if(roles.partitionFilter().isPresent()||grouped==null)throw denied();
        MaterializationAffectedKeyPredicate.require(mode,keyed.plan(),keyed.baseCondition(),keyed.targetCondition(),
                keyed.baseSchema(),keyed.targetSchema(),grouped);
    }

    /** Worker declaration check: the base generation carries the exact
     * materialized output schema and the target endpoint carries the exact
     * original source schema of the grouped plan, never the reverse. */
    public static void requireKeyedDeclarations(Roles roles,org.pangrova.connector.api.metadata.table.ConnectorTableMetadata base,
            org.pangrova.connector.api.metadata.table.ConnectorTableMetadata target){
        var keyed=roles.keyedFilter().orElseThrow(MaterializationIntervalTaskContract::denied);
        if(base==null||target==null)throw denied();
        var baseColumns=base.typedColumns();var targetColumns=target.typedColumns();
        if(baseColumns.size()!=base.columns().size()||targetColumns.size()!=target.columns().size()
                ||base.columns().isEmpty()||target.columns().isEmpty()
                ||!base.columns().equals(keyed.baseSchema().getNamesList())
                ||!target.columns().equals(keyed.targetSchema().getNamesList()))throw denied();
        requireSchema(baseColumns,keyed.baseSchema());
        requireSchema(targetColumns,keyed.targetSchema());
    }
    private static void requireSchema(java.util.List<org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column> columns,
            io.substrait.proto.NamedStruct schema){
        if(columns.size()!=schema.getNamesCount()||schema.getNamesCount()!=schema.getStruct().getTypesCount())throw denied();
        for(int index=0;index<columns.size();index++){
            if(!columns.get(index).name().equals(schema.getNames(index))
                    ||!MaterializationFullPlan.compatible(columns.get(index).type(),schema.getStruct().getTypes(index)))throw denied();
        }
    }

    private static boolean sameRole(List<DataSplit> splits){
        var first=splits.get(0);var scope=ExactSourceReadContract.require(first).scopeSha256();
        return splits.stream().allMatch(s->s.getIcebergExactTableRoot().equals(first.getIcebergExactTableRoot())
                &&s.getFileDetail().getIceberg().getSnapshotId()==first.getFileDetail().getIceberg().getSnapshotId()
                &&ExactSourceReadContract.require(s).scopeSha256().equals(scope));
    }

    public static ByteString rosterDigest(TaskRequest task){
        var roles=roles(task);var d=Sha256Digests.sha256();
        d.update("PANGROVA-MATERIALIZATION-INTERVAL-TASK-ROSTER-V17\0".getBytes(StandardCharsets.US_ASCII));
        append(d,(byte)3,roles.base());append(d,(byte)1,roles.target());
        return ByteString.copyFrom(d.digest());
    }
    private static void append(java.security.MessageDigest d,byte role,List<DataSplit> splits){
        d.update(role);d.update(ByteBuffer.allocate(4).putInt(splits.size()).array());
        for(var split:splits){var bytes=split.toByteArray();d.update(ByteBuffer.allocate(4).putInt(bytes.length).array());d.update(bytes);}
    }

    public static ByteString prefix(TaskRequest task){
        var roles=roles(task);var snapshot=roles.target().get(0).getFileDetail().getIceberg().getSnapshotId();
        return ByteString.copyFrom(ByteBuffer.allocate(PREFIX_BYTES).put(MARKER.toByteArray())
                .put(task.getSubstraitPlanChecksum().getDigest().toByteArray()).put(rosterDigest(task).toByteArray()).putLong(snapshot).array());
    }

    public record Endpoint(UUID uuid,long headRevision,long snapshot,ByteString headSha256,ByteString membershipSha256,String schema,String table){}
    public record Selected(long authorizationRevision,long catalogRevision,ByteString preparation,long heldRevision,long publicationRevision,
            ByteString retainedRoster,ByteString interval,org.pangrova.connector.api.enums.ChangeSetMode mode,UUID baseGeneration,long beforeSnapshot,
            Endpoint base,Endpoint target,String catalog,String incarnation,UUID outputTable,ByteString reservation,
            ByteString output,ByteString authorization,
            MaterializationGroupedMembership grouped){}

    public static Selected selected(TaskRequest task,ByteString approval){
        var prefix=prefix(task);
        if(!approval.startsWith(prefix)||approval.size()>SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES)throw denied();
        var roles=roles(task);var b=approval.asReadOnlyByteBuffer();b.position(PREFIX_BYTES);
        try{
            long acl=b.getLong(),revision=b.getLong();var prep=LiteralInsertTask.digest(b);
            long held=b.getLong(),publication=b.getLong();var retained=LiteralInsertTask.digest(b);var interval=LiteralInsertTask.digest(b);
            var mode=switch(Byte.toUnsignedInt(b.get())){
                case 1->org.pangrova.connector.api.enums.ChangeSetMode.APPEND_ONLY;
                case 2->org.pangrova.connector.api.enums.ChangeSetMode.PARTITION_REPLACE;
                case 3->org.pangrova.connector.api.enums.ChangeSetMode.AFFECTED_KEY;
                case 4->org.pangrova.connector.api.enums.ChangeSetMode.CDC;
                default->throw denied();
            };
            // Grouped evidence is signed only for keyed/CDC and sits directly
            // after the original kind tag, so append/partition bytes never move.
            var grouped=MaterializationGroupedMembership.grouped(mode)?MaterializationGroupedMembership.read(b):null;
            var generation=uuid(b);long before=b.getLong();var base=endpoint(b);var target=endpoint(b);
            String catalog=LiteralInsertTask.text(b),incarnation=LiteralInsertTask.text(b);
            var outputTable=uuid(b);var reservation=LiteralInsertTask.digest(b);var output=LiteralInsertTask.digest(b);var authorization=LiteralInsertTask.digest(b);
            var deploy=task.getSplits(0).getCatalog();var actualOutput=task.getExecutionOptions().getWrite().getOutputBinding();
            if(acl<=0||held<=publication||publication<=0||before<=0||before==target.snapshot()||base.uuid().equals(target.uuid())
                    ||outputTable.equals(base.uuid())||outputTable.equals(target.uuid())||revision!=deploy.getCatalogRevision()
                    ||!catalog.equals(deploy.getCatalogName())||!incarnation.equals(deploy.getCatalogIncarnationId())
                    ||!BASE_SCHEMA.equals(base.schema())||!base.table().equals("__pangrova_mat_"+generation.toString().replace("-",""))
                    ||!matches(roles.base().get(0),catalog,base)||!matches(roles.target().get(0),catalog,target)
                    ||!output.equals(ProtocolChecksums.sha256(actualOutput.toByteString()).getDigest())
                    ||!LiteralInsertTask.text(b).equals(task.getSecurity().getTenantId())
                    ||!LiteralInsertTask.text(b).equals(task.getSecurity().getPrincipal())||b.remaining()<=32)throw denied();
            if(mode==org.pangrova.connector.api.enums.ChangeSetMode.APPEND_ONLY){
                if(roles.partitionFilter().isPresent()||roles.keyedFilter().isPresent()||grouped!=null)throw denied();
            }else if(mode==org.pangrova.connector.api.enums.ChangeSetMode.PARTITION_REPLACE){
                if(roles.partitionFilter().isEmpty()||roles.keyedFilter().isPresent()||grouped!=null)throw denied();
            }else{
                if(roles.partitionFilter().isPresent()||roles.keyedFilter().isEmpty()||grouped==null)throw denied();
                requireKeyedPlan(roles,mode,grouped);
                String tenant=task.getSecurity().getTenantId();
                try{
                    // The Meta-owned commitment binds kind, endpoints, source and
                    // every tuple; a foreign or relabelled proof is refused.
                    grouped.requireDigest(mode,generation,before,target.snapshot(),tenant,catalog,target.schema(),
                            target.table(),target.uuid());
                }catch(IllegalArgumentException foreign){throw denied();}
            }
            return new Selected(acl,revision,prep,held,publication,retained,interval,mode,generation,before,base,target,catalog,incarnation,
                    outputTable,reservation,output,authorization,grouped);
        }catch(java.nio.BufferUnderflowException failure){throw denied();}
    }
    private static Endpoint endpoint(ByteBuffer b){
        var uuid=uuid(b);long head=b.getLong(),snapshot=b.getLong();var headSha=LiteralInsertTask.digest(b);var membership=LiteralInsertTask.digest(b);
        String schema=LiteralInsertTask.text(b),table=LiteralInsertTask.text(b);
        if(head<=0||snapshot<=0)throw denied();
        return new Endpoint(uuid,head,snapshot,headSha,membership,schema,table);
    }
    private static boolean matches(DataSplit split,String catalog,Endpoint e){
        return split.getSourceId().equals(String.join(".",catalog,e.schema(),e.table()))&&split.getFileDetail().getIceberg().getSnapshotId()==e.snapshot();
    }
    private static UUID uuid(ByteBuffer b){var id=new UUID(b.getLong(),b.getLong());if(id.equals(new UUID(0,0)))throw denied();return id;}
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Invalid original two-role materialization interval task");}
}
