package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Set;

/** Dedicated current fixed-PK write/read proof. Neither source-free PWR nor standalone PLR is a substitute. */
public final class PaimonMutationTaskContract {
    public static final ByteString MARKER=ByteString.copyFrom(new byte[]{(byte)0xff,'P','M','W'});
    public static final ByteString MERGE_MARKER=ByteString.copyFrom(new byte[]{(byte)0xff,'P','M','M'});
    public static final String MERGE_WINDOW="paimon-ordered-merge/v1/";
    public static boolean marked(ByteString approval) {
        return approval.startsWith(MARKER) || approval.startsWith(MERGE_MARKER);
    }
    public static ByteString selectedPrefix(TaskRequest task,ByteString signed) {
        if (!marked(signed) || signed.size()<PREFIX_BYTES) throw denied();
        int tag=Byte.toUnsignedInt(signed.byteAt(PREFIX_BYTES-2));
        return prefix(task,PaimonMutationActions.decode(tag==3||tag==4?tag-2:tag,
                Byte.toUnsignedInt(signed.byteAt(PREFIX_BYTES-1))));
    }
    public static boolean signedOss(ByteString approval) {
        if (!marked(approval) || approval.size()<PREFIX_BYTES) return false;
        int tag=Byte.toUnsignedInt(approval.byteAt(PREFIX_BYTES-2));
        return approval.startsWith(MARKER)?tag==3:tag==4;
    }
    public static final String WINDOW="paimon-current-mutation/v1/";
    static final int PREFIX_BYTES=4+4*32+2;

    private PaimonMutationTaskContract() {}

    public static boolean candidate(TaskRequest task) {
        return task.getTaskKind()==TaskKind.TASK_KIND_WRITE && PaimonWriteTaskContract.isPaimonWrite(task)
                && Set.of("DELETE","MERGE").contains(task.getExecutionOptions().getWrite().getWriteMode());
    }

    /** Mirror the complete canonical network task; a foreign input, extra operator or side-effect slot is never swallowed. */
    public static ByteString prefix(TaskRequest task,PaimonMutationActions actions) {
        if(!candidate(task) || !actions.statementMode().equals(task.getExecutionOptions().getWrite().getWriteMode()) || task.getSplitsCount()<1 || task.getSplitsCount()>PaimonLogicalReadTaskContract.MAX_MEMBERS
                || task.getResourceGrant().getNativeMemoryBytes()<=0 || task.getResourceGrant().getObjectStoreWriteBytes()<=0
                || task.getResourceGrant().getSpillBytes()<=0) throw denied();
        var expected=LiteralInsertTask.envelope(task,"paimon").toBuilder().addAllSplits(task.getSplitsList());
        expected.getExecutionOptionsBuilder().getWriteBuilder().setWriteMode(actions.statementMode());
        if(!expected.build().equals(task)) throw denied();
        var write=task.getExecutionOptions().getWrite();
        var output=write.getOutputBinding().getConnector();
        var first=task.getSplits(0);
        if(!first.getCatalog().equals(output.getCatalog()) || !first.getSourceId().equals(write.getTargetTable())
                ) throw denied();
        var provider=PaimonLogicalReadTaskContract.checkNativeBuckets(task,task.getSplitsList());
        if(provider==StorageType.OSS) PaimonOssLogicalReadContract.fixedMutationInputs(task);
        else if(provider!=StorageType.S3) throw denied();
        if (actions.modeTag()==1) requireDeletePlan(task.getSubstraitPlan(),first.getSourceId());
        else PaimonOrderedMergePlan.require(task.getSubstraitPlan(),first.getSourceId(),
                output.getOutputHandle().getWriteColumnNamesList());
        return (actions.modeTag()==1?MARKER:MERGE_MARKER).concat(task.getSubstraitPlanChecksum().getDigest())
                .concat(ProtocolChecksums.sha256(output.getOutputHandle().toByteString()).getDigest())
                .concat(PaimonLogicalReadTaskContract.groupDigests(task.getSplitsList()))
                .concat(ByteString.copyFrom(new byte[]{(byte)(actions.modeTag()+(provider==StorageType.OSS?2:0)),(byte)actions.mask()}));
    }

    private static void requireDeletePlan(ByteString bytes,String source) {
        var plan=ManagedReadPlan.parse(bytes);
        if(plan.getRelationsCount()!=1 || !plan.getRelations(0).hasRoot() || plan.hasAdvancedExtensions()
                || !plan.getUnknownFields().asMap().isEmpty() || plan.getExtensionsCount()>12
                || plan.getExtensionUrnsCount()>2) throw denied();
        var urns=new java.util.HashMap<Integer,String>();
        for(var urn:plan.getExtensionUrnsList()) {
            if(!Set.of("extension:io.substrait:functions_boolean","extension:io.substrait:functions_comparison")
                    .contains(urn.getUrn()) || urns.put(urn.getExtensionUrnAnchor(),urn.getUrn())!=null) throw denied();
        }
        var names=new java.util.HashMap<Integer,String>();
        for(var extension:plan.getExtensionsList()) {
            var f=extension.getExtensionFunction();
            if(!extension.hasExtensionFunction() || !Set.of("and:","or:","equal:","not_equal:","lt:","lte:","gt:","gte:").contains(f.getName())
                    || !("extension:io.substrait:functions_"+(Set.of("and:","or:").contains(f.getName())?"boolean":"comparison"))
                            .equals(urns.get(f.getExtensionUrnReference())) || names.put(f.getFunctionAnchor(),f.getName())!=null) throw denied();
        }
        var root=plan.getRelations(0).getRoot();
        var relation=root.getInput();
        var filter=relation.hasFilter()?relation.getFilter():null;
        if(filter!=null) {
            if(filter.getCommon().hasEmit() || filter.hasAdvancedExtension()) throw denied();
            relation=filter.getInput();
        }
        if(!relation.hasRead()) throw denied();
        var read=relation.getRead();
        ManagedReadPlan.requireNamedTable(read,source);
        var columns=read.getBaseSchema().getNamesList();
        if(columns.isEmpty() || columns.size()>256 || !root.getNamesList().equals(columns)
                || new HashSet<>(columns).size()!=columns.size() || read.getCommon().hasEmit()
                || read.getBaseSchema().getStruct().getTypesCount()!=columns.size()) throw denied();
        if(filter!=null)requirePredicate(filter.getCondition(),names,columns.size(),0);
        else if(!names.isEmpty() || !urns.isEmpty()) throw denied();
    }

    private static void requirePredicate(io.substrait.proto.Expression e,java.util.Map<Integer,String> names,int width,int depth) {
        if(depth>12 || !e.hasScalarFunction() || !e.getUnknownFields().asMap().isEmpty())throw denied();
        var call=e.getScalarFunction();var name=names.get(call.getFunctionReference());
        if(name==null || !call.getOutputType().hasBool() || call.getArgumentsCount()!=2 || call.getOptionsCount()!=0) throw denied();
        var a=call.getArguments(0);var b=call.getArguments(1);
        if(!a.hasValue() || !b.hasValue()) throw denied();
        if(Set.of("and:","or:").contains(name)){requirePredicate(a.getValue(),names,width,depth+1);requirePredicate(b.getValue(),names,width,depth+1);return;}
        var field=a.getValue().getSelection();var key=field.getDirectReference().getStructField();var literal=b.getValue().getLiteral();
        if(!a.getValue().hasSelection() || !field.hasRootReference() || !field.getDirectReference().hasStructField() || key.hasChild()
                || key.getField()<0 || key.getField()>=width || !b.getValue().hasLiteral()
                || !(literal.hasI64() || literal.hasI32() || literal.hasI16() || literal.hasI8())) throw denied();
    }

    static void checkOriginalSuffix(TaskRequest task, ByteBuffer bytes,long snapshot) {
        if(snapshot<=0 || snapshot!=task.getSplits(0).getFileDetail().getPaimon().getSnapshotId()
                || bytes.remaining()<8 || bytes.getLong()<=0) throw denied();
        LiteralInsertTask.digest(bytes); // original accepted publication command
        if(bytes.remaining()<2 || Short.toUnsignedInt(bytes.getShort())!=task.getSplitsCount())throw denied();
        var ordinals=new HashSet<Integer>();
        for(var split:task.getSplitsList()){
            var members=org.pangrova.protocol.source.ExactSourceReadContract.memberRevisions(split);
            if(bytes.remaining()<2 || Short.toUnsignedInt(bytes.getShort())!=members.size()) throw denied();
            for(var member:members){
                if(bytes.remaining()<4)throw denied();int ordinal=bytes.getInt();
                if(ordinal<0 || !ordinals.add(ordinal) || !LiteralInsertTask.digest(bytes).equals(
                        PaimonLogicalReadTaskContract.memberDigest(member)))throw denied();
            }
        }
    }

    private static IllegalArgumentException denied(){return new IllegalArgumentException("Fixed-PK DELETE requires the original complete native input and output");}
}
