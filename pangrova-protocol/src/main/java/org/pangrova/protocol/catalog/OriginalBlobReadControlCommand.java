package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.v2.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;

/** The Worker and Coordinator independently derive this projection from the actual canonical bounded Native command.
 * A Raft-issued digest, command kind, catalog name or unsigned worker report alone never permits object I/O. */
public record OriginalBlobReadControlCommand(String execution,ExecutionOwnerIdentity owner,long epoch,Instant deadline,
        String tenant,String principal,int operation,ByteString commandSha256,ByteString scopeSha256) {
    private interface Write{void accept(DataOutputStream out)throws IOException;}
    private static byte[] bytes(Write w){try(var buf=new ByteArrayOutputStream();var out=new DataOutputStream(buf)){
        w.accept(out);return buf.toByteArray();}catch(IOException e){throw new UncheckedIOException(e);}}
    private static byte[] hash(byte[] v){return org.pangrova.common.crypto.Sha256Digests.sha256().digest(v);}
    private static byte[] txt(String s){return s.getBytes(StandardCharsets.UTF_8);}
    private static void framed(DataOutputStream out,String s)throws IOException{var b=txt(s);if(b.length==0||b.length>4096)throw denied();out.writeShort(b.length);out.write(b);}
    private static void exact(DataOutputStream out,LanceReadObjectReceipt r)throws IOException{
        var v=r.getRevision();if(!v.hasSizeBytes()||v.getSizeBytes()<=0 ||v.getScopeSha256().size()!=32||r.getContentSha256().getDigest().size()!=32)throw denied();
        out.writeByte(v.getProviderValue());out.write(v.getScopeSha256().toByteArray());framed(out,v.getObjectKey());framed(out,v.getVersionId());
        out.writeLong(v.getSizeBytes());out.write(r.getContentSha256().getDigest().toByteArray());
    }
    public static UUID tableUuid(String tenant,String catalog,String incarnation,String physical,long generation){
        if(generation<=0)throw denied();
        var key=hash(bytes(o->{o.write(txt("PANGROVA-META-LANCE-TABLE-IDENTITY-V1\0"));for(var s:List.of(tenant,catalog,incarnation,physical))framed(o,s);o.writeLong(generation);}));
        key[6]=(byte)((key[6]&15)|128);key[8]=(byte)((key[8]&63)|128);var b=java.nio.ByteBuffer.wrap(key);return new UUID(b.getLong(),b.getLong());
    }
    public static OriginalBlobReadControlCommand from(RuntimeCommand in){
        if(in.hasAttempt()||in.getWorkerLocalStorageBindingsCount()!=0 || !in.getUnknownFields().asMap().isEmpty()
                || !in.getProtocol().equals(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current()))throw denied();
        var cmd=in.toBuilder().clearOriginalBlobReadControlSha256().build();try{
            return switch(cmd.getCommandType()){
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_EXTENT_PROOF->{
                    var q=cmd.getPayload().unpack(LanceBlobExtentProofRequest.class);if(q.getSuccessorDependencies())throw denied();
                    var s=NativeLanceBlobCodec.requireExtentProofRequest(q,q.hasOriginalOssBlobTarget());var root=q.getCurrent();
                    yield select(cmd,s,q.getSecurity(),q.getExecutionId(),q.getExecutionOwner(),q.getControlEpoch(),q.getDeadlineEpochMs(),
                        root.getRoot(),root.getPack(),q.hasManifestPlan()?q.getManifestPlan().getManifest():null,null);
                }
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_PLAN->{
                    var q=cmd.getPayload().unpack(LanceBlobPlanRequest.class);var s=NativeLanceBlobCodec.requireExtentPlanRequest(q,q.hasOriginalOssBlobTarget());var v=q.getSelection();
                    if(v.getFieldId()!=v.getExtentRoot().getBlobFieldId())throw denied();
                    yield select(cmd,s,q.getSecurity(),q.getExecutionId(),q.getExecutionOwner(),q.getControlEpoch(),q.getDeadlineEpochMs(),
                        v.getExtentRoot(),v.getExtentPack(),v.getManifest(),v.getFieldName());
                }
                case RUNTIME_COMMAND_TYPE_LANCE_BLOB_READ->{
                    var q=cmd.getPayload().unpack(LanceBlobReadRequest.class);var s=NativeLanceBlobCodec.requireExtentReadRequest(q,q.hasOriginalOssBlobTarget());var v=q.getSelection();
                    if(v.getFieldId()!=v.getExtentRoot().getBlobFieldId())throw denied();
                    yield select(cmd,s,q.getSecurity(),q.getExecutionId(),q.getExecutionOwner(),q.getControlEpoch(),q.getDeadlineEpochMs(),
                        v.getExtentRoot(),v.getExtentPack(),v.getManifest(),v.getFieldName());
                }
                default->throw denied();
            };
        }catch(InvalidProtocolBufferException e){throw new IllegalArgumentException("Invalid original Blob read command",e);}
    }
    private static OriginalBlobReadControlCommand select(RuntimeCommand cmd,AcceptedSourceSnapshot s,SecurityContext sec,String id,
        ExecutionOwnerIdentity owner,long epoch,long ms,LanceBlobExtentRoot root,LanceReadObjectReceipt pack,LanceReadObjectReceipt manifest,String field){
        var deployment=s.deployment();var stable=LanceBlobExtentProfile.sourceScope(s);
        if(!s.tenant().equals(sec.getTenantId())||sec.getPrincipal().isBlank()||!root.hasBlobFieldId()||root.getBlobFieldId()<0
            || !root.getSourceScopeSha256().equals(ByteString.copyFrom(stable)) || s.version()!=root.getVersion()
            || !s.membershipId().equals(HexFormat.of().formatHex(root.getPublicationIntentSha256().toByteArray())))throw denied();
        var uuid=tableUuid(s.tenant(),deployment.catalog(),deployment.incarnation(),s.tableId(),s.generation());
        var p=bytes(o->{o.write(txt("PANGROVA-LANCE-ORIGINAL-BLOB-READ-SCOPE-V17\0"));o.writeByte(cmd.getCommandTypeValue());
            for(var n:List.of(id,owner.getOwnerId(),owner.getOwnerIncarnation(),s.tenant(),sec.getPrincipal()))framed(o,n);
            o.writeLong(owner.getFencingToken());o.writeLong(epoch);o.writeLong(uuid.getMostSignificantBits());o.writeLong(uuid.getLeastSignificantBits());
            o.write(stable);o.writeLong(s.version());o.write(root.getPublicationIntentSha256().toByteArray());o.write(s.manifestSha256());o.writeInt(root.getBlobFieldId());
            if(field!=null)framed(o,field);o.write(root.getRowRootSha256().toByteArray());o.write(root.getMemberRootSha256().toByteArray());
            o.write(root.getPackIndexSha256().toByteArray());exact(o,pack);o.writeBoolean(manifest!=null);if(manifest!=null)exact(o,manifest);
        });
        return new OriginalBlobReadControlCommand(id,owner,epoch,Instant.ofEpochMilli(ms),s.tenant(),sec.getPrincipal(),cmd.getCommandTypeValue(),
            ByteString.copyFrom(hash(cmd.toByteArray())),ByteString.copyFrom(hash(p)));
    }
    /** Accept and attest only the actual joined typed response. No generic success bit closes a reader. */
    public ByteString joined(RuntimeCommand cmd,byte[] response)throws InvalidProtocolBufferException{
        var r=RuntimeCommandResponse.parseFrom(response);
        if(!r.getSuccess()||!r.getUnknownFields().asMap().isEmpty()||!Arrays.equals(r.toByteArray(),response))throw denied();
        switch(operation){
            case 28->{var q=cmd.getPayload().unpack(LanceBlobPlanRequest.class);
                NativeLanceBlobCodec.requirePlan(q.getSelection(),r.getPayload().unpack(LanceBlobPlanResult.class));}
            case 29->{var q=cmd.getPayload().unpack(LanceBlobReadRequest.class);
                NativeLanceBlobCodec.requireExtentResult(q,r.getPayload().unpack(LanceBlobReadResult.class),q.hasOriginalOssBlobTarget());}
            case 61->{var q=cmd.getPayload().unpack(LanceBlobExtentProofRequest.class);
                NativeLanceBlobCodec.requireExtentProofResult(q,r.getPayload().unpack(LanceBlobExtentProofResult.class),q.hasOriginalOssBlobTarget());}
            default->throw denied();
        }
        return ByteString.copyFrom(hash(response));
    }
    private static SecurityException denied(){return new SecurityException("Expected actual originally held Native Blob read");}
}
