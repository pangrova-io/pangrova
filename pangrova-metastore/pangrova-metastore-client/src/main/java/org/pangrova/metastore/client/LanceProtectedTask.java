package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.protocol.catalog.ProtectedLanceTaskContract;
import org.pangrova.protocol.v2.TaskRequest;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;

/** Rechecks the protected plan and its original source at both sides of the private Worker boundary. */
public final class LanceProtectedTask {
    private LanceProtectedTask(){}
    public static ProtectedLanceTaskContract.Pin pin(LanceProtectedRead.Selection r,long auth){
        var p=r.policy().policy();if(auth<=p.expectedAuthorizationRevision())throw invalid();
        return new ProtectedLanceTaskContract.Pin(p.originalIsBlob()?2:1,auth,r.version(),r.headRevision(),
                Sha256Digests.sha256Hex(r.policy().canonical()),r.fingerprint(),r.manifestSha256());
    }
    public static ByteString approval(LanceProtectedRead.Selection r,long auth,TaskRequest task){
        var split=ProtectedLanceTaskContract.requireShape(task);var src=r.policy().policy().source();var p=pin(r,auth);
        requirePlan(task,r.policy(),p.mode(),split.getSourceId());
        if(!p.bytes().equals(split.getFileDetail().getScanPartition().getProtectedLanceSqlPin()))throw invalid();
        var canonical=encode(out->{
            out.writeInt(0x504c5431);out.writeByte(p.mode());SourcePublicationIntentCodec.writeSourceIdentity(out,src);
            out.writeLong(p.revision());out.writeLong(p.version());out.writeLong(p.headRevision());
            for(var h:new String[]{p.policy(),p.fingerprint(),p.manifest(),Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()),
                    ProtectedLanceTaskContract.rosterDigest(task)})out.write(digestBytes(h));});
        var prefix=ProtectedLanceTaskContract.MARKER.concat(ByteString.copyFrom(encode(out->frame(out,canonical))));
        ProtectedLanceTaskContract.require(task,prefix);return prefix;
    }
    public record OriginalFrame(long version,String fingerprint,String manifestSha256,ObjectRef object) {}
    public record Evidence(LanceProtectedRead.Signed policy,ObjectRef manifest,List<ObjectRef> data,List<OriginalFrame> history) {
        public Evidence { data=List.copyOf(data);history=List.copyOf(history);if(data.isEmpty()==history.isEmpty())throw invalid(); }
    }
    /** Decode the private Raft-cut result; never interpret an unknown/absent proof as an empty table. */
    public static Evidence evidence(TaskRequest task,ByteString signed,ByteString input){
        var canonical=ProtectedLanceTaskContract.require(task,signed);var split=task.getSplits(0);
        var pin=ProtectedLanceTaskContract.Pin.decode(split.getFileDetail().getScanPartition().getProtectedLanceSqlPin());
        if(input.size()>96*1024)throw invalid();
        try(var in=new DataInputStream(input.newInput())){
            if(in.readInt()!=(pin.mode()==2?0x504c5732:0x504c5731) || !read(in,1800).equals(canonical))throw invalid();
            var policy=LanceProtectedRead.Signed.decode(read(in,24*1024));var s=policy.policy();var src=s.source();
            requirePlan(task,policy,pin.mode(),split.getSourceId());
            if(!pin.policy().equals(Sha256Digests.sha256Hex(policy.canonical())) || pin.revision()<=s.expectedAuthorizationRevision()
                    || s.originalIsBlob()!=(pin.mode()==2) || !task.getSecurity().getTenantId().equals(src.tenant())
                    || !(src.catalog()+"."+src.schema()+"."+src.table()).equals(split.getSourceId())
                    || !src.tableId().equals(split.getDataObjectId()) || !src.datasetUri().equals(split.getOpaqueLocation())
                    || src.deploymentRevision()!=split.getCatalog().getCatalogRevision()
                    || !src.deploymentIncarnation().equals(split.getCatalog().getCatalogIncarnationId()))throw invalid();
            var manifest=ImmutableRootRefCodec.readObject(in);manifest.requireLimit(64L<<20);
            String prefix=java.net.URI.create(src.datasetUri()).getRawPath().substring(1)+"/";
            if(!pin.manifest().equals(manifest.contentSha256()) || !authorized(src,manifest,prefix)
                    || !manifest.revision().objectKey().endsWith(".manifest"))throw invalid();
            var files=new java.util.ArrayList<ObjectRef>();var history=new java.util.ArrayList<OriginalFrame>();
            if(pin.mode()==1){
                int n=in.readUnsignedShort();if(n<1 || n>256)throw invalid();var names=new HashSet<String>();
                for(int i=0;i<n;i++){var m=ImmutableRootRefCodec.readObject(in);m.requireLimit(64L<<20);var name=m.revision().objectKey();
                    if(!authorized(src,m,prefix+"data/") || !name.endsWith(".lance") || !names.add(name))throw invalid();files.add(m);}
            }else{
                if(!manifest.revision().objectKey().equals(prefix+"_pangrova/prepared/"+pin.fingerprint()+".manifest"))throw invalid();
                history.addAll(originalHistory(in,pin.version(),pin.fingerprint(),pin.manifest(),manifest));
            }
            if(in.read()!=-1)throw invalid();return new Evidence(policy,manifest,files,history);
        }catch(IOException e){throw new IllegalArgumentException("Truncated protected Lance evidence",e);}
    }
    /** The ordered candidate frame history is identical for both authenticated scalar read purposes. */
    static List<OriginalFrame> originalHistory(DataInputStream in, long versionCount, String fingerprint,
            String manifestSha, ObjectRef manifest) throws IOException {
        var history=new java.util.ArrayList<OriginalFrame>();
        int count=in.readUnsignedShort();if(count<1||count>64||count!=versionCount)throw invalid();
        var seen=new HashSet<String>();long bytes=0;
        for(int version=1;version<=count;version++){
            var fp=readHash(in);var sha=readHash(in);var frame=ImmutableRootRefCodec.readObject(in);
            frame.requireLimit(400L<<10);bytes=Math.addExact(bytes,frame.revision().sizeBytes());
            if(!seen.add(fp) || bytes>(8L<<20) || frame.equals(manifest)
                    || !frame.revision().objectKey().endsWith("/"+fp+"/"+frame.contentSha256()+".pb")
                    || version==count && (!fp.equals(fingerprint) || !sha.equals(manifestSha)))throw invalid();
            history.add(new OriginalFrame(version,fp,sha,frame));
        }
        return List.copyOf(history);
    }

    private static void requirePlan(TaskRequest task,LanceProtectedRead.Signed policy,int mode,String source){
        var p=policy.policy();var f=p.fields().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(LanceProtectedRead.Field::name,LanceProtectedRead.Field::id));
        java.util.function.Function<LanceProtectedRead.BigintOperand,org.pangrova.protocol.catalog.ProtectedLancePlan.Operand> typed=o->new org.pangrova.protocol.catalog.ProtectedLancePlan.Operand(o.name(),o.fieldId(),o.constant());
        org.pangrova.protocol.catalog.ProtectedLancePlan.require(task.getSubstraitPlan(),source,mode,f,typed.apply(p.equals()),p.mask().map(typed));
    }
    private static boolean authorized(SourcePublicationIntentCodec.SourceIdentity s,ObjectRef r,String prefix){
        var object=r.revision();var uri=java.net.URI.create(s.datasetUri());
        return object.scopeSha256().equals(s.exactStorageScopeSha256()) && object.objectKey().startsWith(prefix)
                && object.matchesLocation(uri.getScheme()+"://"+uri.getRawAuthority()+"/"+object.objectKey(),object.sizeBytes());
    }
    private static String readHash(DataInputStream in)throws IOException{
        var raw=new byte[32];in.readFully(raw);var hex=java.util.HexFormat.of().formatHex(raw);
        if(hex.equals("0".repeat(64)))throw invalid();return hex;
    }
    private static ByteString read(DataInputStream in,int max)throws IOException{
        int n=in.readUnsignedShort();if(n==0||n>max)throw invalid();var bytes=new byte[n];in.readFully(bytes);return ByteString.copyFrom(bytes);}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Incomplete protected Lance physical selection");}
}
