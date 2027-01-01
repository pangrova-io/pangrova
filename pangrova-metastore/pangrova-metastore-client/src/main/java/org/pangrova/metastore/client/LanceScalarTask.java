package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract;
import org.pangrova.protocol.v2.TaskRequest;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;

/** Whole scalar SELECT only: same task seal, roster, source, committed version and immutable receipts. */
public final class LanceScalarTask {
    private LanceScalarTask(){}
    public static ByteString approval(LanceScalarRead.Ordinary r,long auth,TaskRequest task){
        var splits=org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.requireRoster(task);var split=splits.get(0);var p=r.fragmentPin(auth);
        if (p.ossBtree() != OrdinaryLanceScalarTaskContract.ossBtree(task)) throw invalid();
        if (p.ossBtree()) {
            LanceBtreeReadEvidence.require(r.btree().orElseThrow(), task);
        } else if (!p.bytes().equals(split.getFileDetail().getScanPartition().getOrdinaryLanceScalarPin())) throw invalid();
        var canonical=encode(out->{
            out.writeInt(p.ossBtree() ? 0x4c425431 : 0x4c535431);SourcePublicationIntentCodec.writeSourceIdentity(out,r.source());
            out.writeLong(p.revision());out.writeLong(p.version());out.writeLong(p.headRevision());
            for(var h:new String[]{p.ownerSource(),p.fingerprint(),p.manifest(),Sha256Digests.sha256Hex(task.getSubstraitPlan().toByteArray()),
                    org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.rosterDigest(task)})out.write(digestBytes(h));});
        var prefix=org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.MARKER.concat(ByteString.copyFrom(encode(out->frame(out,canonical))));
        org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.require(task,prefix);return prefix;
    }
    /** Worker-side check of the exact original OSS selection against its independently authorized task. */
    public static void requireBtreeEvidence(TaskRequest task, ByteString signed, ByteString input) {
        var canonical = OrdinaryLanceScalarTaskContract.require(task, signed);
        if (!OrdinaryLanceScalarTaskContract.ossBtree(task) || input.size() > 96 * 1024) throw invalid();
        try (var in = new DataInputStream(input.newInput())) {
            if (in.readInt() != 0x4c425731 || !read(in, 1800).equals(canonical)) throw invalid();
            LanceBtreeReadEvidence.require(task, in);
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid B-tree read evidence", malformed);
        }
    }

    public record Evidence(long generation,String scope,long rows,ObjectRef manifest,List<ObjectRef> data,List<String> projected){
        public Evidence{data=List.copyOf(data);projected=List.copyOf(projected);}
    }
    public static Evidence evidence(TaskRequest task,ByteString signed,ByteString input){
        var canonical=org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.require(task,signed);
        var split=task.getSplits(0);var p=org.pangrova.protocol.catalog.OrdinaryLanceScalarPin.decode(split.getFileDetail().getScanPartition().getOrdinaryLanceScalarPin());
        var projection=org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.requirePlan(task.getSubstraitPlan(),split.getSourceId());
        if(input.size()>96*1024)throw invalid();
        try(var in=new DataInputStream(input.newInput());var owner=new DataInputStream(canonical.newInput())){
            if(in.readInt()!=0x4c535731 || !read(in,1800).equals(canonical) || owner.readInt()!=0x4c535431)throw invalid();
            for(int i=0;i<7;i++)read(owner,2048);
            long generation=owner.readLong();owner.readLong();byte[] scope=new byte[32];owner.readFully(scope);
            String scopeSha=java.util.HexFormat.of().formatHex(scope);
            long rows=in.readLong();if(rows<0)throw invalid();
            var manifest=ImmutableRootRefCodec.readObject(in);manifest.requireLimit(8L<<20);
            String prefix=java.net.URI.create(split.getOpaqueLocation()).getRawPath().substring(1)+"/";
            if(!manifest.revision().provider().equals(org.pangrova.common.enums.StorageType.S3)
                    || !manifest.revision().scopeSha256().equals(scopeSha) || !p.manifest().equals(manifest.contentSha256())
                    || !manifest.revision().objectKey().equals(prefix+"_pangrova/prepared/"+p.fingerprint()+".manifest"))throw invalid();
            int count=in.readUnsignedShort();if(count>256 || count==0&&rows>0)throw invalid();
            var files=new java.util.ArrayList<ObjectRef>();var keys=new HashSet<String>();
            for(int i=0;i<count;i++){
                var f=ImmutableRootRefCodec.readObject(in);f.requireLimit(64L<<20);String key=f.revision().objectKey();
                if(f.revision().provider()!=manifest.revision().provider() || !f.revision().scopeSha256().equals(scopeSha)
                        || !key.startsWith(prefix+"data/") || !key.endsWith(".lance") || !keys.add(key))throw invalid();
                files.add(f);
            }
            long fragmentRows=0;for(var s:task.getSplitsList()){var v=s.getFileDetail().getScanPartition();
                fragmentRows=Math.addExact(fragmentRows,v.hasVisibleRows()?v.getVisibleRows():v.getPhysicalRows());}
            if(in.read()!=-1 || rows!=fragmentRows || generation<=0)throw invalid();
            return new Evidence(generation,scopeSha,rows,manifest,files,projection);
        }catch(IOException malformed){throw new IllegalArgumentException("Invalid ordinary scalar task evidence",malformed);}
    }
    private static ByteString read(DataInputStream in,int max)throws IOException{
        int n=in.readUnsignedShort();if(n<=0||n>max)throw invalid();var b=new byte[n];in.readFully(b);return ByteString.copyFrom(b);
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Different original ordinary scalar source");}
}
