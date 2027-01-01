package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.RetainedBlobReadDetail;
import org.pangrova.protocol.v2.TaskRequest;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** Private typed grant for one original Dataset Flight DAG task. Not a GET or a table-free SQL grant. */
public final class DatasetBlobFlightTask {
    public static final ByteString MARKER = ByteString.copyFrom(new byte[]{(byte) 0xff,'D','B','F'});
    private static final int MAX = 1536;
    private DatasetBlobFlightTask() {}

    public record Original(String tenant,String catalog,String schema,String dataset,long datasetVersion,ByteString hold,
            ByteString lease,long catalogRevision,UUID table,long version,int field,String name,ByteString datasetManifest,
            ByteString membership,ByteString manifest,ByteString scope,ByteString detail,ByteString release,ByteString inventory,
            long row,long offset,int length) {
        public Original {
            if(row<0 || offset<0 || length<0 || offset>Long.MAX_VALUE-length || datasetVersion<=0 || catalogRevision<=0 || version<=0 || field<=0 || table.equals(new UUID(0,0)))throw invalid();
            for(String id:List.of(tenant,catalog,schema,dataset)){text(id,1024);if(id.equals("*"))throw invalid();}
            text(name,256);if(name.equals("*"))throw invalid();
            for(var h:List.of(hold,lease,datasetManifest,membership,manifest,scope,detail,release,inventory))digest(h);
        }
        byte[] canonical() {
            try(var bytes=new ByteArrayOutputStream();var out=new DataOutputStream(bytes)){
                out.writeInt(0x44424631);
                for(String s:List.of(tenant,catalog,schema,dataset))frame(out,text(s,1024));
                out.writeLong(datasetVersion);hold.writeTo(out);lease.writeTo(out);out.writeLong(catalogRevision);
                out.writeLong(table.getMostSignificantBits());out.writeLong(table.getLeastSignificantBits());out.writeLong(version);
                out.writeInt(field);frame(out,text(name,256));
                for(var h:List.of(datasetManifest,membership,manifest,scope,detail,release,inventory))h.writeTo(out);
                out.writeLong(row);out.writeLong(offset);out.writeInt(length);
                if(bytes.size()>MAX)throw invalid();return bytes.toByteArray();
            }catch(IOException impossible){throw new IllegalStateException(impossible);}
        }
        public ByteString requestFingerprint(){return request(tenant,catalog,schema,dataset,datasetVersion,datasetManifest,name,row,offset,length);}
        public ByteString prefix() {
            var wire=canonical();
            return MARKER.concat(ByteString.copyFrom(ByteBuffer.allocate(2).putShort((short)wire.length).array())).concat(ByteString.copyFrom(wire));
        }
        public void requireTask(TaskRequest task) {
            var read=RetainedBlobReadContract.directLeaf(task).orElseThrow(DatasetBlobFlightTask::invalid);
            var s=read.getSelection();var a=s.getAcceptedSnapshot();var cat=a.getCatalog();
            if(!RetainedBlobReadContract.requireSelectedTask(task,datasetManifest,cat).equals(read)
                    || !task.getSecurity().getTenantId().equals(tenant) || !a.getTenantId().equals(tenant)
                    || a.getClosureProfile()!=org.pangrova.protocol.v2.LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK
                    || !cat.getConnectorProvider().equals("lance") || cat.getCatalogRevision()!=catalogRevision
                    || a.getTableGeneration()<=0 || !OriginalBlobReadControlCommand.tableUuid(tenant,cat.getCatalogName(),cat.getCatalogIncarnationId(),
                            a.getTableId(),a.getTableGeneration()).equals(table) || a.getVersion()!=version
                    || s.getFieldId()!=field || !s.getFieldName().equals(name) || !a.getExactRevisionScopeSha256().equals(scope)
                    || !HexFormat.of().formatHex(membership.toByteArray()).equals(a.getMembershipId()) || !a.getManifestSha256().getDigest().equals(manifest)
                    || s.getStableRowId()!=row || read.getRangeOffset()!=offset || read.getRangeLength()!=length || !hash(read).equals(detail))throw invalid();
        }
    }
    /** Canonical original authenticated endpoint request. No diagnostic SQL label is used as identity. */
    public static ByteString request(String tenant,String catalog,String schema,String dataset,long version,ByteString manifest,
            String field,long row,long offset,int length) {
        if(version<=0 || row<0 || offset<0 || length<0 || offset>Long.MAX_VALUE-length || field.equals("*"))throw invalid();
        digest(manifest);
        try(var bytes=new ByteArrayOutputStream();var out=new DataOutputStream(bytes)){
            out.writeInt(0x44465231);
            for(String value:List.of(tenant,catalog,schema,dataset)){if(value.equals("*"))throw invalid();frame(out,text(value,1024));}
            out.writeLong(version);manifest.writeTo(out);frame(out,text(field,256));out.writeLong(row);out.writeLong(offset);out.writeInt(length);
            return ByteString.copyFrom(Sha256Digests.sha256().digest(bytes.toByteArray()));
        }catch(IOException impossible){throw new IllegalStateException(impossible);}
    }
    public static boolean candidate(TaskRequest task) {
        return RetainedBlobReadContract.directLeaf(task).map(detail->detail.getSelection().getAcceptedSnapshot().getClosureProfile()
                ==org.pangrova.protocol.v2.LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK).orElse(false);
    }
    public static Original require(TaskRequest task,ByteString signed){
        if(!signed.startsWith(MARKER) || signed.size()<6)throw invalid();
        var b=signed.asReadOnlyByteBuffer();b.position(4);int n=Short.toUnsignedInt(b.getShort());
        if(n<=0||n>MAX||b.remaining()<n)throw invalid();
        var raw=b.slice();raw.limit(n);
        try{
            if(raw.getInt()!=0x44424631)throw invalid();
            var v=new Original(read(raw,1024),read(raw,1024),read(raw,1024),read(raw,1024),raw.getLong(),get(raw),get(raw),
                    raw.getLong(),new UUID(raw.getLong(),raw.getLong()),raw.getLong(),raw.getInt(),read(raw,256),
                    get(raw),get(raw),get(raw),get(raw),get(raw),get(raw),get(raw),raw.getLong(),raw.getLong(),raw.getInt());
            if(raw.hasRemaining() || !signed.startsWith(v.prefix()))throw invalid();
            v.requireTask(task);return v;
        }catch(java.nio.BufferUnderflowException truncated){throw invalid();}
    }
    public static ByteString hash(RetainedBlobReadDetail read){return ByteString.copyFrom(Sha256Digests.sha256().digest(read.toByteArray()));}
    private static ByteString get(ByteBuffer b){byte[] h=new byte[32];b.get(h);return ByteString.copyFrom(h);}
    private static String read(ByteBuffer b,int max){int n=Short.toUnsignedInt(b.getShort());if(n<=0||n>max||b.remaining()<n)throw invalid();
        var v=new byte[n];b.get(v);var s=ByteString.copyFrom(v);if(!s.isValidUtf8())throw invalid();return s.toStringUtf8();}
    private static void digest(ByteString h){if(h==null||h.size()!=32||h.equals(ByteString.copyFrom(new byte[32])))throw invalid();}
    private static byte[] text(String s,int max){var b=s.getBytes(StandardCharsets.UTF_8);if(s.isBlank()||!s.equals(s.strip())||s.chars().anyMatch(Character::isISOControl)
            ||b.length>max||!s.equals(new String(b,StandardCharsets.UTF_8)))throw invalid();return b;}
    private static void frame(DataOutputStream o,byte[] v)throws IOException{o.writeShort(v.length);o.write(v);}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Changed original Dataset Flight task");}
}
