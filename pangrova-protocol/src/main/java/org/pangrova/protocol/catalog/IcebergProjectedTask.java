package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.SpatialOp;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.index.predicate.SpatialQuery;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.TaskRequest;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

/** A read-only direct-result partition containing the complete original roster, never a replacement scan. */
public final class IcebergProjectedTask {
    private IcebergProjectedTask() {}
    public record Index(UUID id,int generation,ByteString files) {}
    public record Selected(ByteString prefix,boolean spatial,long value,Optional<Index> index) {}
    public static Selected inspect(TaskRequest task) {
        var splits=ManagedReadPlan.requireEnvelope(task,256);var first=splits.get(0);
        var residual=IcebergProjectedPlan.inspect(ManagedReadPlan.parse(task.getSubstraitPlan()),first.getSourceId());
        var entries=new TreeMap<String,byte[]>();int count=first.getFileDetail().getIndexEvalHintsCount();if(count>1)throw denied();
        UUID id=null;int generation=-1;
        for(DataSplit s:splits) {
            var revision=ExactSourceReadContract.require(s);
            if(!s.hasIcebergExactTableRoot() || !s.getIcebergExactTableRoot().equals(first.getIcebergExactTableRoot())
                    || !s.getSourceId().equals(first.getSourceId()) || !s.getSourceSnapshot().equals(first.getSourceSnapshot())
                    || !s.getCatalog().equals(first.getCatalog()) || s.getLength()!=revision.sizeBytes() || s.getStartOffset()!=0
                    || s.getFileDetail().getIceberg().getReadMode()!=IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT
                    || s.getFileDetail().getIceberg().getDeleteFilesCount()!=0 || s.getFileDetail().hasSplitConstraint()
                    || s.getFileDetail().getReadUnitCase().getNumber()!=0 || s.getPartitionValuesCount()!=0
                    || s.getFileDetail().getIndexEvalHintsCount()!=count || s.getFileDetail().getIceberg().getSnapshotId()
                        !=first.getFileDetail().getIceberg().getSnapshotId())throw denied();
            var digest=Sha256Digests.sha256();digest.update("PANGROVA-ICEBERG-SPLIT-V1\0".getBytes(StandardCharsets.US_ASCII));
            frame(digest,s.getIcebergExactTableRoot());ref(digest,revision);
            byte[] member=digest.digest(), ack=new byte[0];
            if(count==1){
                var hint=IndexEvalHintProtoCodec.extractHints(s).get(0);
                var ids=UUID.fromString(hint.indexId());if(id==null){id=ids;generation=hint.generation();}
                if(!ids.equals(id)||generation!=hint.generation()||!ids.toString().equals(hint.indexId())
                        ||hint.indexType().getStableId()!=(residual.spatial()?9:3))throw denied();
                if(residual.spatial()){
                    if(!(hint.predicate() instanceof SpatialQuery box)||box.op()!=SpatialOp.INTERSECTS||!box.column().equals("x")
                            || box.minX()!=Math.nextDown(-0.5d)||box.minY()!=Math.nextDown(0d)
                            || box.maxX()!=Math.nextUp(0d)||box.maxY()!=Math.nextUp(0.5d))throw denied();
                }else if(!(hint.predicate() instanceof EqualTo eq)||!eq.column().equals("user_id")
                        || !(eq.value() instanceof Long v) || v!=residual.value())throw denied();
                var d=Sha256Digests.sha256();d.update("PANGROVA-PROJECTED-INDEX-ACK-V1\0".getBytes(StandardCharsets.US_ASCII));
                d.update((byte)hint.indexType().getStableId());frame(d,hint.indexFilePath());ref(d,hint.originalRevision().orElseThrow());
                d.update(HexFormat.of().parseHex(hint.checksum()));ack=d.digest();
            }
            if(entries.putIfAbsent(HexFormat.of().formatHex(member),ack)!=null)throw denied();
        }
        var data=group("PANGROVA-PROJECTED-DATA-V1\0",entries,false);
        var prefix=SubmitTaskRequest.PROJECTION_PREFIX.concat(task.getSubstraitPlanChecksum().getDigest()).concat(data)
            .concat(ByteString.copyFrom(ByteBuffer.allocate(8).putLong(first.getFileDetail().getIceberg().getSnapshotId()).array()));
        return new Selected(prefix,residual.spatial(),residual.value(),count==0?Optional.empty():
                Optional.of(new Index(id,generation,group("PANGROVA-PROJECTED-ARTIFACTS-V1\0",entries,true))));
    }
    /** Only matching reads enter this path; a valid other-purpose task retains its own stricter verifier. */
    public static boolean candidate(TaskRequest task) {
        if(task.getSplitsCount()==0||!task.getSplits(0).hasIcebergExactTableRoot()||task.getSubstraitPlan().size()>1024*1024)
            return false;
        try { IcebergProjectedPlan.inspect(ManagedReadPlan.parse(task.getSubstraitPlan()),task.getSplits(0).getSourceId());return true; }
        catch(IllegalArgumentException other){return false;}
    }

    public static org.pangrova.protocol.v2.TaskAdmissionSealRequest require(TaskRequest task,ByteString signed) {
        var p=inspect(task);var first=task.getSplits(0);
        if(signed.size()>SubmitTaskRequest.MAX_READ_APPROVAL_BYTES||!signed.startsWith(p.prefix()))throw denied();
        var b=signed.substring(p.prefix().size()).asReadOnlyByteBuffer();
        try {
            if(b.getLong()<=0||b.getLong()!=first.getCatalog().getCatalogRevision()
                    ||new UUID(b.getLong(),b.getLong()).equals(new UUID(0,0))||b.getLong()<=0)throw denied();
            for(int i=0;i<2;i++)if(ByteString.copyFrom(b,32).equals(ByteString.copyFrom(new byte[32])))throw denied();
            if(!text(b).equals(first.getCatalog().getCatalogName())||!text(b).equals(first.getCatalog().getCatalogIncarnationId())
                    ||!String.join(".",first.getCatalog().getCatalogName(),text(b),text(b)).equals(first.getSourceId()))throw denied();
            if(b.get()!=(p.spatial()?2:1)||b.getLong()!=p.value())throw denied();
            var sql=text(b);if(sql.length()>1024||!sql.chars().allMatch(c->c>0&&c<128))throw denied();
            var parts=sql.trim().replaceFirst(";\\s*$","").trim().replace("="," = ").trim().split("\\s+");
            String expected=p.spatial()?"select id from "+first.getSourceId()+" where x between -0.5 and 0.0 and y between 0.0 and 0.5":
                    "select * from "+first.getSourceId()+" where user_id = "+p.value();
            if(!String.join(" ",parts).equalsIgnoreCase(expected)||b.get()!=(p.index().isPresent()?1:0))throw denied();
            if(p.index().isPresent()){
                var v=p.index().orElseThrow();
                if(!new UUID(b.getLong(),b.getLong()).equals(v.id())||b.getInt()!=v.generation()
                    ||b.getLong()<=0||!ByteString.copyFrom(b,32).equals(v.files()))throw denied();
            }
            if(!b.hasRemaining())throw denied();
        }catch(java.nio.BufferUnderflowException bad){throw denied();}
        return CanonicalTaskAdmissionSeals.create(task);
    }
    private static String text(ByteBuffer b){
        int n=b.getInt();if(n<=0||n>b.remaining()||n>2048)throw denied();var v=ByteString.copyFrom(b,n);
        if(!v.isValidUtf8())throw denied();return v.toStringUtf8();
    }
    private static ByteString group(String domain,TreeMap<String,byte[]> entries,boolean ack){
        var d=Sha256Digests.sha256();d.update(domain.getBytes(StandardCharsets.US_ASCII));
        d.update(ByteBuffer.allocate(2).putShort((short)entries.size()).array());
        entries.forEach((k,v)->{d.update(HexFormat.of().parseHex(k));if(ack)d.update(v);});
        return ByteString.copyFrom(d.digest());
    }
    private static void ref(MessageDigest d,ExactObjectRevision r){
        d.update((byte)switch(r.provider()){case S3->1;case OSS->2;default->throw denied();});
        d.update(HexFormat.of().parseHex(r.scopeSha256()));frame(d,r.objectKey());frame(d,r.versionId());
        d.update(ByteBuffer.allocate(8).putLong(r.sizeBytes()).array());
    }
    private static void frame(MessageDigest d,String s){var b=s.getBytes(StandardCharsets.UTF_8);
        if(b.length==0||b.length>65535)throw denied();d.update(ByteBuffer.allocate(2).putShort((short)b.length).array());d.update(b);}
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Changed projected Iceberg task");}
}
