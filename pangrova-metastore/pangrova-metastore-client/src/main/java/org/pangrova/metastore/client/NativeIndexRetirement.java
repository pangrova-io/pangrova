package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.v2.TaskReport;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Immutable originals selected by one live table maintenance lease after a real DROP. */
public final class NativeIndexRetirement {
    private NativeIndexRetirement() {}
    private static final UUID NIL = new UUID(0,0);
    public record Selection(String tenant, String principal, long acl, UUID index, int generation,
            UUID table, long dropRevision, String originalSha256, String manifestSha256, long epoch,
            UUID attempt, int rank) {
        public Selection {
            if(acl<=0 || generation<0 || dropRevision<=0 || epoch<=0 || rank<0 || rank>=4096
                    || NIL.equals(index) || NIL.equals(table) || NIL.equals(attempt)) throw invalid();
            Objects.requireNonNull(index);Objects.requireNonNull(table);Objects.requireNonNull(attempt);
            digestBytes(originalSha256);digestBytes(manifestSha256);
        }
        public Selection at(int n) {
            return new Selection(tenant,principal,acl,index,generation,table,dropRevision,originalSha256,manifestSha256,epoch,attempt,n);
        }
        ByteString encode(CurrentCoordinatorEnrollment h) {
            if(h.getEnrollmentRevision()<=0||h.getCertificateSha256().size()!=32) throw invalid();
            return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
                out.writeByte(1);text(out,tenant,256);text(out,principal,1024);out.writeLong(acl);
                uuid(out,index);out.writeInt(generation);uuid(out,table);out.writeLong(dropRevision);
                out.write(digestBytes(originalSha256));out.write(digestBytes(manifestSha256));
                out.writeLong(epoch);uuid(out,attempt);out.writeShort(rank);
                text(out,h.getIdentity().getCoordinatorId(),512);text(out,h.getIdentity().getIncarnation(),256);
                out.write(h.getCertificateSha256().toByteArray());out.writeLong(h.getEnrollmentRevision());
                text(out,attempt.toString(),512);
            }));
        }
    }
    public record Slot(org.pangrova.protocol.v2.ArtifactObject object,String originalSha256,long started,String delegateSha256,
            long witnessed,java.util.Optional<org.pangrova.common.enums.ExactObjectReclaimObservation> grade,
            java.util.Optional<org.pangrova.common.enums.ExactObjectAbsenceReason> reason,java.util.Optional<java.time.Instant> recordedAt) {}
    public record Rank(long declarationRevision,long publicationRevision,long dropRevision,String reportsSha256,
            int total,int rank, TaskReport report,String job,int nextRank,int nextOrdinal,long lastRevision,
            boolean sealed,java.util.List<Slot> slots) {
        public Rank {slots=java.util.List.copyOf(slots);}
    }

    static Rank rank(Selection q,ByteString value){return rank(q.tenant(),q.index(),q.generation(),q.rank(),q.originalSha256(),q.manifestSha256(),q.dropRevision(),value);}
    static Rank rank(String tenant,UUID index,int generation,int selectedRank,String originalSha,String manifestSha,long requiredDrop,ByteString value){
        try {
            var b=value.asReadOnlyByteBuffer();
            boolean audit=requiredDrop==0;
            if(b.get()!=(audit?4:2))throw invalid();
            long issued=b.getLong(),published=b.getLong(),drop=b.getLong();
            if(!(0<issued&&issued<published&&published<drop&&(requiredDrop==0||drop==requiredDrop)))throw invalid();
            if(!hex(b).equals(originalSha) || !hex(b).equals(manifestSha))throw invalid();
            var reports=hex(b);digestBytes(reports);
            int total=Short.toUnsignedInt(b.getShort()),n=Short.toUnsignedInt(b.getShort()),len=b.getInt();
            if(n!=selectedRank||total<2||total>4096||n>=total||len<1||len>b.remaining())throw invalid();
            byte[] bytes=new byte[len];b.get(bytes);var t=TaskReport.parseFrom(bytes);
            if(!t.getUnknownFields().asMap().isEmpty()||!java.util.Arrays.equals(bytes,t.toByteArray())||
                    t.getStateValue()!=4||t.getReportOriginValue()!=1||t.getExecutionDrainStateValue()!=1||
                    t.hasError()||!t.hasArtifactWork()||t.getArtifactWork().hasError()||
                    t.getArtifactWork().getOutputsCount()<1||t.getArtifactWork().getOutputsCount()>3)throw invalid();
            int size=Short.toUnsignedInt(b.getShort());if(size==0||size>1024||size>b.remaining())throw invalid();
            var raw=new byte[size];b.get(raw);String job=java.nio.charset.StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT).decode(ByteBuffer.wrap(raw)).toString();
            String prefix="index-build:tenant-"+org.pangrova.common.crypto.Sha256Digests.sha256Hex(tenant).substring(0,32)
                    +":"+index+":generation:"+generation+":attempt:";
            if(!job.startsWith(prefix)||!job.substring(prefix.length()).matches("[0-9a-f]{64}"))throw invalid();
            int next=Short.toUnsignedInt(b.getShort()),ordinal=Byte.toUnsignedInt(b.get());long last=b.getLong();
            int sealed=Byte.toUnsignedInt(b.get()),width=Byte.toUnsignedInt(b.get());
            if(next>total||ordinal>=3||next==total&&ordinal!=0||last<drop||sealed>1||sealed==1&&(next!=total||last==drop)
                    ||width!=t.getArtifactWork().getOutputsCount()||next==n&&ordinal>=width)throw invalid();
            var original=t.getArtifactWork().getOutputsList().stream().sorted(
                    java.util.Comparator.comparingInt(org.pangrova.protocol.v2.ArtifactObject::getOrdinal)).toList();
            var slots=new java.util.ArrayList<Slot>();
            for(int i=0;i<width;i++){
                var obj=original.get(i);String hash=hex(b,i);
                if(obj.getOrdinal()!=i||!org.pangrova.common.crypto.Sha256Digests.sha256Hex(obj.toByteArray()).equals(hash))throw invalid();
                int kind=Byte.toUnsignedInt(b.get());long started=0,witnessed=0;String owner=null;
                org.pangrova.common.enums.ExactObjectReclaimObservation grade=null;
                org.pangrova.common.enums.ExactObjectAbsenceReason reason=null;java.time.Instant recorded=null;
                if(kind>2||((n<next||n==next&&i<ordinal)!=(kind==2))
                        ||kind==1&&(n!=next||i!=ordinal))throw invalid();
                if(kind!=0){started=b.getLong();owner=hex(b);digestBytes(owner);if(started<=drop)throw invalid();}
                if(kind==2){witnessed=b.getLong();if(witnessed<=started||witnessed>last)throw invalid();
                    grade=switch(b.get()){case 1->org.pangrova.common.enums.ExactObjectReclaimObservation.AFTER_DELETE_REQUEST;
                        case 2->org.pangrova.common.enums.ExactObjectReclaimObservation.ALREADY_ABSENT;default->throw invalid();};
                    reason=switch(b.get()){case 1->org.pangrova.common.enums.ExactObjectAbsenceReason.NO_SUCH_KEY;
                        case 2->org.pangrova.common.enums.ExactObjectAbsenceReason.NO_SUCH_VERSION;default->throw invalid();};
                    if(audit){long seconds=b.getLong();int nano=b.getInt();if(seconds<0||nano<0||nano>=1_000_000_000)throw invalid();recorded=java.time.Instant.ofEpochSecond(seconds,nano);}
                }
                slots.add(new Slot(obj,hash,started,owner,witnessed,java.util.Optional.ofNullable(grade),java.util.Optional.ofNullable(reason),java.util.Optional.ofNullable(recorded)));
            }
            if(b.hasRemaining())throw invalid();
            return new Rank(issued,published,drop,reports,total,n,t,job,next,ordinal,last,sealed==1,slots);
        } catch(java.nio.BufferUnderflowException|java.io.IOException bad){
            throw new IllegalArgumentException("Malformed original Native index retirement rank",bad);
        }
    }
    private static String hex(ByteBuffer b,int expectedOrdinal){
        if(Byte.toUnsignedInt(b.get())!=expectedOrdinal)throw invalid();return hex(b);
    }
    private static String hex(ByteBuffer b){var h=new byte[32];b.get(h);return java.util.HexFormat.of().formatHex(h);}
    private static void uuid(java.io.DataOutputStream out,UUID id)throws java.io.IOException{
        out.writeLong(id.getMostSignificantBits());out.writeLong(id.getLeastSignificantBits());
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid original Native index retirement selector or report");}
}
