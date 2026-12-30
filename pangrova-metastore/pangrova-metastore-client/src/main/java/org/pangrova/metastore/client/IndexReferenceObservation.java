package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import java.io.*;
import java.util.*;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;

/** Exact write/independent Native verifier roles and the two immutable files. Never an authority to select a new head. */
@Internal
public record IndexReferenceObservation(IndexAuthorityClient.Generation index, UUID attempt, String coordinator,
        String incarnation, IndexSnapshotReference draft, long startedAt, long acknowledgedAt, ObjectRef original,
        ObjectRef policy, Actor writer, Actor observer, String originalSha256) {
    public record Actor(String certificate, String process, long enrollment) {
        public Actor { digestBytes(certificate); digestBytes(process); if(enrollment<=0)throw invalid(); }
        void append(DataOutputStream out)throws IOException{out.write(digestBytes(certificate));out.write(digestBytes(process));out.writeLong(enrollment);}
    }
    public IndexReferenceObservation {
        if(writer.certificate().equals(observer.certificate()) || writer.process().equals(observer.process())
                || startedAt<=Math.max(draft.claimRevision(),draft.pinRevision()) || acknowledgedAt<=startedAt)throw invalid();
        draft.target().requireMatches(original,IndexSnapshotReference.MAX_BYTES);
        policy.requireLimit(IndexSnapshotReference.MAX_BYTES);digestBytes(originalSha256);
    }
    static byte[] lookup(IndexAuthorityClient.Generation id,UUID attempt,boolean attach,long start){
        if(start<=0||attempt.equals(new UUID(0,0)))throw invalid();
        return encode(out->{out.writeByte(1);uuid(out,id.index());out.writeInt(id.generation());uuid(out,attempt);out.writeBoolean(attach);out.writeLong(start);});
    }
    private static void uuid(DataOutputStream out,UUID value)throws IOException{out.writeLong(value.getMostSignificantBits());out.writeLong(value.getLeastSignificantBits());}
    private static UUID uuid(DataInputStream in)throws IOException{return new UUID(in.readLong(),in.readLong());}
    private static String digest(DataInputStream in)throws IOException{
        byte[] d=in.readNBytes(32);if(d.length!=32)throw new EOFException();String hash=HexFormat.of().formatHex(d);digestBytes(hash);return hash;
    }
    private static String text(DataInputStream in,int max)throws IOException{
        int n=in.readUnsignedShort();if(n<=0||n>max)throw invalid();byte[] b=in.readNBytes(n);if(b.length!=n)throw new EOFException();
        return java.nio.charset.StandardCharsets.UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(b)).toString();
    }
    private static Actor actor(DataInputStream in)throws IOException{return new Actor(digest(in),digest(in),in.readLong());}
    static IndexReferenceObservation decode(ByteString bytes,IndexAuthorityClient.Generation index,UUID attempt,boolean attach,long started){
        if(bytes.size()>32*1024)throw invalid();
        try(var in=new DataInputStream(bytes.newInput())){
            if(in.readUnsignedByte()!=1||!uuid(in).equals(index.index())||in.readInt()!=index.generation())throw invalid();
            String writerId=text(in,512),inc=text(in,256),certificate=digest(in);long enrollment=in.readLong();
            if(!text(in,512).equals(attempt.toString())||in.readUnsignedByte()!=(attach?1:0))throw invalid();
            UUID op=uuid(in),table=uuid(in);String root=text(in,4096);
            long claim=in.readLong(),pin=in.readLong(),acl=in.readLong(),catalog=in.readLong(),head=in.readLong(),snap=in.readLong();
            String before=text(in,8192);var previous=ImmutableRootRefCodec.readObject(in);String target=text(in,8192);
            var expected=ImmutableRootRefCodec.readBoundedTarget(in,IndexSnapshotReference.MAX_BYTES);
            var draft=new IndexSnapshotReference(attach,op,table,root,claim,pin,acl,catalog,head,snap,before,previous,target,expected);
            if(started!=in.readLong())throw invalid();long ack=in.readLong();var original=ImmutableRootRefCodec.readObject(in);
            var policy=ImmutableRootRefCodec.readObject(in);var writer=actor(in);var observer=actor(in);
            if(in.read()!=-1||!writer.certificate().equals(certificate)||writer.enrollment()!=enrollment)throw invalid();
            var value=new IndexReferenceObservation(index,attempt,writerId,inc,draft,started,ack,original,policy,writer,observer,
                HexFormat.of().formatHex(hash(ascii("PANGROVA-NATIVE-INDEX-REFERENCE-OBSERVATION-V1\0"),bytes.toByteArray())));
            if(!Arrays.equals(bytes.toByteArray(),value.canonical()))throw invalid();
            return value;
        }catch(IOException ex){throw new IllegalArgumentException("Invalid original index reference",ex);}
    }
    private byte[] canonical(){return encode(out->{out.writeByte(1);owner(out);draft.append(out);out.writeLong(startedAt);out.writeLong(acknowledgedAt);
        ImmutableRootRefCodec.writeObject(out,original);ImmutableRootRefCodec.writeObject(out,policy);writer.append(out);observer.append(out);});}
    void owner(DataOutputStream out)throws IOException{
        uuid(out,index.index());out.writeInt(index.generation());SourceCatalogIntentCodec.text(out,coordinator,512);
        SourceCatalogIntentCodec.text(out,incarnation,256);out.write(digestBytes(writer.certificate()));out.writeLong(writer.enrollment());
        SourceCatalogIntentCodec.text(out,attempt.toString(),512);
    }
    byte[] witness(UUID operation){return encode(out->{owner(out);out.writeByte(17);uuid(out,operation);
        out.writeBoolean(draft.attach());out.writeLong(startedAt);out.writeLong(acknowledgedAt);
        ImmutableRootRefCodec.writeObject(out,policy);writer.append(out);observer.append(out);out.write(digestBytes(originalSha256));});}
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Mismatched original Iceberg reference observation");}
}
