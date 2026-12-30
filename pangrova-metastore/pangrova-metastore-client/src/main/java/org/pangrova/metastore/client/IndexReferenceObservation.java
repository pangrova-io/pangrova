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
    public record Base(UUID table,String root,long head,long snapshot,String uri,ObjectRef previous,ObjectRef policy,Actor writer,Actor observer) {
        public Base {
            if(writer.certificate().equals(observer.certificate()) || writer.process().equals(observer.process()))throw invalid();
            policy.requireLimit(IndexSnapshotReference.MAX_BYTES);
        }
        /** PKIX and the currently selected independent role's exact leaf are both required, before sending any request. */
        public javax.net.ssl.X509ExtendedTrustManager observerTrust(java.nio.file.Path roots) {
            try { return MetaPeerTrust.create(roots,observer.certificate()); }
            catch(Exception failure){throw new IllegalArgumentException("Invalid private observer trust",failure);}
        }
    }
    public static IndexReferenceObservation acknowledged(IndexAuthorityClient.Generation id,UUID attempt,
            org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment enrollment,IndexSnapshotReference draft,
            long started,long ack,ObjectRef actual,Base base) {
        var principal=enrollment.getIdentity();
        if(!enrollment.hasIdentity()||!base.table().equals(draft.tableUuid())||base.head()!=draft.headRevision()
                ||!base.uri().equals(draft.previousUri())||!base.previous().equals(draft.previous())
                ||base.writer().enrollment()!=enrollment.getEnrollmentRevision()
                ||!base.writer().certificate().equals(HexFormat.of().formatHex(enrollment.getCertificateSha256().toByteArray())))throw invalid();
        byte[] bytes=encode(out->{out.writeByte(1);uuid(out,id.index());out.writeInt(id.generation());
            SourceCatalogIntentCodec.text(out,principal.getCoordinatorId(),512);SourceCatalogIntentCodec.text(out,principal.getIncarnation(),256);
            out.write(digestBytes(base.writer().certificate()));out.writeLong(base.writer().enrollment());
            SourceCatalogIntentCodec.text(out,attempt.toString(),512);draft.append(out);out.writeLong(started);out.writeLong(ack);
            ImmutableRootRefCodec.writeObject(out,actual);ImmutableRootRefCodec.writeObject(out,base.policy());base.writer().append(out);base.observer().append(out);});
        return decode(ByteString.copyFrom(bytes),id,attempt,draft.attach(),started);
    }
    static byte[] baseLookup(IndexAuthorityClient.Generation id,UUID attempt,long claim,long pin){
        if(claim<=0||pin<=0||attempt.equals(new UUID(0,0)))throw invalid();
        return encode(out->{out.writeByte(2);uuid(out,id.index());out.writeInt(id.generation());uuid(out,attempt);out.writeLong(claim);out.writeLong(pin);});
    }
    static Base decodeBase(ByteString wire,byte[] original){
        if(wire.size()>16*1024)throw invalid();
        try(var in=new DataInputStream(wire.newInput())){
            if(!Arrays.equals(original,in.readNBytes(original.length)))throw invalid();
            var b=new Base(uuid(in),text(in,4096),in.readLong(),in.readLong(),text(in,8192),ImmutableRootRefCodec.readObject(in),ImmutableRootRefCodec.readObject(in),actor(in),actor(in));
            b.previous().requireLimit(IndexSnapshotReference.MAX_BYTES);
            if(in.read()!=-1||b.table().equals(new UUID(0,0))||b.snapshot()<=0||b.head()<=0||!b.uri().startsWith(b.root()+"/metadata/")
                    ||!b.previous().revision().matchesLocation(b.uri(),b.previous().revision().sizeBytes()))throw invalid();
            byte[] canonical=encode(out->{out.write(original);uuid(out,b.table());SourceCatalogIntentCodec.text(out,b.root(),4096);
                out.writeLong(b.head());out.writeLong(b.snapshot());SourceCatalogIntentCodec.text(out,b.uri(),8192);ImmutableRootRefCodec.writeObject(out,b.previous());ImmutableRootRefCodec.writeObject(out,b.policy());b.writer().append(out);b.observer().append(out);});
            if(!Arrays.equals(wire.toByteArray(),canonical))throw invalid();return b;
        }catch(IOException e){throw new IllegalArgumentException("Invalid original index reference base",e);}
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
