package org.pangrova.metastore.client;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;

import com.google.protobuf.ByteString;

import io.grpc.*;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.*;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.*;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;

/** Original actor, admitted write and one immutable SDK target. A read is never a PUT grant. */
@Internal
public final class ManagedNativeSlotClient {
    private static final int PACKET = 256 * 1024, ENVELOPE = PACKET + 8192;
    private static final MethodDescriptor<
                    ReadManagedIcebergCatalogRequest, ReadManagedIcebergCatalogResponse>
            READ =
                    MetaWireCodec.boundedResponse(
                            SourceAuthorityServiceGrpc.getReadManagedIcebergCatalogMethod(),
                            ReadManagedIcebergCatalogResponse.parser(),
                            ENVELOPE);
    private final Channel channel;
    private final ReadRoute route;
    private final String leaf;

    ManagedNativeSlotClient(Channel channel, MetaRoute r, String localLeaf) {
        this.channel = Objects.requireNonNull(channel);
        route = MetaWireCodec.encodeRoute(r);
        leaf = localLeaf;
        if (!route.getScopeId()
                .equals(ByteString.copyFromUtf8("system/security-source-publication/v1")))
            throw bad();
    }

    @FunctionalInterface
    public interface ProofPages {
        byte[] read(TransferObject exact, int remainingBytes) throws IOException;
    }

    public enum Phase {
        RESERVED,
        STARTED,
        ADMITTED,
        ACKNOWLEDGED,
        VERIFIED
    }

    public record Slot(
            Address address,
            String commitment,
            TransferTarget target,
            Phase phase,
            Optional<RaftLogId> cut,
            Optional<String> claim,
            Optional<Instant> deadline,
            Optional<TransferObject> original) {}

    /**
     * Page bytes are returned only to the signed writer; an observer receives an acknowledged
     * object only.
     */
    public record Checkpoint(UUID source,int stage){}
    public record Archive(String checkpoint,String stableTable,String key,int stage){}
    public record Observation(
            String journal,
            String custody,
            Actor actor, Actor peer,
            boolean metadataObject,
            ByteString path,
            ByteString pageBytes,
            Optional<Slot> slot,
            Instant validThrough,Optional<ReserveSdkTarget> reservation,Optional<Checkpoint> checkpoint,Optional<Archive> archive) {
        public Observation(String j,String c,Actor a,Actor p,boolean m,ByteString path,ByteString body,Optional<Slot> s,Instant t,Optional<ReserveSdkTarget> r,Optional<Checkpoint> k){
            this(j,c,a,p,m,path,body,s,t,r,k,Optional.empty());
        }
        public Observation(String journal,String custody,Actor actor,Actor peer,boolean metadataObject,
                ByteString path,ByteString pageBytes,Optional<Slot> slot,Instant validThrough){
            this(journal,custody,actor,peer,metadataObject,path,pageBytes,slot,validThrough,Optional.empty(),Optional.empty());
        }
        /** Never substitutes for PKIX or hostname verification. Only the actual original peer is trusted. */
        public javax.net.ssl.X509ExtendedTrustManager peerTrust(java.nio.file.Path roots){
            try{return MetaPeerTrust.create(roots,peer.certificateSha256());}
            catch(Exception e){throw new IllegalArgumentException("Invalid qualified native proof peer trust",e);}
        }
    }

    private record Page(TransferObject object, byte[] raw) {}

    public Observation read(
            Write w,
            ByteString admission,
            TransferTarget target,
            boolean observer,
            ProofPages cold,
            Instant end,
            MetaCallDeadline flow)
            throws IOException {
        return read(w,admission,target,observer,false,cold,end,flow);
    }
    public Observation read(Write w,ByteString admission,TransferTarget target,boolean observer,boolean checkpoint,
                            ProofPages cold,Instant end,MetaCallDeadline flow)throws IOException{
        return readInternal(w,admission,target,observer,checkpoint,0,null,0,cold,end,flow).observation();
    }
    /** Actual original per-write record. No effect address or token, no provider listing. */
    public record InventoryRow(UUID id,TransferTarget target,Phase phase,Optional<TransferObject> original){}
    private record Response(Observation observation,List<InventoryRow> rows,Optional<SdkSelection> sdk){
        Response(Observation observation,List<InventoryRow> rows){this(observation,rows,Optional.empty());}
    }
    public record ParentArchive(String fingerprint,long snapshot,long sequence,long members,String membership,TransferObject proof){}
    public record Proposed(String commitment,SdkCandidate candidate){}
    /** Two exact versions of TABLE metadata and only the qualified immutable membership stream(s). No URI or token from the request. */
    public record SdkSelection(Observation source,boolean privateRefresh,boolean prepared,String stableTable,String checkpoint,String archiveSlot,TransferObject base,
             Optional<ParentArchive> parent,TransferObject next,TransferObject archive,Optional<Proposed> proposed){}
    public SdkSelection sdkSelection(Write w,ByteString admission,boolean observer,Instant end,MetaCallDeadline flow)throws IOException{
        return readInternal(w,admission,null,observer,false,observer?10:9,null,0,(o,n)->{throw new IOException("Unexpected SDK lookup page");},end,flow).sdk().orElseThrow();
    }
    private static Response reply(Observation state){return new Response(state,List.of());}
    private static void requireMinted(UUID id){
        if((id.getMostSignificantBits() & ~3L)!=0x50414e47534c8000L
            ||(id.getLeastSignificantBits() & 0xc000000000000000L)!=0x8000000000000000L
            ||((id.getMostSignificantBits()&3L)==0 && (id.getLeastSignificantBits() & 0x3fffffffffffffffL)==0))throw bad();
    }
    public List<InventoryRow> approvedInventory(Write w,ByteString admission,UUID after,int maximum,ProofPages cold,Instant end,MetaCallDeadline flow)throws IOException{
        if(maximum<1||maximum>256)throw bad();if(after!=null)requireMinted(after);
        return readInternal(w,admission,null,false,false,4,after,maximum,cold,end,flow).rows();
    }
    /** Only the bound original archive. Targetless inspection gives the fixed key and actual sealed checkpoint, not a provider permit. */
    public Observation archive(Write w,ByteString admission,TransferTarget target,boolean observer,Instant end,MetaCallDeadline flow)throws IOException{
        if(observer&&target==null)throw bad();
        return readInternal(w,admission,target,observer,false,target==null?6:observer?8:7,null,0,(o,n)->{throw new IOException("Unexpected membership lookup path");},end,flow).observation();
    }
    public InventoryRow approvedTarget(Write w,ByteString admission,TransferTarget t,ProofPages cold,Instant end,MetaCallDeadline flow)throws IOException{
        return readInternal(w,admission,Objects.requireNonNull(t),false,false,5,null,1,cold,end,flow).rows().get(0);
    }
    private Response readInternal(Write w,ByteString admission,TransferTarget target,boolean observer,boolean checkpoint,int mode,UUID after,int maximum,
             ProofPages cold,Instant end,MetaCallDeadline flow)throws IOException{
        Objects.requireNonNull(cold);
        if (admission.size() != 32) throw bad();
        var pages = new ArrayList<Page>();
        int budget = PACKET;
        String j = null, c = null;
        flow.limit(end);
        for (int n = 0; n <= 32; n++) {
            var raw = probe(w,admission,target,observer,checkpoint,j,c,pages,mode,after,maximum);
            if (raw.length > PACKET) throw bad();
            var id = w.identity();
            var req =
                    ReadManagedIcebergCatalogRequest.newBuilder()
                            .setRoute(route)
                            .setTenant(id.tenant())
                            .setPrincipal(w.principal())
                            .setCatalog(id.catalog())
                            .setAbsoluteDeadline(MetaWireCodec.encodeInstant(end))
                            .setManagedNativeSlot(ByteString.copyFrom(raw))
                            .build();
            var reply = MetaClient.unary(channel, READ, req, ENVELOPE, flow);
            var through =
                    ManagedCatalogObservation.requireNativeSlot(
                            route,
                            reply,
                            id.catalog(),
                            id.deploymentIncarnation(),
                            id.deploymentRevision(),
                            end);
            flow.limit(through);
            var data = reply.getObservation().getManagedNativeSlot();
            if (data.isEmpty() || data.size() > PACKET) throw bad();
            try (var in = new DataInputStream(data.newInput())) {
                if (in.readUnsignedByte() != 2
                        || !java.security.MessageDigest.isEqual(
                                bytes(in, 32), Sha256Digests.sha256().digest(raw))) throw bad();
                String j2 = hash(in), c2 = hash(in);
                var actor = new Actor(hash(in), hash(in), in.readLong());
                var peer=new Actor(hash(in),hash(in),in.readLong());
                if (actor.certificateSha256().equals(peer.certificateSha256())||actor.permanentProcessSha256().equals(peer.permanentProcessSha256())
                        ||observer&&!w.owner().coordinatorCertificate().equals(peer.certificateSha256())||!leaf.equals(actor.certificateSha256())
                        || !observer && !leaf.equals(w.owner().coordinatorCertificate())
                        || j != null && (!j.equals(j2) || !c.equals(c2))) throw bad();
                j = j2;
                c = c2;
                int which = in.readUnsignedByte();
                if(mode==9||mode==10){
                    if(which!=9||checkpoint||target!=null||n!=0)throw bad();
                    int privateRole=in.readUnsignedByte();int done=in.readUnsignedByte();if(privateRole>1||done>1||observer&&done!=0)throw bad();var stable=hash(in);var cp=hash(in);var archiveSlot=hash(in);
                    if(!stable.equals(ManagedFormatIntentCodec.stableTable(w)))throw bad();
                    var base=TransferObject.read(in);int old=in.readUnsignedByte();if(old>1)throw bad();
                    Optional<ParentArchive> parent=Optional.empty();
                    if(old==1){var orig=new ParentArchive(hash(in),in.readLong(),in.readLong(),in.readLong(),hash(in),TransferObject.read(in));
                        if(orig.snapshot()<=0||orig.sequence()<=0||orig.members()<=0||orig.members()>100000||orig.fingerprint().equals(w.fingerprint()))throw bad();
                        requireArchive(w,stable,orig.fingerprint(),orig.proof());parent=Optional.of(orig);}
                    var next=TransferObject.read(in);var archive=TransferObject.read(in);
                    var root=java.net.URI.create(w.identity().tableRoot()).getRawPath().substring(1)+"/";
                    for(var o:List.of(base,next))if(!o.revision().scopeSha256().equals(w.identity().storageNamespaceSha256())||
                        !o.revision().objectKey().startsWith(root)||o.revision().sizeBytes()<=0)throw bad();
                    if(base.revision().objectKey().equals(next.revision().objectKey()))throw bad();
                    requireArchive(w,stable,w.fingerprint(),archive);
                    int voted=in.readUnsignedByte();if(voted>1||observer&&voted==0)throw bad();
                    Optional<Proposed> proposed=Optional.empty();
                    if(voted==1){var vote=new Proposed(hash(in),new SdkCandidate(in.readLong(),in.readLong(),in.readLong(),hash(in),hash(in),hash(in)));
                        if(!vote.candidate().metadata().equals(next.contentSha256())||vote.candidate().sequence()!=Math.addExact(parent.map(ParentArchive::sequence).orElse(0L),1))throw bad();
                        proposed=Optional.of(vote);}
                    if(in.read()!=-1)throw bad();
                    var ob=new Observation(j,c,actor,peer,false,ByteString.EMPTY,ByteString.EMPTY,Optional.empty(),through);
                    return new Response(ob,List.of(),Optional.of(new SdkSelection(ob,privateRole==1,done==1,stable,cp,archiveSlot,base,parent,next,archive,proposed)));
                }
                if (which == 1) {
                    var original = TransferObject.read(in);
                    var r = original.revision();
                    if (in.read() != -1
                            || n == 32
                            || r.sizeBytes() <= 0
                            || r.sizeBytes() > budget
                            || pages.stream().anyMatch(p -> p.object().equals(original))
                            || !w.proofNamespace().providerScopeSha256().equals(r.scopeSha256()))
                        throw bad();
                    // Only exact versions that the server proved reachable under this job may be
                    // read.
                    flow.requireLive();
                    byte[] actual = cold.read(original, budget);
                    flow.requireLive();
                    if (actual == null
                            || actual.length != r.sizeBytes()
                            || !Sha256Digests.sha256Hex(actual).equals(original.contentSha256()))
                        throw bad();
                    budget -= actual.length;
                    pages.add(new Page(original, actual.clone()));
                    continue;
                }
                if(mode==6||mode==7||mode==8){
                    if(which!=8)throw bad();var cp=hash(in);var stable=hash(in);int nKey=in.readUnsignedShort();if(nKey<=0||nKey>1024)throw bad();
                    String k=StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes(in,nKey))).toString();
                    if(!stable.equals(ManagedFormatIntentCodec.stableTable(w))||!k.equals(ManagedFormatIntentCodec.membershipKey(w)))throw bad();
                    int stage=in.readUnsignedByte();if(stage>2 || (mode==6)!=(stage==0) || mode==8&&stage!=2)throw bad();
                    if(target!=null && (!target.objectKey().equals(k)||!target.scopeSha256().equals(w.proofNamespace().providerScopeSha256())))throw bad();
                    Optional<Slot> x=Optional.empty();if(stage==2){
                        var o=slot(in);if(!(o.address() instanceof IcebergMembershipArchive ak)||!ak.expectedCheckpointSha256().equals(cp)
                            ||!o.target().equals(target)||mode==8&&o.phase()!=Phase.ACKNOWLEDGED)throw bad();x=Optional.of(o);
                    }
                    if(in.read()!=-1)throw bad();
                    return reply(new Observation(j,c,actor,peer,false,ByteString.EMPTY,ByteString.EMPTY,x,through,Optional.empty(),Optional.empty(),Optional.of(new Archive(cp,stable,k,stage))));
                }
                if(mode==4 || mode==5){
                    if(which!=7 || observer || checkpoint)throw bad();
                    int flag=in.readUnsignedByte();if(flag!=(after==null?0:1))throw bad();
                    byte[] lower=flag==1?bytes(in,32):null;
                    int count=in.readUnsignedByte();
                    if(count>Math.min(maximum,8) || mode==5 && count!=1)throw bad();
                    var rows=new ArrayList<InventoryRow>();var ids=new HashSet<UUID>();
                    for(int r=0;r<count;r++){
                        UUID minted=new UUID(in.readLong(),in.readLong());requireMinted(minted);
                        byte[] pos=bytes(in,32);
                        if((pos[0]&128)!=0 || lower!=null && Arrays.compareUnsigned(lower,pos)>=0 || !ids.add(minted)||minted.equals(after))throw bad();lower=pos;
                        var exact=ImmutableRootRefCodec.readBoundedTarget(in,Long.MAX_VALUE);
                        var t=new TransferTarget(exact.target(),exact.contentSha256());
                        if(mode==5 && !t.equals(target)||!t.scopeSha256().equals(w.identity().storageNamespaceSha256()))throw bad();
                        int value=in.readUnsignedByte();if(value<1||value>5)throw bad();
                        var phase=Phase.values()[value-1];TransferObject actual=null;
                        if(phase==Phase.ACKNOWLEDGED||phase==Phase.VERIFIED){
                            actual=TransferObject.read(in);t.requireMatches(actual,Long.MAX_VALUE);
                        }
                        rows.add(new InventoryRow(minted,t,phase,Optional.ofNullable(actual)));
                    }
                    if(in.read()!=-1)throw bad();return new Response(null,List.copyOf(rows));
                }
                ByteString path = ByteString.EMPTY, body = ByteString.EMPTY;
                if(which==6 && checkpoint){
                    UUID source=new UUID(in.readLong(),in.readLong());int stage=in.readUnsignedByte();Optional<Slot> ss=Optional.empty();
                    if(observer){
                        if(stage!=5)throw bad();ss=Optional.of(slot(in));
                    }else if(stage==2){
                        int len=in.readUnsignedShort();if(len>32768)throw bad();path=ByteString.copyFrom(bytes(in,len));
                        len=in.readInt();if(len<=0||len>PACKET/2)throw bad();body=ByteString.copyFrom(bytes(in,len));
                        int has=in.readUnsignedByte();if(has>1)throw bad();if(has==1)ss=Optional.of(slot(in));
                    }else if(stage!=1&&stage!=3&&stage!=4)throw bad();
                    if(ss.isPresent() && (!(ss.get().address() instanceof WriteCheckpoint)
                             ||(observer && ss.get().phase()!=Phase.ACKNOWLEDGED)
                             ||(!observer && (!ss.get().target().contentSha256().equals(Sha256Digests.sha256Hex(body.toByteArray()))
                                             ||ss.get().target().sizeBytes()!=body.size()))))throw bad();
                    if(in.read()!=-1)throw bad();
                    return reply(new Observation(j,c,actor,peer,false,path,body,ss,through,Optional.empty(),Optional.of(new Checkpoint(source,stage))));
                }
                if(checkpoint)throw bad();
                if(which==5 && !observer){
                    UUID serial=new UUID(in.readLong(),in.readLong());var expected=ImmutableRootRefCodec.readBoundedTarget(in,Long.MAX_VALUE);
                    var checked=new TransferTarget(expected.target(),expected.contentSha256());
                    ArrayList<ByteString> paths=new ArrayList<>(4);int left=24576;
                    for(int i=0;i<4;i++){int size=in.readUnsignedShort();if(size>left)throw bad();left-=size;paths.add(ByteString.copyFrom(bytes(in,size)));}
                    if(!checked.equals(target)||in.read()!=-1)throw bad();
                    return reply(new Observation(j,c,actor,peer,false,ByteString.EMPTY,ByteString.EMPTY,Optional.empty(),through,
                            Optional.of(new ReserveSdkTarget(serial,checked,paths)),Optional.empty()));
                }
                Optional<Slot> slot;
                if (which == 2 && !observer) {
                    int len = in.readUnsignedShort();
                    if (len > 32768) throw bad();
                    path = ByteString.copyFrom(bytes(in, len));
                    int size = in.readInt();
                    if (size <= 0 || size > PACKET / 2) throw bad();
                    body = ByteString.copyFrom(bytes(in, size));
                    int present = in.readUnsignedByte();
                    if (present > 1) throw bad();
                    slot = present == 0 ? Optional.empty() : Optional.of(slot(in));
                    if (slot.isPresent()
                            && (!(slot.get().address() instanceof GlobalNamePage g)
                                    || !g.expectedGlobalCustodySha256().equals(c)
                                    || slot.get().target().sizeBytes() != body.size()
                                    || !slot.get()
                                            .target()
                                            .contentSha256()
                                            .equals(Sha256Digests.sha256Hex(body.toByteArray()))))
                        throw bad();
                } else if (which == 3 || which == 4 && observer) {
                    var found = slot(in);
                    slot = Optional.of(found);
                    if (which == 3
                                    && (!(found.address() instanceof OriginalName)
                                            || !found.target().equals(target))
                            || which == 4
                                    && (!(found.address() instanceof GlobalNamePage g)
                                            || !g.expectedGlobalCustodySha256().equals(c))
                            || observer && found.phase() != Phase.ACKNOWLEDGED) throw bad();
                } else throw bad();
                if (in.read() != -1) throw bad();
                return reply(new Observation(j, c, actor, peer, which == 3, path, body, slot, through));
            }
        }
        throw bad();
    }

    static byte[] probe(
            Write w,
            ByteString a,
            TransferTarget target,
            boolean observer,boolean checkpoint,
            String j,
            String c,
            List<Page> pages) {
        return probe(w,a,target,observer,checkpoint,j,c,pages,0,null,0);
    }
    private static void requireArchive(Write w,String stable,String fingerprint,TransferObject o){
        var uri=w.proofNamespace().rootUri()+"/native-membership/"+stable+"/"+fingerprint+".bin";
        var r=o.revision();if(!r.scopeSha256().equals(w.proofNamespace().providerScopeSha256())||r.sizeBytes()<=0||r.sizeBytes()>64L*1024*1024*1024||
            !r.matchesLocation(uri,r.sizeBytes()))throw bad();
    }
    private static byte[] probe(Write w,ByteString a,TransferTarget target,boolean observer,boolean checkpoint,String j,String c,List<Page> pages,int mode,UUID after,int maximum){
        return encode(
                out -> {
                    out.writeByte(1);
                    ManagedFormatIntentCodec.write(out, w);
                    a.writeTo(out);
                    out.writeByte(mode!=0?mode:(observer?1:0)|(checkpoint?2:0));
                    if(mode==4){
                        out.writeShort(maximum);out.writeByte(after==null?0:1);
                        if(after!=null){out.writeLong(after.getMostSignificantBits());out.writeLong(after.getLeastSignificantBits());}
                    }else if(mode!=6&&mode!=9&&mode!=10){out.write(target.canonicalBytes(Long.MAX_VALUE));}
                    if (j == null) {
                        if (c != null || !pages.isEmpty()) throw bad();
                        out.writeByte(0);
                    } else {
                        out.writeByte(1);
                        out.write(digestBytes(j));
                        out.write(digestBytes(c));
                    }
                    out.writeByte(pages.size());
                    for (var page : pages) {
                        page.object.encodeTo(out);
                        out.write(page.raw);
                    }
                });
    }

    private static Slot slot(DataInputStream in) throws IOException {
        int length = in.readUnsignedShort();
        if (length < 17 || length > 17000) throw bad();
        Address address;
        try (var r = new DataInputStream(new ByteArrayInputStream(bytes(in, length)))) {
            int tag = r.readUnsignedByte();
            var id = new UUID(r.readLong(), r.readLong());
            address =
                    switch (tag) {
                        case 1 ->
                                new OriginalName(
                                        id,
                                        hash(r),
                                        ByteString.copyFrom(bytes(r, 32 + 2 * 256 * 32)));
                        case 2 -> new WriteCheckpoint(id);
                        case 3 -> new GlobalNamePage(id, hash(r));
                        case 4 -> new IcebergMembershipArchive(id,hash(r));
                        default -> throw bad();
                    };
            if (r.read() != -1) throw bad();
        }
        String expected = hash(in);
        int tag = in.readUnsignedByte();
        StorageType type =
                switch (tag) {
                    case 1 -> StorageType.S3;
                    case 2 -> StorageType.OSS;
                    default -> throw bad();
                };
        String scope = hash(in);
        int n = in.readUnsignedShort();
        if (n <= 0 || n > 1024) throw bad();
        String key =
                StandardCharsets.UTF_8
                        .newDecoder()
                        .decode(ByteBuffer.wrap(bytes(in, n)))
                        .toString();
        var target = new TransferTarget(type, scope, key, in.readLong(), hash(in));
        int index = in.readUnsignedByte();
        if (index < 1 || index > 5) throw bad();
        var phase = Phase.values()[index - 1];
        RaftLogId cut = null;
        String claim = null;
        Instant deadline = null;
        TransferObject original = null;
        if (phase == Phase.STARTED || phase == Phase.ADMITTED) {
            cut =
                    RaftLogId.newBuilder()
                            .setTerm(in.readLong())
                            .setNodeId(in.readLong())
                            .setIndex(in.readLong())
                            .build();
            if (cut.getIndex() <= 0 || cut.getTerm() <= 0 || cut.getNodeId() <= 0) throw bad();
            claim = hash(in);
            if (phase == Phase.STARTED) {
                long seconds = in.readLong();
                int nanos = in.readInt();
                if (nanos < 0 || nanos >= 1000000000 || nanos % 1000 != 0) throw bad();
                deadline = Instant.ofEpochSecond(seconds, nanos);
            }
        } else if (phase == Phase.ACKNOWLEDGED || phase == Phase.VERIFIED) {
            original = TransferObject.read(in);
            target.requireMatches(original, Long.MAX_VALUE);
        }
        return new Slot(
                address,
                expected,
                target,
                phase,
                Optional.ofNullable(cut),
                Optional.ofNullable(claim),
                Optional.ofNullable(deadline),
                Optional.ofNullable(original));
    }

    private static byte[] bytes(DataInputStream in, int size) throws IOException {
        byte[] raw = in.readNBytes(size);
        if (raw.length != size) throw new EOFException();
        return raw;
    }

    private static String hash(DataInputStream in) throws IOException {
        String value = HexFormat.of().formatHex(bytes(in, 32));
        if (value.equals("00".repeat(32))) throw bad();
        return value;
    }

    private static IllegalArgumentException bad() {
        return new IllegalArgumentException(
                "Changed or unavailable original native slot observation");
    }
}
