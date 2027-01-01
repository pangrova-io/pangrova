package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogRequest;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Single physical submission of original SDK manifest/metadata through the live foreground writer's Meta route. */
@Internal
public final class OrdinaryIcebergAppendClient extends SourceObjectTransfer<OrdinaryIcebergAppendClient.Slot, SourceObjectTransfer.Phase> {
    private static final long LIMIT = 64L * 1024 * 1024;
    private static final int MAX_FRAME = 1024 * 1024 + 16384;
    private static final io.grpc.MethodDescriptor<ReadManagedIcebergCatalogRequest, ReadManagedIcebergCatalogResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadManagedIcebergCatalogMethod(), ReadManagedIcebergCatalogResponse.parser(), MAX_FRAME);
    public OrdinaryIcebergAppendClient(Channel channel, MetaRoute route, String leaf) {
        super(channel, route, leaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR, SourceAuthorityEntered.Kind.ORDINARY_ICEBERG_APPEND);
    }
    public record Owner(WriteQualityRules.Original write, String policy, String parentSha256, String tableRoot,
            String baseUri, TransferObject base) {
        public Owner {
            if ((write.expectedHeadRevision()<1 || write.expectedHeadRevision()==Long.MAX_VALUE) || !base.revision().matchesLocation(baseUri,base.revision().sizeBytes())
                    || policy.equals("00".repeat(32)) || parentSha256.equals("00".repeat(32))) throw invalid("Not an original ordinary Iceberg parent");
            digestBytes(policy); digestBytes(parentSha256);
            StorageObjectScope.object(base.revision().provider().name().toLowerCase(Locale.ROOT), tableRoot+"/metadata",baseUri);
        }
        byte[] body() {
            return SourceCatalogIntentCodec.encode(out -> {
                write.writeOriginal(out);
                out.write(digestBytes(policy));out.write(digestBytes(parentSha256));text(out,tableRoot,4096);text(out,baseUri,4096);base.encodeTo(out);
            });
        }
    }
    public record Slot(Owner write, UUID id, String uri, TransferTarget target) implements Original {
        public Slot {
            if (id.equals(new UUID(0,0)) || uri.equals(write.baseUri()) || target.provider()!=write.base().revision().provider()
                    || !target.scopeSha256().equals(write.base().revision().scopeSha256()) || !target.target().matchesUri(java.net.URI.create(uri))) throw invalid("Changed ordinary metadata slot");
            StorageObjectScope.object(target.provider().name().toLowerCase(Locale.ROOT),write.tableRoot()+"/metadata",uri);
            String relative=uri.substring(write.tableRoot().length()+"/metadata/".length());
            if (relative.contains("/") || !(relative.endsWith(".avro") || relative.endsWith(".metadata.json") || relative.endsWith(".metadata.json.gz"))) throw invalid("Not an original SDK output");
            target.requireLimit(LIMIT);
        }
        @Override public SourceCatalogIntentCodec.DdlOwner owner(){return write.write().owner();}
        @Override public ProviderActor provider(){return new ProviderActor(owner().coordinatorCertificate(),owner().enrollmentRevision());}
        byte[] body(){return SourceCatalogIntentCodec.encode(out->{
            out.write(write.body());out.writeLong(id.getMostSignificantBits());out.writeLong(id.getLeastSignificantBits());text(out,uri,4096);out.write(target.canonicalBytes(LIMIT));
        });}
    }
    public record Row(Slot slot, int phase, Optional<String> start, Optional<TransferObject> original) {
        public Row {
            if (phase<1||phase>4||start.isPresent()!=(phase>=2)||original.isPresent()!=(phase>=3)) throw invalid("Malformed original Iceberg phase");
            start.ifPresent(SourceCatalogIntentCodec::digestBytes);
            original.ifPresent(o->slot.target().requireMatches(o,LIMIT));
        }
    }
    public List<Row> page(Owner owner,UUID after,int maximum,Instant deadline,MetaCallDeadline workflow) {
        if (maximum<1 || maximum>64) throw invalid("Excessive original Iceberg cursor");
        byte[] query=SourceCatalogIntentCodec.encode(out->{
            out.writeByte(1);out.write(owner.body());out.writeBoolean(after!=null);
            if(after!=null){out.writeLong(after.getMostSignificantBits());out.writeLong(after.getLeastSignificantBits());}
            out.writeShort(maximum);
        });
        var s=owner.write().scope();workflow.limit(deadline);
        var req=ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route).setTenant(s.tenant()).setPrincipal(s.principal()).setCatalog(s.catalog())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setOrdinaryIcebergAppend(ByteString.copyFrom(query)).build();
        var result=MetaClient.unary(channel,READ,req,48*1024,workflow);
        var expires=ManagedCatalogObservation.require(route,result,s.catalog(),s.catalogIncarnation(),owner.write().catalogRevision(),deadline);
        var value=result.getObservation();
        if (!value.getPresent()||!value.hasOrdinaryIcebergAppend()||value.hasOrdinaryNativeOriginal()||value.hasOrdinaryIcebergPreparation()||value.hasPaimonSchema()||value.hasVisibleNamespaces()||value.hasVisibleTables()
                ||value.getNamespacesCount()!=0||value.getTablesCount()!=0||value.getOrdinaryIcebergAppend().size()>1024*1024) throw invalid("Foreign Iceberg slot projection");
        workflow.limit(expires);
        try(var in=new DataInputStream(value.getOrdinaryIcebergAppend().newInput())) {
            if(in.readUnsignedByte()!=1 || !Arrays.equals(org.pangrova.common.crypto.Sha256Digests.sha256().digest(query),take(in,32)))throw invalid("Wrong original Iceberg slot cursor");
            int count=in.readUnsignedShort();if(count>maximum)throw invalid("Oversized original Iceberg page");
            var rows=new ArrayList<Row>(count);UUID previous=after;
            for(int n=0;n<count;n++){
                var id=new UUID(in.readLong(),in.readLong());
                if(previous!=null&&id.toString().compareTo(previous.toString())<=0)throw invalid("Unordered original Iceberg slot page");
                int len=in.readUnsignedShort();if(len<1||len>4096)throw invalid("Invalid SDK path size");
                var uri=StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(take(in,len))).toString();
                var target=TransferTarget.decode(take(in,in.readUnsignedShort()),LIMIT);
                var slot=new Slot(owner,id,uri,target);int phase=in.readUnsignedByte();
                rows.add(new Row(slot,phase,phase>=2?Optional.of(HexFormat.of().formatHex(take(in,32))):Optional.empty(),
                        phase>=3?Optional.of(TransferObject.read(in)):Optional.empty()));previous=id;
            }
            if(in.read()!=-1)throw invalid("Trailing original Iceberg slot bytes");
            return List.copyOf(rows);
        }catch(IOException malformed){throw new IllegalArgumentException("Malformed private Iceberg slot observation",malformed);}
    }
    /** Re-read only the private native preparation already verified under the same current SQL journal holder. */
    public String prepared(Owner owner, String nextUri, TransferObject metadata, long sdkSnapshot, long sdkSequence,
            String sdkMembershipSha256, Instant deadline, MetaCallDeadline workflow) {
        if (sdkSnapshot < 1 || sdkSequence != owner.write().expectedHeadRevision() || owner.baseUri().equals(nextUri)
                || metadata.revision().provider() != owner.base().revision().provider()
                || !owner.base().revision().scopeSha256().equals(metadata.revision().scopeSha256())
                || !metadata.revision().matchesLocation(nextUri,metadata.revision().sizeBytes())) {
            throw invalid("Changed original native preparation");
        }
        byte[] query=SourceCatalogIntentCodec.encode(out -> {
            out.writeByte(1);out.write(owner.body());text(out,nextUri,4096);metadata.encodeTo(out);
            out.writeLong(sdkSnapshot);out.writeLong(sdkSequence);out.write(digestBytes(sdkMembershipSha256));
        });
        var s=owner.write().scope();workflow.limit(deadline);
        var req=ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route).setTenant(s.tenant()).setPrincipal(s.principal())
                .setCatalog(s.catalog()).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setOrdinaryIcebergPreparation(ByteString.copyFrom(query)).build();
        var result=MetaClient.unary(channel,READ,req,48*1024,workflow);
        var expires=ManagedCatalogObservation.require(route,result,s.catalog(),s.catalogIncarnation(),owner.write().catalogRevision(),deadline);
        var value=result.getObservation();
        if (!value.getPresent() || !value.hasOrdinaryIcebergPreparation() || value.hasOrdinaryNativeOriginal() || value.hasOrdinaryIcebergAppend()
                || value.hasVisibleNamespaces() || value.hasVisibleTables() || value.hasPaimonSchema()
                || value.getTablesCount()!=0 || value.getNamespacesCount()!=0) throw invalid("Foreign native preparation");
        workflow.limit(expires);
        var bytes=value.getOrdinaryIcebergPreparation();
        if (bytes.size()!=64 || !java.security.MessageDigest.isEqual(bytes.substring(0,32).toByteArray(),
                org.pangrova.common.crypto.Sha256Digests.sha256().digest(query))) throw invalid("Wrong native preparation request");
        String resultSha=HexFormat.of().formatHex(bytes.substring(32).toByteArray());
        if(resultSha.equals("00".repeat(32)))throw invalid("No actual native preparation");
        return resultSha;
    }

    public record NativeOriginal(Owner owner, ManagedFormatIntentCodec.Identity identity,
            ManagedFormatIntentCodec.Namespace namespace, String subject, String admission,
            String declaration, String parent, TransferObject redo, long recordedAt, UUID event) {
        public ManagedFormatIntentCodec.Write write(String authorization,String fragments,String binding){
            var o=owner.write();
            return new ManagedFormatIntentCodec.Write(ManagedFormatIntentCodec.Format.ICEBERG,identity,namespace,
                    o.owner(),o.scope().principal(),o.commitFingerprint(),subject,admission,authorization,declaration,
                    fragments,binding,parent,o.expectedHeadRevision());
        }
        public ManagedFormatIntentCodec.AdmitOrdinary pending(){
            return new ManagedFormatIntentCodec.AdmitOrdinary(owner,redo,recordedAt);
        }
    }

    /** Exact route to this SQL writer's already committed REDO and its original provider scope. */
    public NativeOriginal nativeOriginal(Owner owner,Instant deadline,MetaCallDeadline flow) throws IOException {
        byte[] query=SourceCatalogIntentCodec.encode(out->{out.writeByte(1);out.write(owner.body());});
        var o=owner.write();var s=o.scope();flow.limit(deadline);
        var req=ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route).setTenant(s.tenant()).setPrincipal(s.principal())
                .setCatalog(s.catalog()).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setOrdinaryNativeOriginal(ByteString.copyFrom(query)).build();
        var result=MetaClient.unary(channel,READ,req,48*1024,flow);
        var end=ManagedCatalogObservation.require(route,result,s.catalog(),s.catalogIncarnation(),o.catalogRevision(),deadline);
        var v=result.getObservation();
        if (!v.getPresent()||!v.hasOrdinaryNativeOriginal()||v.hasOrdinaryIcebergAppend()||v.hasOrdinaryIcebergPreparation()
                ||v.hasPaimonSchema()||v.hasVisibleTables()||v.hasVisibleNamespaces()||v.getTablesCount()!=0||v.getNamespacesCount()!=0
                ||v.getOrdinaryNativeOriginal().size()>32*1024)throw invalid("Foreign native original projection");
        flow.limit(end);
        try(var in=new DataInputStream(v.getOrdinaryNativeOriginal().newInput())){
            if(in.readUnsignedByte()!=1||!java.security.MessageDigest.isEqual(take(in,32),org.pangrova.common.crypto.Sha256Digests.sha256().digest(query)))throw invalid("Native original request differs");
            int length=in.readUnsignedShort();if(length==0||length>128)throw invalid("Invalid native namespace");
            var id=new ManagedFormatIntentCodec.Identity(s.tenant(),s.catalog(),s.schema(),s.table(),s.catalogIncarnation(),o.catalogRevision(),
                    s.tableUuid(),owner.tableRoot(),owner.base().revision().scopeSha256(),ByteString.copyFrom(take(in,length)));
            int size=in.readUnsignedShort();if(size==0||size>4096)throw invalid("Invalid native proof root");
            String root=java.nio.charset.StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(take(in,size))).toString();
            var ns=new ManagedFormatIntentCodec.Namespace(root,hashField(in),hashField(in),hashField(in),ImmutableRootRefCodec.readObject(in));
            var r=new NativeOriginal(owner,id,ns,hashField(in),hashField(in),hashField(in),hashField(in),TransferObject.read(in),
                    in.readLong(),new UUID(in.readLong(),in.readLong()));
            if(r.recordedAt()<=0||r.recordedAt()>v.getApplied().getIndex()||r.event().equals(new UUID(0,0))||in.read()!=-1)throw invalid("Changed committed original REDO");
            return r;
        }
    }

    private static String hashField(DataInputStream in)throws IOException{
        String value=HexFormat.of().formatHex(take(in,32));if(value.equals("00".repeat(32)))throw invalid("Missing native original digest");return value;
    }

    private static byte[] take(DataInputStream in,int count)throws IOException{byte[] b=in.readNBytes(count);if(b.length!=count)throw new EOFException();return b;}
    @Override SourceAuthorityMutationRequest encode(ReadRoute route,Slot intent,Phase action,Instant deadline){
        if(action instanceof Commit)throw invalid("Ordinary data publication requires the original journal CAS");
        byte[] slot=intent.body();byte[] step={(byte)action.tag()};
        var id=ByteString.copyFrom(hash(ascii("PANGROVA-META-ORDINARY-ICEBERG-APPEND-SLOT-OP-V17\0"),SourceCatalogIntentCodec.encode(out -> {out.write(slot);out.write(step);})));
        var body=SourceCatalogIntentCodec.encode(out->{out.writeByte(1);out.write(slot);out.write(step);
            if(action instanceof Transferred p){var original=new TransferObject(p.original(),intent.target().contentSha256());intent.target().requireMatches(original,LIMIT);
                out.write(digestBytes(p.startSha256()));original.encodeTo(out);}
        });
        var command=SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_ORDINARY_ICEBERG_APPEND_VALUE,id,body,deadline);
        return SourceAuthorityChecks.original(route,id,command.intentSha256(),deadline).setOrdinaryIcebergAppend(command.envelope()).build();
    }
    @Override SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request,Slot intent,Phase action,SourceAuthorityMutationReceipt receipt){
        SourceAuthorityChecks.requireReceipt(request,receipt);
        if(!receipt.hasOrdinaryIcebergAppendSha256()||!request.getOperationId().equals(receipt.getOrdinaryIcebergAppendSha256()))throw invalid("Mismatched ordinary Iceberg slot receipt");
        return receipt;
    }
}
