package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.catalog.MaterializationTaskContract;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogRequest;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;

/** Exact original frozen private materialization writer and actual committed REDO.
 * This read and Pending claim never confer ordinary table or object I/O authority. */
@Internal
public final class PrivateMaterializationNativeClient {
    private static final MethodDescriptor<ReadManagedIcebergCatalogRequest,ReadManagedIcebergCatalogResponse> READ=
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadManagedIcebergCatalogMethod(),
                    ReadManagedIcebergCatalogResponse.parser(),48*1024);
    private final Channel channel;
    private final ReadRoute route;
    PrivateMaterializationNativeClient(Channel channel,MetaRoute route){
        this.channel=Objects.requireNonNull(channel);this.route=MetaWireCodec.encodeRoute(route);
        if(!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1")))throw invalid();
    }

    public record Query(MaterializationDefinitionClient.Intent original,String fingerprint,String authorizationReceipt,
            String electedFragments,String outputBinding){
        public Query{
            if(!(original.operation() instanceof MaterializationDefinitionClient.Refresh refresh)
                    ||!refresh.prepared().namespace().equals("__pangrova_materializations")
                    ||!refresh.prepared().table().equals(MaterializationTaskContract.candidate(original.owner().anchor().executionId())))
                throw invalid();
            for(String value:new String[]{original.acceptanceSha256(),original.refreshOperationSha256(),fingerprint,authorizationReceipt,electedFragments,outputBinding})
                digestBytes(value);
        }
        byte[] body(){
            return SourceCatalogIntentCodec.encode(out->{
                SourceCatalogIntentCodec.writeOwner(out,original.owner());
                for(String value:new String[]{original.acceptanceSha256(),original.refreshOperationSha256(),fingerprint,authorizationReceipt,electedFragments,outputBinding})
                    out.write(digestBytes(value));
                out.writeLong(original.scope().authorizationRevision());
            });
        }
        byte[] encoded(){return SourceCatalogIntentCodec.encode(out->{out.writeByte(1);out.write(body());});}
        void require(ManagedFormatIntentCodec.Write write){
            var refresh=(MaterializationDefinitionClient.Refresh) original.operation();var table=refresh.prepared();var identity=write.identity();
            if(write.format()!=ManagedFormatIntentCodec.Format.ICEBERG||!write.owner().equals(original.owner())
                    ||!write.principal().equals(original.scope().principal())||!write.fingerprint().equals(fingerprint)
                    ||!write.authorizationReceiptSha256().equals(authorizationReceipt)||!write.electedFragmentsSha256().equals(electedFragments)
                    ||!write.writeOutputBindingSha256().equals(outputBinding)||write.baseHeadRevision()!=1
                    ||!identity.tenant().equals(original.scope().tenant())||!identity.catalog().equals(original.name().catalog())
                    ||!identity.deploymentIncarnation().equals(original.catalogIncarnation())||identity.deploymentRevision()!=original.catalogRevision()
                    ||!identity.schema().equals(table.namespace())||!identity.table().equals(table.table())||!identity.tableUuid().equals(table.tableUuid())
                    ||!identity.tableRoot().equals(table.location())||!identity.storageNamespaceSha256().equals(refresh.metadata().revision().scopeSha256())
                    ||!write.declarationSha256().equals(declaration(this)))throw invalid();
        }
    }
    public record Original(Query query,ManagedFormatIntentCodec.Identity identity,ManagedFormatIntentCodec.Namespace namespace,
            String subject,String admission,String declaration,String parent,TransferObject redo,long freezeRevision,long recordedAt,UUID event){
        public ManagedFormatIntentCodec.Write write(){
            var original=query.original();
            var w=new ManagedFormatIntentCodec.Write(ManagedFormatIntentCodec.Format.ICEBERG,identity,namespace,original.owner(),
                    original.scope().principal(),query.fingerprint(),subject,admission,query.authorizationReceipt(),declaration,
                    query.electedFragments(),query.outputBinding(),parent,1);
            query.require(w);return w;
        }
        public ManagedFormatIntentCodec.AdmitMaterialization pending(){
            return new ManagedFormatIntentCodec.AdmitMaterialization(query,redo,freezeRevision,recordedAt);
        }
    }

    public Original original(Query q,Instant deadline,MetaCallDeadline workflow)throws IOException{
        byte[] query=q.encoded();var original=q.original();var scope=original.scope();workflow.limit(deadline);
        var request=ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route).setTenant(scope.tenant()).setPrincipal(scope.principal())
                .setCatalog(original.name().catalog()).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setMaterializationNativeOriginal(ByteString.copyFrom(query)).build();
        var reply=MetaClient.unary(channel,READ,request,48*1024,workflow);
        workflow.limit(ManagedCatalogObservation.requirePrivate(route,reply,original.name().catalog(),original.catalogIncarnation(),original.catalogRevision(),deadline));
        var body=reply.getObservation().getMaterializationNativeOriginal();
        if(body.isEmpty()||body.size()>32*1024)throw invalid();
        try(var in=new DataInputStream(body.newInput())){
            if(in.readUnsignedByte()!=1||!java.security.MessageDigest.isEqual(read(in,32),Sha256Digests.sha256().digest(query)))throw invalid();
            int namespaceBytes=in.readUnsignedShort();if(namespaceBytes<1||namespaceBytes>128)throw invalid();
            var refresh=(MaterializationDefinitionClient.Refresh)original.operation();var table=refresh.prepared();
            var identity=new ManagedFormatIntentCodec.Identity(scope.tenant(),original.name().catalog(),table.namespace(),table.table(),
                    original.catalogIncarnation(),original.catalogRevision(),table.tableUuid(),table.location(),refresh.metadata().revision().scopeSha256(),
                    ByteString.copyFrom(read(in,namespaceBytes)));
            int size=in.readUnsignedShort();if(size<1||size>4096)throw invalid();
            String root=StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(read(in,size))).toString();
            var ns=new ManagedFormatIntentCodec.Namespace(root,hash(in),hash(in),hash(in),ImmutableRootRefCodec.readObject(in));
            var value=new Original(q,identity,ns,hash(in),hash(in),hash(in),hash(in),TransferObject.read(in),
                    in.readLong(),in.readLong(),new UUID(in.readLong(),in.readLong()));
            if(in.read()!=-1||value.freezeRevision()<=0||value.recordedAt()<=value.freezeRevision()
                    ||value.recordedAt()>reply.getObservation().getApplied().getIndex()
                    ||value.event().equals(new UUID(0,0))||!value.declaration().equals(declaration(q)))throw invalid();
            value.write();workflow.requireLive();return value;
        }
    }

    /** Can only be constructed from the exact private Prepared observation on this selected channel. */
    public static final class Prepared {
        private final Original original;
        private final String uri;
        private final TransferObject metadata;
        private final long snapshot;
        private final String membership;
        private final String commitment;
        private Prepared(Original original,String uri,TransferObject metadata,long snapshot,String membership,String commitment){
            this.original=original;this.uri=uri;this.metadata=metadata;this.snapshot=snapshot;this.membership=membership;this.commitment=commitment;
        }
        public Original original(){return original;}
        public String uri(){return uri;}
        public TransferObject metadata(){return metadata;}
        public long snapshot(){return snapshot;}
        public String membership(){return membership;}
        public String commitment(){return commitment;}
    }

    public Prepared prepared(Original original,String uri,TransferObject metadata,long snapshot,long sequence,
            String membership,Instant deadline,MetaCallDeadline workflow) {
        var q=original.query();var refresh=(MaterializationDefinitionClient.Refresh)q.original().operation();
        var table=refresh.prepared();var provider=metadata.revision().provider();
        if(snapshot<=0||sequence!=1||provider!=refresh.metadata().revision().provider()
                ||!metadata.revision().scopeSha256().equals(refresh.metadata().revision().scopeSha256())
                ||!metadata.revision().matchesLocation(uri,metadata.revision().sizeBytes())
                ||uri.equals(table.metadataLocation())){
            throw invalid();
        }
        org.pangrova.common.file.StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT),
                table.location()+"/metadata",uri);
        var raw=SourceCatalogIntentCodec.encode(out->{out.writeByte(2);out.write(q.body());
            SourceCatalogIntentCodec.text(out,uri,4096);metadata.encodeTo(out);out.writeLong(snapshot);
            out.writeLong(sequence);out.write(digestBytes(membership));
        });
        var scope=q.original().scope();workflow.limit(deadline);
        var request=ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route).setTenant(scope.tenant()).setPrincipal(scope.principal())
                .setCatalog(q.original().name().catalog()).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setMaterializationNativeOriginal(ByteString.copyFrom(raw)).build();
        var reply=MetaClient.unary(channel,READ,request,48*1024,workflow);
        workflow.limit(ManagedCatalogObservation.requirePrivate(route,reply,q.original().name().catalog(),q.original().catalogIncarnation(),
                q.original().catalogRevision(),deadline));
        var bytes=reply.getObservation().getMaterializationNativeOriginal();
        if(bytes.size()!=64||reply.getObservation().getApplied().getIndex()<=original.recordedAt()
                ||!java.security.MessageDigest.isEqual(bytes.substring(0,32).toByteArray(),Sha256Digests.sha256().digest(raw))){
            throw invalid();
        }
        var proof=HexFormat.of().formatHex(bytes.substring(32).toByteArray());digestBytes(proof);
        if(proof.equals("00".repeat(32)))throw invalid();
        workflow.requireLive();return new Prepared(original,uri,metadata,snapshot,membership,proof);
    }

    private static String declaration(Query q){
        var refresh=(MaterializationDefinitionClient.Refresh)q.original().operation();
        var raw=SourceCatalogIntentCodec.encode(out->{
            out.write(digestBytes(q.original().refreshOperationSha256()));
            SourceCatalogIntentCodec.frame(out,SourceCatalogIntentCodec.encode(refresh.metadata()::encodeTo));
            out.writeLong(refresh.prepared().tableUuid().getMostSignificantBits());
            out.writeLong(refresh.prepared().tableUuid().getLeastSignificantBits());
        });
        return HexFormat.of().formatHex(SourceCatalogIntentCodec.hash("PANGROVA-META-PRIVATE-MATERIALIZATION-NATIVE-DECLARATION-V17\0".getBytes(StandardCharsets.US_ASCII),raw));
    }
    private static byte[] read(DataInputStream in,int size)throws IOException{
        var bytes=in.readNBytes(size);if(bytes.length!=size)throw invalid();return bytes;
    }
    private static String hash(DataInputStream in)throws IOException{
        var hex=HexFormat.of().formatHex(read(in,32));digestBytes(hex);return hex;
    }
    private static SecurityException invalid(){return new SecurityException("Invalid original private materialization native REDO authority");}
}
