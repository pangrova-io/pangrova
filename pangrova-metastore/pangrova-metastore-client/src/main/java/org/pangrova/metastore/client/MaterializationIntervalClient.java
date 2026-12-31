package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Scope;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Source;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.MaterializationIntervalSource;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsRequest;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** The original admitted interval owner and three exact retained SDK endpoint grants. */
@Internal
public final class MaterializationIntervalClient {
    private static final int MAX_REQUEST = 16 * 1024;
    private static final int MAX_RESPONSE = 128 * 1024;
    private static final MethodDescriptor<ReadMaterializationPublicationsRequest,ReadMaterializationPublicationsResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadMaterializationPublicationsMethod(),
                    ReadMaterializationPublicationsResponse.parser(), MAX_RESPONSE);
    private final Channel channel;
    private final ReadRoute route;

    MaterializationIntervalClient(Channel channel, MetaRoute route) {
        this.channel=java.util.Objects.requireNonNull(channel);
        this.route=MetaWireCodec.encodeRoute(route);
    }

    public record Request(DdlOwner owner,String acceptance,Scope scope,Name name,String catalogIncarnation,
            long catalogRevision,UUID incarnation,boolean dynamic,Source source,long epoch,long definitionRevision,
            String definitionSha256,ChangeSetMode mode,UUID baseGeneration,String beforeRetainedUseSha256,
            long beforeSnapshot,long targetSnapshot,long targetHeadRevision,String targetHeadSha256,
            org.pangrova.protocol.catalog.MaterializationGroupedMembership grouped) {
        public Request {
            digestBytes(acceptance);digestBytes(definitionSha256);digestBytes(beforeRetainedUseSha256);digestBytes(targetHeadSha256);
            if(source.logical()||catalogRevision<=0||incarnation.equals(new UUID(0,0))||epoch<2
                    ||scope.minimumPublicationRevision()<=0||definitionRevision<=0||definitionRevision>scope.minimumPublicationRevision()
                    ||baseGeneration.equals(new UUID(0,0))||beforeSnapshot<=0||targetSnapshot<=0||beforeSnapshot==targetSnapshot
                    ||targetHeadRevision<2||!MaterializationDefinitionClient.isIntervalMode(mode)) throw invalid();
            // Grouped kinds must present the exact membership this interval will
            // commit; append and partition keep their original request bytes.
            if((grouped!=null)!=org.pangrova.protocol.catalog.MaterializationGroupedMembership.grouped(mode))throw invalid();
            if(grouped!=null){
                try{
                    grouped.requireDigest(mode,baseGeneration,beforeSnapshot,targetSnapshot,scope.tenant(),
                            source.name().catalog(),source.name().schema(),source.name().table(),source.tableUuid());
                }catch(IllegalArgumentException foreign){throw invalid();}
            }
        }
        /** Append/partition request without grouped membership. */
        public Request(DdlOwner owner,String acceptance,Scope scope,Name name,String catalogIncarnation,
                long catalogRevision,UUID incarnation,boolean dynamic,Source source,long epoch,long definitionRevision,
                String definitionSha256,ChangeSetMode mode,UUID baseGeneration,String beforeRetainedUseSha256,
                long beforeSnapshot,long targetSnapshot,long targetHeadRevision,String targetHeadSha256){
            this(owner,acceptance,scope,name,catalogIncarnation,catalogRevision,incarnation,dynamic,source,epoch,
                    definitionRevision,definitionSha256,mode,baseGeneration,beforeRetainedUseSha256,beforeSnapshot,
                    targetSnapshot,targetHeadRevision,targetHeadSha256,null);
        }
        byte[] body(){
            return SourceCatalogIntentCodec.encode(out->{
                MaterializationDefinitionClient.writeIdentity(out,owner,acceptance,scope,name,catalogIncarnation,
                        catalogRevision,incarnation,dynamic,List.of(source),epoch,OptionalLong.empty());
                out.writeLong(scope.minimumPublicationRevision());out.writeLong(definitionRevision);
                out.write(digestBytes(definitionSha256));out.writeByte(MaterializationDefinitionClient.intervalModeTag(mode));
                out.writeLong(baseGeneration.getMostSignificantBits());out.writeLong(baseGeneration.getLeastSignificantBits());
                out.write(digestBytes(beforeRetainedUseSha256));out.writeLong(beforeSnapshot);out.writeLong(targetSnapshot);
                out.writeLong(targetHeadRevision);out.write(digestBytes(targetHeadSha256));
                if(grouped!=null)grouped.write(out);
            });
        }
        public String digest(){return HexFormat.of().formatHex(hash(ascii("PANGROVA-META-MATERIALIZATION-INTERVAL-PREPARATION-V17\0"),body()));}
        byte[] operationId(){
            return hash(ascii("PANGROVA-META-MATERIALIZATION-INTERVAL-PREPARATION-OP-V17\0"),
                    SourceCatalogIntentCodec.encode(out->text(out,owner.anchor().executionId(),128)));
        }
        public boolean matches(MaterializationDefinitionClient.Intent intent){
            var interval=intent.interval().orElse(null);
            if(interval==null||!owner.equals(intent.owner())||!acceptance.equals(intent.acceptanceSha256())||!scope.equals(intent.scope())
                    ||!name.equals(intent.name())||!catalogIncarnation.equals(intent.catalogIncarnation())||catalogRevision!=intent.catalogRevision()
                    ||!incarnation.equals(intent.incarnation())||dynamic!=intent.dynamicTable()||!List.of(source).equals(intent.sources())||epoch!=intent.epoch()
                    ||mode!=interval.mode()||!baseGeneration.equals(interval.baseGeneration())||!beforeRetainedUseSha256.equals(interval.beforeRetainedUseSha256())
                    ||beforeSnapshot!=interval.beforeSnapshot()||targetSnapshot!=interval.targetSnapshot()||!digest().equals(interval.preparationSha256())
                    ||!java.util.Objects.equals(grouped,interval.grouped()))return false;
            if(intent.operation() instanceof MaterializationDefinitionClient.Seed seed)
                return definitionSha256.equals(seed.definitionSha256())&&List.of(targetHeadRevision).equals(seed.sourceHeads());
            if(intent.operation() instanceof MaterializationDefinitionClient.Refresh refresh)
                return definitionSha256.equals(refresh.definitionSha256())&&List.of(targetHeadRevision).equals(refresh.sourceHeads());
            return false;
        }
    }

    public record Endpoint(MaterializationIntervalSource wire,Name table,UUID tableUuid,long headRevision,long snapshot,
            String headSha256,ObjectRef metadata,String root,String metadataUri,
            IcebergNativeMembershipEvidence membership,String retainedUseSha256) {}

    public record Observation(Request request,long revision,Instant expiresAt,String rosterSha256,List<Endpoint> endpoints) {
        public Observation { endpoints=List.copyOf(endpoints); }
        public Endpoint role(int role){return endpoints.get(role-1);}
        /** No current equivalent path or newly issued archive may replace this exact cut. */
        public void requireSame(Observation next){
            if(!request.equals(next.request)||revision!=next.revision||!rosterSha256.equals(next.rosterSha256)
                    ||!endpoints.stream().map(Endpoint::wire).toList().equals(next.endpoints.stream().map(Endpoint::wire).toList()))throw invalid();
        }
    }

    private sealed interface Mutation permits Committed,Rejected,Unconfirmed {}
    private record Committed(long revision) implements Mutation {}
    private record Rejected(Reason reason) implements Mutation {}
    private record Unconfirmed() implements Mutation {}

    public Observation acquire(Request request,Instant deadline,MetaCallDeadline workflow){
        var id=ByteString.copyFrom(request.operationId());
        var command=SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_MATERIALIZATION_INTERVAL_PREPARATION_VALUE,
                id,request.body(),deadline);
        var mutation=SourceAuthorityChecks.original(route,id,command.intentSha256(),deadline)
                .setMaterializationIntervalPreparation(command.envelope()).build();
        var result=new SourceMutationCall<Mutation>(channel,mutation,receipt->{
            SourceAuthorityChecks.requireReceipt(mutation,receipt);
            if(!receipt.hasMaterializationIntervalPreparationSha256()
                    ||!receipt.getMaterializationIntervalPreparationSha256().equals(ByteString.copyFrom(digestBytes(request.digest()))))throw invalid();
            return new Committed(receipt.getAppliedRevision());
        },Rejected::new,new Unconfirmed()).mutate(deadline,workflow);
        if(!(result instanceof Committed committed))throw invalid();
        var current=read(request,deadline,workflow);
        if(current.revision()!=committed.revision())throw invalid();
        return current;
    }

    public Observation read(Request request,Instant deadline,MetaCallDeadline workflow){
        var scope=request.scope();workflow.limit(deadline);
        var rpc=ReadMaterializationPublicationsRequest.newBuilder().setRoute(route).setTenant(scope.tenant())
                .setPrincipal(scope.principal()).setExpectedAuthorizationRevision(scope.authorizationRevision())
                .setMinimumPublicationRevision(scope.minimumPublicationRevision()).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setIntervalIntent(ByteString.copyFrom(request.body())).build();
        var response=MetaClient.unary(channel,READ,rpc,MAX_REQUEST,workflow);
        if(!response.hasInterval())throw invalid();
        var value=response.getInterval();
        var at=ReadObservationChecks.requireReadCut(route,value.getRoute(),value.getApplied(),value.getObservedAt(),deadline);
        var expires=ReadObservationChecks.requireExpiry(at,value.getObservationExpiresAt(),deadline,"Invalid retained endpoint authorization expiry");
        long revision=value.getHeldRevision();
        if(revision<=scope.minimumPublicationRevision()||revision>value.getApplied().getIndex()||value.getSourcesCount()!=3
                ||!value.getOriginalIntent().equals(ByteString.copyFrom(request.body()))
                ||!value.getBeforeRetainedUseSha256().equals(ByteString.copyFrom(digestBytes(request.beforeRetainedUseSha256()))))throw invalid();
        workflow.limit(expires);
        try{
            MetaWireCodec.requireKnown(value);
            var endpoints=new ArrayList<Endpoint>(3);
            for(var row:value.getSourcesList()){
                int role=row.getRole();
                if(role!=endpoints.size()+1||row.getHeadRevision()<2||row.getSnapshotId()<=0)throw invalid();
                var table=new Name(row.getCatalog(),row.getSchema(),row.getName());
                var tableUuid=uuid(row.getTableUuid());
                var metadata=ImmutableRootRefCodec.decodeObject(row.getOriginalMetadataRef().toByteArray(),64L*1024*1024);
                new MaterializationReaderClient.ProtectedLocation(row.getRoot(),row.getMetadataUri());
                if(!metadata.revision().matchesLocation(row.getMetadataUri(),metadata.revision().sizeBytes()))throw invalid();
                var membership=IcebergNativeMembershipEvidence.fromAuthorizedSnapshot(row.getNativeMembershipCanonical(),
                        row.getNativeMembershipSha256(),route.getScopeId(),row.getRoot(),metadata.revision(),row.getSnapshotId());
                endpoints.add(new Endpoint(row,table,tableUuid,row.getHeadRevision(),row.getSnapshotId(),hex(row.getNativeHeadSha256()),
                        metadata,row.getRoot(),row.getMetadataUri(),membership,hex(row.getRetainedUseSha256())));
            }
            var target=endpoints.get(0);var before=endpoints.get(1);var base=endpoints.get(2);
            if(!target.table().equals(request.source().name())||!target.tableUuid().equals(request.source().tableUuid())
                    ||target.snapshot()!=request.targetSnapshot()||target.headRevision()!=request.targetHeadRevision()
                    ||!target.headSha256().equals(request.targetHeadSha256())||!target.table().equals(before.table())
                    ||!target.tableUuid().equals(before.tableUuid())||before.snapshot()!=request.beforeSnapshot()
                    ||before.headRevision()>=target.headRevision()||!before.root().equals(target.root())
                    ||base.tableUuid().equals(target.tableUuid())||!base.table().schema().equals("__pangrova_materializations")
                    ||!base.table().table().equals("__pangrova_mat_"+request.baseGeneration().toString().replace("-","")))throw invalid();
            // Each role was decoded against its own original signed namespace
            // above; its configured independent archive is opened separately.
            String roster=HexFormat.of().formatHex(hash(ascii("PANGROVA-META-MATERIALIZATION-INTERVAL-RETAINED-ROSTER-V17\0"),
                    SourceCatalogIntentCodec.encode(out->{for(var endpoint:endpoints)out.write(digestBytes(endpoint.retainedUseSha256()));})));
            if(!roster.equals(hex(value.getRosterSha256())))throw invalid();
            workflow.requireLive();return new Observation(request,revision,expires,roster,endpoints);
        }catch(IOException malformed){throw new SecurityException("Malformed original retained interval proof",malformed);}
    }

    private static String hex(ByteString hash){
        var value=HexFormat.of().formatHex(hash.toByteArray());digestBytes(value);return value;
    }
    private static UUID uuid(ByteString raw){
        if(raw.size()!=16)throw invalid();var b=raw.asReadOnlyByteBuffer();var id=new UUID(b.getLong(),b.getLong());
        if(id.equals(new UUID(0,0)))throw invalid();return id;
    }
    private static SecurityException invalid(){return new SecurityException("Original materialization interval is not retained or authorized");}
}
