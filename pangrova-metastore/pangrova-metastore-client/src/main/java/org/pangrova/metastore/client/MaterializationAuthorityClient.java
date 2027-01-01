package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.MaterializationDirectory;
import org.pangrova.protocol.meta.v1.MaterializationHead;
import org.pangrova.protocol.meta.v1.MaterializationHistoryRequest;
import org.pangrova.protocol.meta.v1.MaterializationRefreshEvent;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsRequest;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Current, ACL-filtered publication headers and their exact protected object identities. */
@Internal
public final class MaterializationAuthorityClient {
    private static final int REQUEST_BYTES = 16 * 1024;
    private static final int RESPONSE_BYTES = 4 * 1024 * 1024;
    private static final int BODY_BYTES = 1024 * 1024;
    private static final int MAX_HEADS = 1024;
    private static final int MAX_SOURCES = 512;
    private static final int MAX_PRINCIPAL = 512;
    private static final int NANOS_PER_MICRO = 1000;
    private static final ByteString SOURCE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final MethodDescriptor<ReadMaterializationPublicationsRequest,
            ReadMaterializationPublicationsResponse>
            READ = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadMaterializationPublicationsMethod(),
                    ReadMaterializationPublicationsResponse.parser(), RESPONSE_BYTES);
    private final Channel channel;
    private final ReadRoute route;

    private final MaterializationSeedClient seeds;
    private final MaterializationReaderClient readers;
    private final MaterializationIntervalClient intervals;

    MaterializationAuthorityClient(Channel channel, MetaRoute route, String leaf) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        if (!SOURCE.equals(this.route.getScopeId())) throw invalid();
        seeds = new MaterializationSeedClient(channel, route, leaf);
        readers = new MaterializationReaderClient(channel, route);
        intervals = new MaterializationIntervalClient(channel, route);
    }

    /** Private metadata staging on the same admitted Coordinator channel. */
    public MaterializationSeedClient seeds() {
        return seeds;
    }

    /** Exact reader holds under an original SQL owner, distinct from directory listings. */
    public MaterializationReaderClient readers() {
        return readers;
    }

    /** Original same-owner retained endpoints, not historical directory access. */
    public MaterializationIntervalClient intervals() { return intervals; }

    /** Bound to a current elected maintenance process; this does not grant a refresh. */
    public MaterializationScheduleReader schedules(
            org.pangrova.protocol.meta.v1.CoordinatorProcessFence holder, long epoch) {
        return new MaterializationScheduleReader(channel, route, holder, epoch);
    }


    public record Scope(String tenant, String principal, long authorizationRevision, long minimumPublicationRevision) {
        public Scope {
            identifier(tenant);
            if (principal.isBlank() || principal.indexOf('\0') >= 0 || principal.length() > MAX_PRINCIPAL
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(principal)
                    || authorizationRevision <= 0 || minimumPublicationRevision < 0) throw invalid();
        }
    }

    public record Name(String catalog, String schema, String table) {
        public Name {
            identifier(catalog);
            identifier(schema);
            identifier(table);
        }

        private byte[] orderKey() {
            return (catalog + '\0' + schema + '\0' + table).getBytes(StandardCharsets.UTF_8);
        }
    }

    public record Source(Name name,String catalogIncarnation,UUID tableUuid,UUID logicalIncarnation) {
        public Source {
            Objects.requireNonNull(name);identifier(catalogIncarnation);
            if((tableUuid==null)==(logicalIncarnation==null)||(tableUuid!=null&&tableUuid.equals(new UUID(0,0)))
                    ||(logicalIncarnation!=null&&logicalIncarnation.equals(new UUID(0,0))))throw invalid();
        }
        public Source(Name name,String catalogIncarnation,UUID tableUuid){this(name,catalogIncarnation,tableUuid,null);}
        public static Source logical(Name name,String catalogIncarnation,UUID incarnation){return new Source(name,catalogIncarnation,null,incarnation);}
        public boolean logical(){return logicalIncarnation!=null;}
    }

    public record Head(Name name, String catalogIncarnation, UUID generation, long definitionRevision,
            boolean suspended, Instant publishedAt, ExactObjectRevision publication, String contentSha256,
            List<Source> sources) {
        public Head {
            sources = List.copyOf(sources);
        }
    }

    public record ActiveGeneration(UUID id, long revision, Instant publishedAt, UUID physicalTableUuid,
            String commitFingerprint, String metadataLocationSha256, List<Long> sourceHeadRevisions,
            String refreshKind,long definitionCutRevision) {
        public ActiveGeneration {
            sourceHeadRevisions = List.copyOf(sourceHeadRevisions);
        }
    }

    /** The same declaration continues to own its name after publication. */
    public record Declaration(Name name, String catalogIncarnation, long catalogRevision, UUID incarnation,
            long epoch, boolean suspended, boolean dynamicTable, Instant created, Instant updated,
            ExactObjectRevision original, String digest, List<Source> sources, Optional<ActiveGeneration> active,
            Optional<Duration> targetLagOverride,ScheduleObservation schedule) {
        public Declaration {
            sources = List.copyOf(sources);
        }
    }

    /** Same selected persisted scheduler state, never inferred from configured lag. */
    public record ScheduleObservation(long objectEpoch,long version,String phase,Optional<Duration> targetLag,
            Optional<Instant> nextDue,Optional<Instant> lastSuccess,int consecutiveFailures) {}

    record HistorySelection(Optional<Name> name, int limit, MaterializationHistoryRequest.Kind kind) {
        HistorySelection {
            if (kind != MaterializationHistoryRequest.Kind.REFRESH && kind != MaterializationHistoryRequest.Kind.GC
                    && kind!=MaterializationHistoryRequest.Kind.DEPENDENCIES) {
                throw invalid();
            }
            Objects.requireNonNull(name, "name");
            if (limit < 1 || limit > 1000) throw invalid();
        }

        MaterializationHistoryRequest request() {
            var query = MaterializationHistoryRequest.newBuilder()
                    .setKind(kind).setLimit(limit);
            name.ifPresent(value -> query.setCatalog(value.catalog()).setSchema(value.schema()).setName(value.table()));
            return query.build();
        }
    }

    /** A refresh and the original declaration that was visible at the same authorized revision. */
    public record Refresh(Declaration declaration, UUID attemptId, long definitionRevision,
            String refreshKind, String trigger, String state, String requesting, String definer,
            Instant created, Instant updated) {}

    /** A retirement waiting for an authoritative retention and reader decision. */
    public record GcActivity(Declaration declaration, UUID generationId, String decision, String state,
                             String evidence, Instant created, Instant updated) {}
    public record Dependency(Declaration upstream,Declaration downstream,long downstreamDefinitionRevision,String kind) {}

    /** Private authorized current physical evidence, not a file read or task grant. */
    public record Physical(org.pangrova.protocol.meta.v1.MaterializationPhysicalObservation wire,
            MaterializationReaderClient.Pinned generation,IcebergNativeMembershipEvidence membership,
            Optional<UUID> baseGeneration) {
        public String kind(){return wire.getAttempt().getRefreshKind();}
        public String trigger(){return wire.getAttempt().getTrigger();}
        public String root(){return wire.getPhysicalRoot();}
        public String metadataUri(){return wire.getMetadataUri();}
    }

    public Physical physical(Scope scope,Name name,UUID expected,Instant deadline,MetaCallDeadline workflow) {
        var selection=org.pangrova.protocol.meta.v1.MaterializationPhysicalSelector.newBuilder()
                .setCatalog(name.catalog()).setSchema(name.schema()).setName(name.table())
                .setExpectedGenerationId(ByteString.copyFrom(java.nio.ByteBuffer.allocate(16)
                        .putLong(expected.getMostSignificantBits()).putLong(expected.getLeastSignificantBits()).array())).build();
        var request=ReadMaterializationPublicationsRequest.newBuilder().setRoute(route)
                .setTenant(scope.tenant()).setPrincipal(scope.principal())
                .setExpectedAuthorizationRevision(scope.authorizationRevision())
                .setMinimumPublicationRevision(scope.minimumPublicationRevision())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setPhysicalSelector(selection).build();
        workflow.limit(deadline);
        var response=MetaClient.unary(channel,READ,request,REQUEST_BYTES,workflow);
        if(!response.hasPhysical())throw invalid();
        var wire=response.getPhysical();
        if(!wire.hasSelection()||!wire.getSelection().equals(selection)||!wire.getTenant().equals(scope.tenant())
                || !wire.getPrincipal().equals(scope.principal())||wire.getAuthorizationRevision()!=scope.authorizationRevision()
                ||wire.getPublicationRevision()<scope.minimumPublicationRevision())throw invalid();
        var observed=ReadObservationChecks.requireReadCut(route,wire.getRoute(),wire.getApplied(),wire.getObservedAt(),deadline);
        var expires=ReadObservationChecks.requireExpiry(observed,wire.getObservationExpiresAt(),deadline,
                "Invalid physical publication expiry");
        workflow.limit(expires);
        try {
            var result=decodePhysicalOriginal(wire);
            workflow.requireLive();
            return result;
        }catch(IOException failure){throw invalid();}
    }

    /** Independent process fixture decodes the same already authenticated original observation. */
    public static Physical decodePhysicalOriginal(org.pangrova.protocol.meta.v1.MaterializationPhysicalObservation wire)
            throws IOException{
        if(!wire.hasSelection()||!wire.hasAttempt()||wire.getPublicationRevision()<=0
                ||!wire.getAttempt().getState().equals("PUBLISHED")||wire.getAttempt().hasErrorCode())throw invalid();
        var selected=wire.getSelection();
        var generation=MaterializationReaderClient.decodePhysicalGeneration(wire.getCanonicalGeneration(),wire.getPublicationRevision());
        var expected=uuid(selected.getExpectedGenerationId());
        if(!generation.generation().equals(expected)||!uuid(wire.getAttempt().getAttemptId()).equals(expected)
                ||!uuid(wire.getAttempt().getIncarnation()).equals(generation.incarnation())
                ||wire.getAttempt().getDefinitionRevision()<=0
                || !Sha256Digests.sha256Hex(wire.getMetadataUri()).equals(generation.metadataLocationSha256())) throw invalid();
        new MaterializationReaderClient.ProtectedLocation(wire.getPhysicalRoot(),wire.getMetadataUri());
        if(!generation.metadata().revision().matchesLocation(wire.getMetadataUri(),generation.metadata().revision().sizeBytes()))throw invalid();
        var membership=IcebergNativeMembershipEvidence.fromAuthorizedSnapshot(wire.getCanonicalMembership(),
                wire.getMembershipSha256(),SOURCE,wire.getPhysicalRoot(),generation.metadata().revision(),
                generation.nativeSnapshot());
        var base=wire.hasBaseGenerationId()?Optional.of(uuid(wire.getBaseGenerationId())):Optional.<UUID>empty();
        if(("FULL".equals(wire.getAttempt().getRefreshKind()))!=base.isEmpty()
                ||base.filter(expected::equals).isPresent())throw invalid();
        return new Physical(wire,generation,membership,base);
    }

    /** Exact original query pin diagnostic, not a grant to read the physical table. */
    public record PinState(org.pangrova.protocol.meta.v1.MaterializationPinStateObservation wire,
            String execution,UUID generation,String tenant,String principal,Name logical,long pinRevision,
            Optional<UUID> terminalEvent,Optional<Long> terminalRevision) {
        public boolean released(){return terminalEvent.isPresent();}
    }

    public PinState pinState(Scope scope,Name name,String execution,UUID expected,Optional<PinState> prior,
            Instant deadline,MetaCallDeadline workflow) {
        var selection=org.pangrova.protocol.meta.v1.MaterializationPinStateSelector.newBuilder()
                .setExecutionId(execution).setCatalog(name.catalog()).setSchema(name.schema()).setTable(name.table())
                .setExactGenerationId(ByteString.copyFrom(java.nio.ByteBuffer.allocate(16)
                        .putLong(expected.getMostSignificantBits()).putLong(expected.getLeastSignificantBits()).array()));
        prior.ifPresent(original->{
            if(!original.execution().equals(execution)||!original.generation().equals(expected)
                    ||!original.tenant().equals(scope.tenant())||!original.principal().equals(scope.principal())
                    ||!original.logical().equals(name))throw invalid();
            selection.setOriginalReaderIntent(original.wire().getCanonicalReaderIntent())
                    .setPinRevision(original.pinRevision());
        });
        var request=ReadMaterializationPublicationsRequest.newBuilder().setRoute(route)
                .setTenant(scope.tenant()).setPrincipal(scope.principal())
                .setExpectedAuthorizationRevision(scope.authorizationRevision())
                .setMinimumPublicationRevision(scope.minimumPublicationRevision())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setPinStateSelector(selection).build();
        workflow.limit(deadline);
        var response=MetaClient.unary(channel,READ,request,REQUEST_BYTES,workflow);
        if(!response.hasPinState())throw invalid();
        var wire=response.getPinState();
        var observed=ReadObservationChecks.requireReadCut(route,wire.getRoute(),wire.getApplied(),wire.getObservedAt(),deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed,wire.getObservationExpiresAt(),deadline,
                "Invalid original pin observation expiry"));
        try{
            var pin=decodePinOriginal(wire);
            if(!pin.execution().equals(execution)||!pin.generation().equals(expected)
                    ||!pin.tenant().equals(scope.tenant())||!pin.principal().equals(scope.principal())
                    ||!pin.logical().equals(name)||prior.isEmpty()&&pin.released())throw invalid();
            prior.ifPresent(original->{
                if(pin.pinRevision()!=original.pinRevision()||!wire.getCanonicalReaderIntent().equals(
                        original.wire().getCanonicalReaderIntent())||(original.released()
                        &&(!pin.terminalEvent().equals(original.terminalEvent())
                        ||!pin.terminalRevision().equals(original.terminalRevision()))))throw invalid();
            });
            workflow.requireLive();return pin;
        }catch(IOException failure){throw invalid();}
    }

    public static PinState decodePinOriginal(org.pangrova.protocol.meta.v1.MaterializationPinStateObservation wire)
            throws IOException {
        var original=wire.getCanonicalReaderIntent();
        if(original.isEmpty()||original.size()>REQUEST_BYTES||wire.getPinRevision()<=0||!wire.hasApplied()
                ||wire.getApplied().getIndex()<wire.getPinRevision())throw invalid();
        try(var in=new java.io.DataInputStream(original.newInput())){
            String execution=pinText(in,4096);
            pinText(in,4096);pinText(in,4096);
            if(in.readLong()<=0)throw invalid();
            pinDigest(in);
            if(in.readLong()<=0)throw invalid();
            pinDigest(in);
            String tenant=pinText(in,1024),principal=pinText(in,1024);
            if(in.readLong()<=0)throw invalid();
            long sourceCut=in.readLong();
            if(sourceCut<0||sourceCut>=wire.getPinRevision()||!tenant.equals(pinText(in,256)))throw invalid();
            var name=new Name(pinText(in,256),pinText(in,256),pinText(in,256));
            if(in.read()!=-1||!execution.equals(wire.getExecutionId())
                    ||!principal.equals(wire.getOwnerPrincipal()))throw invalid();
            var generation=uuid(wire.getGenerationId());
            var terminal=wire.hasTerminalEvent()?Optional.of(uuid(wire.getTerminalEvent())):Optional.<UUID>empty();
            var revision=wire.hasTerminalRevision()?Optional.of(wire.getTerminalRevision()):Optional.<Long>empty();
            if(terminal.isPresent()!=revision.isPresent()||revision.filter(value->value<=wire.getPinRevision()
                    ||value>=wire.getApplied().getIndex()).isPresent()
                    ||!wire.getPhase().equals(terminal.isPresent()?"RELEASED":"HELD"))throw invalid();
            return new PinState(wire,execution,generation,tenant,principal,name,wire.getPinRevision(),terminal,revision);
        }
    }

    private static String pinText(java.io.DataInputStream in,int max)throws IOException{
        int length=in.readUnsignedShort();
        if(length==0||length>max)throw invalid();
        byte[] raw=in.readNBytes(length);
        String value=new String(raw,StandardCharsets.UTF_8);
        if(raw.length!=length||value.isBlank()||value.indexOf(0)>=0
                ||!Arrays.equals(raw,value.getBytes(StandardCharsets.UTF_8)))throw invalid();
        return value;
    }

    private static void pinDigest(java.io.DataInputStream in)throws IOException{
        byte[] raw=in.readNBytes(32);
        if(raw.length!=32||Arrays.equals(raw,new byte[32]))throw invalid();
    }

    /** Historical retained-source evidence. This is never a grant to open a past native table. */
    public record RetainedSource(int role, Name source, UUID tableUuid, long headRevision,
            Optional<Long> snapshot, ByteString headSha256, ByteString useSha256, long heldRevision,
            Optional<UUID> terminalEvent, Optional<Long> terminalRevision, Optional<Instant> releasedAt,
            org.pangrova.metastore.api.ImmutableRootRef.ObjectRef metadata, String root, String metadataUri,
            ByteString proofSha256) {
        public boolean released() { return terminalEvent.isPresent(); }
    }

    public record Retained(org.pangrova.protocol.meta.v1.MaterializationRetainedObservation wire,
            UUID generation, UUID incarnation, UUID attempt, Optional<UUID> baseGeneration, List<RetainedSource> sources) {
        public Retained { sources=List.copyOf(sources); }
        public String kind() { return wire.getAttempt().getRefreshKind(); }
        public String trigger() { return wire.getAttempt().getTrigger(); }
        public RetainedSource selection(int role) {
            return sources.stream().filter(source->source.role()==role).findFirst().orElseThrow(MaterializationAuthorityClient::invalid);
        }
        public boolean released() {
            return !sources.isEmpty() && sources.stream().allMatch(RetainedSource::released);
        }
    }

    public Retained retained(Scope scope,Name name,UUID expected,Instant deadline,MetaCallDeadline workflow) {
        var selection=org.pangrova.protocol.meta.v1.MaterializationRetainedSelector.newBuilder()
                .setCatalog(name.catalog()).setSchema(name.schema()).setName(name.table())
                .setExpectedGenerationId(ByteString.copyFrom(java.nio.ByteBuffer.allocate(16)
                        .putLong(expected.getMostSignificantBits()).putLong(expected.getLeastSignificantBits()).array())).build();
        var request=ReadMaterializationPublicationsRequest.newBuilder().setRoute(route)
                .setTenant(scope.tenant()).setPrincipal(scope.principal()).setExpectedAuthorizationRevision(scope.authorizationRevision())
                .setMinimumPublicationRevision(scope.minimumPublicationRevision())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setRetainedSelector(selection).build();
        workflow.limit(deadline);
        var response=MetaClient.unary(channel,READ,request,REQUEST_BYTES,workflow);
        if(!response.hasRetained())throw invalid();
        var wire=response.getRetained();
        if(!wire.hasSelection()||!wire.getSelection().equals(selection)||!wire.getTenant().equals(scope.tenant())
                ||!wire.getPrincipal().equals(scope.principal())||wire.getAuthorizationRevision()!=scope.authorizationRevision()
                ||wire.getPublicationRevision()<scope.minimumPublicationRevision())throw invalid();
        var observed=ReadObservationChecks.requireReadCut(route,wire.getRoute(),wire.getApplied(),wire.getObservedAt(),deadline);
        var expires=ReadObservationChecks.requireExpiry(observed,wire.getObservationExpiresAt(),deadline,"Invalid retained publication expiry");
        workflow.limit(expires);
        try {var result=decodeRetainedOriginal(wire);workflow.requireLive();return result;}
        catch(IOException failure){throw invalid();}
    }

    private static ByteString retainedDigest(ByteString value){
        if(value.size()!=32||value.equals(ByteString.copyFrom(new byte[32])))throw invalid();return value;
    }

    /** Decode the exact already authenticated Meta observation in the independent process. */
    public static Retained decodeRetainedOriginal(org.pangrova.protocol.meta.v1.MaterializationRetainedObservation wire)
            throws IOException {
        MetaWireCodec.requireKnown(wire);
        if(!wire.hasSelection()||!wire.hasAttempt()||!wire.hasObservedAt()||!wire.hasObservationExpiresAt()
                ||wire.getPublicationRevision()<=0||wire.getAuthorizationRevision()<=0||wire.getApplied().getIndex()<wire.getPublicationRevision())throw invalid();
        var selection=wire.getSelection();
        new Name(selection.getCatalog(),selection.getSchema(),selection.getName());
        var generation=uuid(wire.getGenerationId());var incarnation=uuid(wire.getMaterializationIncarnation());
        var attempt=uuid(wire.getOriginalAttemptId());var history=wire.getAttempt();
        var observed=MetaWireCodec.decodeInstant(wire.getObservedAt());
        if(!MetaWireCodec.decodeInstant(wire.getObservationExpiresAt()).isAfter(observed)
                ||!generation.equals(uuid(selection.getExpectedGenerationId()))||!generation.equals(attempt)
                ||!attempt.equals(uuid(history.getAttemptId()))||!incarnation.equals(uuid(history.getIncarnation()))
                ||history.getDefinitionRevision()<=0||!history.getState().equals("PUBLISHED")||history.hasErrorCode()
                ||!history.getRequesting().equals(wire.getPrincipal())||!history.getDefiner().equals(wire.getPrincipal())
                ||!history.hasCreatedAt()||!history.hasUpdatedAt()
                ||MetaWireCodec.decodeInstant(history.getUpdatedAt()).isBefore(MetaWireCodec.decodeInstant(history.getCreatedAt()))
                ||MetaWireCodec.decodeInstant(history.getUpdatedAt()).isAfter(observed))throw invalid();
        var base=wire.hasBaseGenerationId()?Optional.of(uuid(wire.getBaseGenerationId())):Optional.<UUID>empty();
        if(base.filter(generation::equals).isPresent())throw invalid();
        if(!validRefreshKind(history.getRefreshKind()))throw invalid();
        int expected="FULL".equals(history.getRefreshKind())?1:3;
        if(expected==1?base.isPresent():base.isEmpty())throw invalid();
        if(wire.getSourcesCount()!=expected)throw invalid();
        var sources=new ArrayList<RetainedSource>();
        for(var source:wire.getSourcesList()){
            MetaWireCodec.requireKnown(source);
            int role=source.getRole();
            if(role!=sources.size()+1||source.getHeadRevision()<=0||source.getHeldRevision()<=history.getDefinitionRevision()
                    ||source.getHeldRevision()>=wire.getPublicationRevision()||source.hasSnapshotId()&&source.getSnapshotId()<=0
                    ||source.hasTerminalEventId()!=source.hasTerminalRevision()||source.hasTerminalEventId()!=source.hasReleasedAt())throw invalid();
            var released=source.hasReleasedAt()?Optional.of(MetaWireCodec.decodeInstant(source.getReleasedAt())):Optional.<Instant>empty();
            if(released.filter(at->at.isAfter(observed)||at.isBefore(MetaWireCodec.decodeInstant(history.getUpdatedAt()))).isPresent()
                    ||source.hasTerminalRevision()&&(source.getTerminalRevision()<source.getHeldRevision()||source.getTerminalRevision()>=wire.getApplied().getIndex()))throw invalid();
            org.pangrova.metastore.api.ImmutableRootRef.ObjectRef reference;
            try(var input=new java.io.DataInputStream(source.getOriginalMetadataRef().newInput())){
                reference=ImmutableRootRefCodec.readObject(input);if(input.read()!=-1)throw invalid();
            }
            new MaterializationReaderClient.ProtectedLocation(source.getSourceRoot(),source.getOriginalMetadataUri());
            if(!reference.revision().matchesLocation(source.getOriginalMetadataUri(),reference.revision().sizeBytes()))throw invalid();
            var row=new RetainedSource(role,new Name(source.getSourceCatalog(),source.getSourceSchema(),source.getSourceTable()),
                    uuid(source.getSourceTableUuid()),source.getHeadRevision(),source.hasSnapshotId()?Optional.of(source.getSnapshotId()):Optional.empty(),
                    retainedDigest(source.getSourceHeadSha256()),retainedDigest(source.getRetainedUseSha256()),source.getHeldRevision(),
                    source.hasTerminalEventId()?Optional.of(uuid(source.getTerminalEventId())):Optional.empty(),
                    source.hasTerminalRevision()?Optional.of(source.getTerminalRevision()):Optional.empty(),released,reference,
                    source.getSourceRoot(),source.getOriginalMetadataUri(),retainedDigest(source.getOriginalProofSha256()));
            if(!sources.isEmpty()){
                var target=sources.get(0);
                if(row.heldRevision()!=target.heldRevision()||!row.terminalEvent().equals(target.terminalEvent())
                        ||!row.terminalRevision().equals(target.terminalRevision())||!row.releasedAt().equals(target.releasedAt()))throw invalid();
            }
            sources.add(row);
        }
        return new Retained(wire,generation,incarnation,attempt,base,sources);
    }

    public sealed interface Result permits Observation, Unavailable {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason) implements Result {}

    /** Reading the directory after the original authority deadline is forbidden. */
    public static final class Observation implements Result {
        private final long revision;
        private final List<Declaration> declarations;
        private final List<Head> heads;
        private final Optional<List<Refresh>> refreshes;
        private final Optional<List<GcActivity>> gcEntries;
        private final Optional<List<Dependency>> dependencies;
        private final MetaCallDeadline workflow;

        private Observation(long revision, List<Head> heads, List<Declaration> declarations,
                Optional<List<Refresh>> refreshes, Optional<List<GcActivity>> gcEntries,Optional<List<Dependency>> dependencies, MetaCallDeadline workflow) {
            this.dependencies=dependencies.map(List::copyOf);
            this.gcEntries = gcEntries.map(List::copyOf);
            this.refreshes = refreshes.map(List::copyOf);
            this.declarations = List.copyOf(declarations);
            this.revision = revision;
            this.heads = List.copyOf(heads);
            this.workflow = workflow;
        }

        public long revision() {
            workflow.requireLive();
            return revision;
        }

        public List<Declaration> declarations() {
            workflow.requireLive();
            return declarations;
        }

        public List<Refresh> refreshHistory() {
            workflow.requireLive();
            return refreshes.orElseThrow(() -> new IllegalStateException("Refresh history was not selected"));
        }

        public List<GcActivity> gcHistory() {
            workflow.requireLive();
            return gcEntries.orElseThrow(() -> new IllegalStateException("GC history was not selected"));
        }

        public List<Dependency> dependencyHistory(){workflow.requireLive();return dependencies.orElseThrow(()->new IllegalStateException("Dependency history was not selected"));}

        public List<Head> heads() {
            workflow.requireLive();
            return heads;
        }
    }

    public sealed interface RefreshResult permits Frozen, Rejected, Unconfirmed {}

    public record Frozen(long revision) implements RefreshResult {}

    public record Rejected(SourceAuthorityUnavailable.Reason reason) implements RefreshResult {}

    public record Unconfirmed() implements RefreshResult {}

    /** Freeze one SQL authority and source cut. Only the separate native CAS publishes a generation. */
    public RefreshResult freeze(MaterializationDefinitionClient.Intent selection,
            Instant deadline, MetaCallDeadline workflow) {
        var request = selection.requestRefresh(route, deadline);
        return new SourceMutationCall<RefreshResult>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!request.getOperationId().equals(receipt.getMaterializationRefreshSha256())) throw invalid();
            return new Frozen(receipt.getAppliedRevision());
        }, Rejected::new, new Unconfirmed()).mutate(deadline, workflow);
    }

    /** Both visible heads and every dependency are checked under the statement's exact authorization revision. */
    Result publications(Scope scope, Optional<HistorySelection> selection, Instant deadline,
            MetaCallDeadline workflow) {
        workflow.limit(deadline);
        var request = ReadMaterializationPublicationsRequest.newBuilder().setRoute(route)
                .setTenant(scope.tenant()).setPrincipal(scope.principal())
                .setExpectedAuthorizationRevision(scope.authorizationRevision())
                .setMinimumPublicationRevision(scope.minimumPublicationRevision())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        selection.ifPresent(history -> request.setHistory(history.request()));
        var response = MetaClient.unary(channel, READ, request.build(), REQUEST_BYTES, workflow);
        if (response.hasUnavailable()) {
            return new Unavailable(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var observed = response.getObservation();
        if (!response.hasObservation() || !observed.getTenant().equals(scope.tenant())
                || !observed.getPrincipal().equals(scope.principal())
                || observed.getAuthorizationRevision() != scope.authorizationRevision()
                || observed.getPublicationRevision() < scope.minimumPublicationRevision()
                || Long.compareUnsigned(observed.getPublicationRevision(), observed.getApplied().getIndex()) > 0) {
            throw SourceAuthorityChecks.invalid("Materialization publication scope or revision mismatch");
        }
        var at = ReadObservationChecks.requireReadCut(route, observed.getRoute(), observed.getApplied(),
                observed.getObservedAt(), deadline);
        var expires = ReadObservationChecks.requireExpiry(at, observed.getObservationExpiresAt(), deadline,
                "Invalid publication observation expiry");
        try {
            var heads = decode(observed, at);
            var visible = declarations(observed, at, heads);
            if (selection.isPresent() != observed.hasHistory()) throw invalid();
            var refreshes = selection.filter(q -> q.kind() == MaterializationHistoryRequest.Kind.REFRESH)
                    .map(query -> refreshHistory(observed, scope, query, visible, at));
            var gcEntries = selection.filter(q -> q.kind() == MaterializationHistoryRequest.Kind.GC)
                    .map(query -> gcHistory(observed, query, visible, at));
            var dependencies=selection.filter(q->q.kind()==MaterializationHistoryRequest.Kind.DEPENDENCIES)
                    .map(query->dependencyHistory(observed,query,visible));
            workflow.limit(expires);
            return new Observation(observed.getPublicationRevision(), heads, visible, refreshes, gcEntries,dependencies,workflow);
        } catch (IOException | IllegalArgumentException malformed) {
            throw Status.DATA_LOSS.withDescription("Malformed publication directory")
                    .withCause(malformed).asRuntimeException();
        }
    }

    static List<Refresh> refreshHistory(MaterializationDirectory directory, Scope scope, HistorySelection selected,
            List<Declaration> visible, Instant observed) {
        var page = directory.getHistory();
        if (selected.kind() != MaterializationHistoryRequest.Kind.REFRESH || (page.getGcEntriesCount()!=0||page.getDependenciesCount()!=0)) {
            throw invalid();
        }
        var generations = new HashMap<UUID, UUID>();
        var declarations = historyDeclarations(directory, selected, visible, generations);
        var result = new ArrayList<Refresh>();
        var ids = new HashSet<UUID>();
        Instant previous = null;
        ByteString previousId = null;
        for (var row : page.getRefreshesList()) {
            var declaration = declarations.get(uuid(row.getIncarnation()));
            var attempt = refresh(row, scope.principal(), declaration, observed, generations);
            var created = attempt.created();
            if (!ids.add(attempt.attemptId()) || previous != null && (created.isAfter(previous)
                    || created.equals(previous)
                            && ByteString.unsignedLexicographicalComparator().compare(previousId, row.getAttemptId()) <= 0)) {
                throw invalid();
            }
            result.add(attempt);
            previous = created;
            previousId = row.getAttemptId();
        }
        return List.copyOf(result);
    }

    static List<Dependency> dependencyHistory(MaterializationDirectory directory,HistorySelection selected,List<Declaration> visible){
        var page=directory.getHistory();MetaWireCodec.requireKnown(page);
        if(selected.kind()!=MaterializationHistoryRequest.Kind.DEPENDENCIES||!page.hasSelection()||!selected.request().equals(page.getSelection())
                ||page.getRefreshesCount()!=0||page.getGcEntriesCount()!=0||page.getDependenciesCount()>selected.limit())throw invalid();
        var declarations=new HashMap<UUID,Declaration>();
        for(var row:visible)if(declarations.putIfAbsent(row.incarnation(),row)!=null)throw invalid();
        if(selected.name().isPresent()&&visible.stream().noneMatch(row->row.name().equals(selected.name().get())))throw invalid();
        var result=new ArrayList<Dependency>();var seen=new HashSet<String>();
        for(var edge:page.getDependenciesList()){
            MetaWireCodec.requireKnown(edge);
            var down=declarations.get(uuid(edge.getDownstreamIncarnation()));var up=declarations.get(uuid(edge.getUpstreamIncarnation()));
            if(down==null||up==null||down.incarnation().equals(up.incarnation())||edge.getDownstreamDefinitionRevision()<=0
                    ||edge.getDownstreamDefinitionRevision()>directory.getPublicationRevision()
                    ||!down.name().equals(new Name(edge.getDownstreamCatalog(),edge.getDownstreamSchema(),edge.getDownstreamName()))
                    ||!up.name().equals(new Name(edge.getUpstreamCatalog(),edge.getUpstreamSchema(),edge.getUpstreamName()))
                    ||!down.catalogIncarnation().equals(edge.getDownstreamCatalogIncarnation())||!up.catalogIncarnation().equals(edge.getUpstreamCatalogIncarnation())
                    ||selected.name().isPresent()&&!selected.name().get().equals(down.name())&&!selected.name().get().equals(up.name())
                    ||!seen.add(down.incarnation()+"/"+up.incarnation())||!Set.of("DIRECT","INDIRECT").contains(edge.getKind()))throw invalid();
            if(edge.getKind().equals("DIRECT")&&!down.sources().contains(Source.logical(up.name(),up.catalogIncarnation(),up.incarnation())))throw invalid();
            if(edge.getKind().equals("INDIRECT")&&!reaches(down,up,declarations,new HashSet<>(),0))throw invalid();
            result.add(new Dependency(up,down,edge.getDownstreamDefinitionRevision(),edge.getKind()));
        }
        return List.copyOf(result);
    }
    private static boolean reaches(Declaration from,Declaration target,Map<UUID,Declaration> declarations,Set<UUID> path,int depth){
        if(depth>=64||!path.add(from.incarnation()))throw invalid();
        try {for(var source:from.sources())if(source.logical()){
            var child=declarations.get(source.logicalIncarnation());
            if(child==null||!source.name().equals(child.name())||!source.catalogIncarnation().equals(child.catalogIncarnation()))throw invalid();
            if(child.incarnation().equals(target.incarnation())){if(depth>0)return true;}else if(reaches(child,target,declarations,path,depth+1))return true;
        }return false;}finally{path.remove(from.incarnation());}
    }

    private static Map<UUID, Declaration> historyDeclarations(MaterializationDirectory directory,
            HistorySelection selected, List<Declaration> visible, Map<UUID, UUID> generations) {
        var page = directory.getHistory();
        MetaWireCodec.requireKnown(page);
        if (!directory.hasHistory() || !page.hasSelection() || !selected.request().equals(page.getSelection())
                || page.getRefreshesCount() + page.getGcEntriesCount()+page.getDependenciesCount() > selected.limit()) throw invalid();
        var declarations = new HashMap<UUID, Declaration>();
        for (var row : visible) {
            row.active().ifPresent(active -> generations.put(active.id(), row.incarnation()));
            if (selected.name().isPresent() && !row.name().equals(selected.name().get())) continue;
            if (declarations.putIfAbsent(row.incarnation(), row) != null) throw invalid();
        }
        if (selected.name().isPresent() && declarations.size() != 1) throw invalid();
        return declarations;
    }

    static List<GcActivity> gcHistory(MaterializationDirectory directory, HistorySelection selected,
            List<Declaration> visible, Instant observed) {
        var page = directory.getHistory();
        if (selected.kind() != MaterializationHistoryRequest.Kind.GC || (page.getRefreshesCount()!=0||page.getDependenciesCount()!=0)) throw invalid();
        var generations = new HashMap<UUID, UUID>();
        var declarations = historyDeclarations(directory, selected, visible, generations);
        var result = new ArrayList<GcActivity>();
        var ids = new HashSet<UUID>();
        Instant previous = null;
        ByteString previousId = null;
        for (var row : page.getGcEntriesList()) {
            var declaration = declarations.get(uuid(row.getIncarnation()));
            var generation = uuid(row.getGenerationId());
            if (declaration == null || !row.getGenerationId().equals(row.getEntryId())
                    || generations.containsKey(generation) || row.getEvidence().isBlank()
                    || !row.hasCreatedAt() || !row.hasUpdatedAt()) {
                throw invalid();
            }
            var active = declaration.active().orElseThrow(MaterializationAuthorityClient::invalid);
            var created = ReadObservationChecks.requireInstant(row.getCreatedAt(), "Invalid GC creation time");
            var updated = ReadObservationChecks.requireInstant(row.getUpdatedAt(), "Invalid GC observation time");
            boolean deferred = row.getDecision().equals("DEFER") && row.getState().equals("PENDING")
                    && updated.equals(created);
            boolean collecting = row.getDecision().equals("COLLECT")
                    && (row.getState().equals("PENDING") || row.getState().equals("APPLIED"))
                    && Duration.between(created, updated).compareTo(Duration.ofDays(1)) >= 0;
            if ((!deferred && !collecting) || created.isBefore(declaration.created())
                    || created.isAfter(active.publishedAt()) || updated.isAfter(observed) || !ids.add(generation) || previous != null
                    && (created.isAfter(previous) || created.equals(previous)
                    && ByteString.unsignedLexicographicalComparator().compare(previousId, row.getEntryId()) <= 0)) {
                throw invalid();
            }
            result.add(new GcActivity(declaration, generation, row.getDecision(), row.getState(), row.getEvidence(),
                    created, updated));
            previous = created;
            previousId = row.getEntryId();
        }
        return List.copyOf(result);
    }

    private static Refresh refresh(MaterializationRefreshEvent row, String principal, Declaration declaration,
            Instant observed, Map<UUID, UUID> generations) {
        if (declaration == null || row.getDefinitionRevision() <= 0
                || !row.getRequesting().equals(principal) || !row.getDefiner().equals(principal)
                || !validRefreshKind(row.getRefreshKind())
                || !java.util.Set.of("MANUAL","CREATION","SCHEDULED").contains(row.getTrigger())
                || row.hasErrorCode() || !row.hasCreatedAt() || !row.hasUpdatedAt()) throw invalid();
        var created = ReadObservationChecks.requireInstant(row.getCreatedAt(), "Invalid refresh creation time");
        var updated = ReadObservationChecks.requireInstant(row.getUpdatedAt(), "Invalid refresh update time");
        if (created.isBefore(declaration.created()) || updated.isBefore(created) || updated.isAfter(observed)) {
            throw invalid();
        }
        var id = uuid(row.getAttemptId());
        if(declaration.active().filter(active->active.id().equals(id)).filter(active->
                !active.refreshKind().equals(row.getRefreshKind())||active.definitionCutRevision()!=row.getDefinitionRevision()).isPresent())throw invalid();
        requirePublication(row.getState(), declaration, id, generations.get(id), created, updated);
        return new Refresh(declaration, id, row.getDefinitionRevision(), row.getRefreshKind(), row.getTrigger(),
                row.getState(), row.getRequesting(), row.getDefiner(), created, updated);
    }

    private static void requirePublication(String state, Declaration declaration, UUID id, UUID owner,
            Instant created, Instant updated) {
        switch (state) {
            case "BUILDING" -> {
                if (owner != null || !created.equals(updated)) throw invalid();
            }
            case "PUBLISHED" -> {
                // A later refresh can replace this generation without erasing the attempt.
                var active = declaration.active().orElseThrow(MaterializationAuthorityClient::invalid);
                if (updated.isAfter(active.publishedAt())
                        || active.id().equals(id) && !active.publishedAt().equals(updated)
                        || owner != null && !owner.equals(declaration.incarnation())) throw invalid();
            }
            default -> throw invalid();
        }
    }

    static List<Head> decode(MaterializationDirectory directory, Instant observed) throws IOException {
        if (directory.getRowsCount() > MAX_HEADS
                || directory.getRowsCount() > 0 && directory.getPublicationRevision() <= 0) throw invalid();
        var generations = new HashSet<UUID>();
        var heads = new ArrayList<Head>(directory.getRowsCount());
        byte[] previous = null;
        for (var row : directory.getRowsList()) {
            var name = new Name(row.getCatalog(), row.getSchema(), row.getName());
            previous = ordered(previous, name);
            var generation = uuid(row.getGenerationId());
            if (!generations.add(generation)) throw invalid();
            heads.add(head(row, name, generation, observed));
        }
        return List.copyOf(heads);
    }

    private static Head head(MaterializationHead row, Name name, UUID generation, Instant observed) throws IOException {
        var published = ReadObservationChecks.requireInstant(row.getPublishedAt(), "Invalid publication time");
        if (published.getNano() % NANOS_PER_MICRO != 0 || published.isAfter(observed)
                || row.getDefinitionRevision() <= 0 || !row.hasSuspended()
                || row.getSourcesCount() == 0 || row.getSourcesCount() > MAX_SOURCES) throw invalid();
        identifier(row.getCatalogIncarnation());
        var ref = ImmutableRootRefCodec.decodeObject(row.getCanonicalPublicationRef().toByteArray(), BODY_BYTES);
        var hex = HexFormat.of();
        SourceAuthorityChecks.requireNonzeroDigest(hex.parseHex(ref.revision().scopeSha256()), "publication scope");
        SourceAuthorityChecks.requireNonzeroDigest(hex.parseHex(ref.contentSha256()), "publication digest");
        var sources = sources(row.getSourcesList());
        return new Head(name, row.getCatalogIncarnation(), generation, row.getDefinitionRevision(), row.getSuspended(),
                published, ref.revision(), ref.contentSha256(), sources);
    }

    private static List<Source> sources(List<org.pangrova.protocol.meta.v1.MaterializationSourceTable> values) {
        if (values.isEmpty() || values.size() > MAX_SOURCES) throw invalid();
        var sources = new ArrayList<Source>(values.size());
        var ids = new HashSet<UUID>();
        byte[] previous = null;
        for (var source : values) {
            var table = new Name(source.getCatalog(), source.getSchema(), source.getTable());
            previous = ordered(previous, table);
            identifier(source.getCatalogIncarnation());
            boolean logical=source.hasLogicalIncarnation();
            if(logical!=source.getTableUuid().isEmpty())throw invalid();
            var id=uuid(logical?source.getLogicalIncarnation():source.getTableUuid());
            if(!ids.add(id))throw invalid();
            sources.add(logical?Source.logical(table,source.getCatalogIncarnation(),id):new Source(table,source.getCatalogIncarnation(),id));
        }
        return List.copyOf(sources);
    }

    private static Optional<ActiveGeneration> publication(MaterializationDirectory directory,
            org.pangrova.protocol.meta.v1.MaterializationDeclaration row, java.util.Set<UUID> ids,
            Instant created, Instant updated) {
        if (!row.hasActive()) return Optional.empty();
        var active = row.getActive();
        if (!active.hasPublishedAt()) throw invalid();
        var publishedAt = ReadObservationChecks.requireInstant(active.getPublishedAt(), "Invalid publication time");
        var generation = uuid(active.getGenerationId());
        if (row.getEpoch() == 0 || !ids.add(generation) || active.getRevision() <= 0
                || active.getRevision() > directory.getPublicationRevision()
                ||active.getDefinitionCutRevision()<=0||active.getDefinitionCutRevision()>=active.getRevision()
                ||!validRefreshKind(active.getRefreshKind())
                || publishedAt.isBefore(created) || publishedAt.isAfter(updated)) throw invalid();
        if (active.getSourceHeadRevisionsCount() != row.getSourcesCount()
                || active.getSourceHeadRevisionsList().stream().anyMatch(revision -> revision <= 0)) throw invalid();
        var table = uuid(active.getPhysicalTableUuid());
        return Optional.of(new ActiveGeneration(generation, active.getRevision(), publishedAt, table,
                digest(active.getCommitFingerprint()), digest(active.getMetadataLocationSha256()),
                active.getSourceHeadRevisionsList(),active.getRefreshKind(),active.getDefinitionCutRevision()));
    }

    private static boolean validRefreshKind(String kind){
        return Set.of("FULL","INCREMENTAL_APPEND_ONLY","INCREMENTAL_PARTITION_REPLACE",
                "INCREMENTAL_AFFECTED_KEY","INCREMENTAL_CDC").contains(kind);
    }

    private static ScheduleObservation schedule(org.pangrova.protocol.meta.v1.MaterializationDeclaration row,
            Optional<ActiveGeneration> active,Optional<Duration> override){
        if(!row.hasSchedule())throw invalid();
        var value=row.getSchedule();MetaWireCodec.requireKnown(value);
        if(value.getObjectEpoch()!=row.getEpoch()||value.getScheduleVersion()<0||value.getConsecutiveFailures()<0
                ||(value.getPhase().equals("SUSPENDED")!=row.getSuspended()))throw invalid();
        var lag=value.hasTargetLagMs()?Optional.of(Duration.ofMillis(new MaterializationDefinitionClient.SetTargetLag(
                value.getTargetLagMs()).millis())):Optional.<Duration>empty();
        var next=value.hasNextDue()?Optional.of(ReadObservationChecks.requireInstant(value.getNextDue(),"Invalid schedule due")):Optional.<Instant>empty();
        var success=value.hasLastSuccess()?Optional.of(ReadObservationChecks.requireInstant(value.getLastSuccess(),"Invalid schedule success")):Optional.<Instant>empty();
        if(!success.equals(active.map(ActiveGeneration::publishedAt))||override.isPresent()&&!override.equals(lag))throw invalid();
        boolean valid=switch(value.getPhase()){
            case "DISABLED"->lag.isEmpty()&&next.isEmpty();
            case "AWAITING_PUBLICATION"->lag.isPresent()&&active.isEmpty()&&next.isEmpty();
            case "ACTIVE"->lag.isPresent()&&active.isPresent()&&next.isPresent();
            case "POLICY_SUSPENDED"->lag.isPresent()&&active.isPresent();
            case "SUSPENDED"->true;
            default->false;
        };
        if(!valid)throw invalid();
        return new ScheduleObservation(value.getObjectEpoch(),value.getScheduleVersion(),value.getPhase(),lag,next,success,value.getConsecutiveFailures());
    }

    private static String digest(ByteString value) {
        var digest = HexFormat.of().formatHex(value.toByteArray());
        SourceCatalogIntentCodec.digestBytes(digest);
        return digest;
    }

    static List<Declaration> declarations(MaterializationDirectory directory, Instant observed, List<Head> active)
            throws IOException {
        if (active.size() + directory.getDeclarationsCount() > MAX_HEADS
                || directory.getDeclarationsCount() > 0 && directory.getPublicationRevision() <= 0) throw invalid();
        var names = new HashSet<Name>();
        active.forEach(row -> names.add(row.name()));
        var ids = new HashSet<UUID>();
        var result = new ArrayList<Declaration>();
        byte[] previous = null;
        for (var row : directory.getDeclarationsList()) {
            var name = new Name(row.getCatalog(), row.getSchema(), row.getName());
            previous = ordered(previous, name);
            var id = uuid(row.getIncarnation());
            var created = ReadObservationChecks.requireInstant(row.getCreatedAt(), "Invalid creation time");
            var updated = ReadObservationChecks.requireInstant(row.getUpdatedAt(), "Invalid change time");
            if (!names.add(name) || !ids.add(id) || !row.hasDynamicTable() || !row.hasSuspended()
                    || !row.hasEpoch() || row.getEpoch() < 0 || row.getCatalogRevision() <= 0
                    || created.isAfter(updated) || updated.isAfter(observed)) throw invalid();
            identifier(row.getCatalogIncarnation());
            var ref = ImmutableRootRefCodec.decodeObject(row.getCanonicalDefinitionRef().toByteArray(), BODY_BYTES);
            SourceCatalogIntentCodec.digestBytes(ref.contentSha256());
            var activeGeneration = publication(directory, row, ids, created, updated);
            Optional<Duration> lag = Optional.empty();
            if (row.hasTargetLagOverrideMs()) {
                if (row.getEpoch() == 0) throw invalid();
                var change = new MaterializationDefinitionClient.SetTargetLag(row.getTargetLagOverrideMs());
                lag = Optional.of(Duration.ofMillis(change.millis()));
            }
            result.add(new Declaration(name, row.getCatalogIncarnation(), row.getCatalogRevision(), id,
                    row.getEpoch(), row.getSuspended(), row.getDynamicTable(), created, updated, ref.revision(),
                    ref.contentSha256(), sources(row.getSourcesList()), activeGeneration, lag,schedule(row,activeGeneration,lag)));
        }
        return List.copyOf(result);
    }

    private static byte[] ordered(byte[] previous, Name name) {
        var key = name.orderKey();
        if (previous != null && Arrays.compareUnsigned(previous, key) >= 0) throw invalid();
        return key;
    }

    private static UUID uuid(ByteString value) {
        if (value.size() != 2 * Long.BYTES) throw invalid();
        var bytes = value.asReadOnlyByteBuffer();
        var result = new UUID(bytes.getLong(), bytes.getLong());
        if (result.equals(new UUID(0, 0))) throw invalid();
        return result;
    }

    private static void identifier(String name) {
        if (!ManagedIcebergCatalogIntentCodec.validIdentifier(name)) throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid materialization publication identity");
    }
}
