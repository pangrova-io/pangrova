package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.IndexDefinitionObservation;
import org.pangrova.protocol.meta.v1.IndexPublicationObservation;
import org.pangrova.protocol.meta.v1.ReadIndexDirectoryRequest;
import org.pangrova.protocol.meta.v1.ReadIndexDirectoryResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** A table-scoped directory with exact operation recovery. No build output is exposed by this API. */
@Internal
public final class IndexAuthorityClient {
    private static final int MAX_STABLE_TYPE_ID = 11;
    private static final MethodDescriptor<ReadIndexDirectoryRequest, ReadIndexDirectoryResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadIndexDirectoryMethod(),
                    ReadIndexDirectoryResponse.parser(), 1024 * 1024);
    private final Channel channel;
    private final ReadRoute route;
    private final String certificate;

    IndexAuthorityClient(Channel channel, MetaRoute route, String certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = certificate;
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw invalid("Index declarations require the source authority");
        }
    }

    public record Scope(String tenant, String principal, long authorizationRevision, String catalog,
            String incarnation, long catalogRevision, String schema, String table) {
        public Scope {
            if (authorizationRevision <= 0 || catalogRevision <= 0) {
                throw new IllegalArgumentException("Invalid index read revision");
            }
            for (String value : List.of(tenant, catalog, incarnation, schema, table)) validate(value, 256);
            validate(principal, 1024);
        }
    }

    public record Definition(String name, int type, List<String> columns, Map<String, String> properties,
            IcebergInputReader.Snapshot snapshot) {
        public Definition {
            columns = List.copyOf(columns);
            properties = Map.copyOf(properties);
            if (type < 1 || type > MAX_STABLE_TYPE_ID || columns.isEmpty() || columns.size() > 32
                    || properties.size() > 32 || new HashSet<>(columns).size() != columns.size()) {
                throw new IllegalArgumentException("Invalid index definition");
            }
            validate(name, 256);
            Objects.requireNonNull(snapshot);
            columns.forEach(value -> validate(value, 256));
            properties.forEach((key, value) -> {
                validate(key, 256);
                validate(value, 1024);
            });
        }
    }

    private static void validate(String value, int max) {
        if (value.isBlank() || value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > max
                || value.chars().anyMatch(Character::isISOControl)
                || !java.nio.charset.StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException("Invalid index text");
        }
    }

    public record Row(UUID id, int generation, Definition definition, Instant created, Instant updated,
            Optional<Long> activeRevision) {}

    public sealed interface Selection permits Directory, Refused {}

    public record Directory(Scope scope, UUID tableUuid, long revision, List<Row> rows, Instant expires,
            Optional<IndexPublication> publication)
            implements Selection {
        public Directory {
            rows = List.copyOf(rows);
            if (revision < 0 || rows.size() > 64 || revision == 0 && !rows.isEmpty()
                    || tableUuid.equals(new UUID(0, 0))) throw invalid("Invalid index directory");
        }
    }

    public record NativeLaunch(String signedRosterSha256, Instant protectedThrough, GenerationClient.Submission original) {
        public NativeLaunch {
            digestBytes(signedRosterSha256);
            Objects.requireNonNull(protectedThrough);
            Objects.requireNonNull(original);
        }
    }
    /** The original DDL operation, also the unique non-legacy Native Writer attempt component. */
    public static String nativeAttempt(DdlOwner owner) {
        return HexFormat.of().formatHex(hash(ascii("PANGROVA-INDEX-DDL-OP-V1\0"),
                encode(out -> text(out, owner.anchor().executionId(), 128))));
    }

    public record Intent(DdlOwner owner, String acceptanceSha256, Directory directory, UUID id,
            int generation, Optional<Definition> definition, Optional<NativeLaunch> nativeLaunch) {
        public Intent(DdlOwner owner,String acceptanceSha256,Directory directory,UUID id,int generation,Optional<Definition> definition) {
            this(owner,acceptanceSha256,directory,id,generation,definition,Optional.empty());
        }
        public Intent {
            Objects.requireNonNull(definition);
            Objects.requireNonNull(nativeLaunch);
            if(nativeLaunch.isPresent()) {
                var s=nativeLaunch.orElseThrow().original();
                var def=definition.orElseThrow();
                if (!(def.type()==11 && s.artifactType().equals("VECTOR_INDEX") || def.type()==2 && s.artifactType().equals("TEXT_INDEX"))
                        || !s.executionKind().equals("BUILD") || !s.tenant().equals(directory.scope().tenant()) ||
                        !s.principal().equals(directory.scope().principal()) || !s.artifact().equals(id.toString()) ||
                        !s.generation().equals(Integer.toString(generation)) || s.pages().isEmpty()) throw invalid("Wrong Native index generation");
            }
            if (generation < 0 || id.equals(new UUID(0, 0))) {
                throw new IllegalArgumentException("Missing index identity");
            }
        }

        public String statementSha256() {
            return HexFormat.of().formatHex(hash(ascii("PANGROVA-INDEX-DDL-V1\0"), body(this)));
        }
    }

    public sealed interface Result permits Committed, Refused, Unknown {}

    public record Committed(UUID indexId, long revision) implements Result {}

    public record Refused(Reason reason) implements Result, Selection {}

    public record Unknown() implements Result {}

    /** Read one table-scoped, authorization-bound directory from a single Meta view. */
    public Selection read(Scope scope, Instant deadline, MetaCallDeadline workflow) {
        return read(scope, Optional.empty(), deadline, workflow);
    }

    public record Generation(UUID index, int generation) {
        public Generation {
            if (generation < 0 || index.equals(new UUID(0, 0))) throw invalid("Invalid index generation");
        }
    }

    public Selection read(Scope scope, Optional<Generation> detail, Instant deadline, MetaCallDeadline workflow) {
        return observe(scope,detail,false,false,deadline,workflow).selection();
    }

    /** Not an active-generation hint: only the exact known historical original, for retention inspection. */
    public sealed interface RetainedResult permits RetainedGeneration,RefusedRetained {}
    public record RefusedRetained(Reason reason) implements RetainedResult {}
    public record RetainedGeneration(UUID tableId, Row declaration, boolean dropped, IndexPublication original,
            Optional<Instant> sourceProtectedThrough,Optional<IndexRetainedReference> reference) implements RetainedResult {}
    public record NativeGeneration(UUID tableId, Row row, String job,String originalSha256,long declarationRevision,
            GenerationClient.Publication publication) {}
    /** A bound native receipt is not a READY index until its original reports and output manifest have replayed. */
    public Optional<NativeGeneration> readNative(Scope scope,Generation id,Instant deadline,MetaCallDeadline workflow){
        return observe(scope,Optional.of(id),false,true,deadline,workflow).nativeGeneration();
    }
    private record Projected(Selection selection,Optional<RetainedGeneration> retained,Optional<NativeGeneration> nativeGeneration) {}

    public RetainedResult readRetained(Scope scope,Generation id,Instant deadline,MetaCallDeadline workflow) {
        var result=observe(scope,Optional.of(id),true,false,deadline,workflow);
        if(result.selection() instanceof Refused refused) return new RefusedRetained(refused.reason());
        return result.retained().orElseThrow(()->invalid("Missing original retained index receipt"));
    }

    /** A known original START is visible solely to its distinct, currently enrolled native observer. */
    public Optional<IndexReferenceObservation> readReference(Scope scope,Generation id,UUID attempt,boolean attach,long start,
            Instant deadline,MetaCallDeadline workflow){
        return readReferenceStatus(scope,id,attempt,attach,start,deadline,workflow).map(ReferenceStatus::original);
    }
    public record ReferenceStatus(IndexReferenceObservation original,java.util.OptionalLong verifiedAt){}
    public Optional<ReferenceStatus> readReferenceStatus(Scope scope,Generation id,UUID attempt,boolean attach,long start,
            Instant deadline,MetaCallDeadline workflow){
        var data=readReferenceSlot(scope,id,IndexReferenceObservation.lookup(id,attempt,attach,start),true,deadline,workflow);
        if(data.isEmpty())return Optional.empty();var o=data.orElseThrow();
        var v=IndexReferenceObservation.decode(o.getIndexReferenceCandidate(),id,attempt,attach,start);
        if(!uuid(o.getTableUuid()).equals(v.draft().tableUuid())||v.acknowledgedAt()>o.getDirectoryRevision()
                || o.getDirectoryRevision()>o.getApplied().getIndex() ||v.draft().authorizationRevision()!=scope.authorizationRevision()
                ||v.draft().catalogRevision()!=scope.catalogRevision())throw invalid("Stale index reference ACK");
        return Optional.of(new ReferenceStatus(v, v.acknowledgedAt()==o.getDirectoryRevision() ? java.util.OptionalLong.empty()
                : java.util.OptionalLong.of(o.getDirectoryRevision())));
    }

    public Optional<IndexReferenceObservation.Base> readReferenceBase(Scope scope,Generation id,UUID attempt,long claim,long pin,Instant deadline,MetaCallDeadline workflow){
        var lookup=IndexReferenceObservation.baseLookup(id,attempt,claim,pin);var data=readReferenceSlot(scope,id,lookup,false,deadline,workflow);
        if(data.isEmpty())return Optional.empty();var o=data.orElseThrow();var base=IndexReferenceObservation.decodeBase(o.getIndexReferenceBase(),lookup);
        if(!uuid(o.getTableUuid()).equals(base.table())||o.getDirectoryRevision()!=claim||Math.max(claim,pin)>o.getApplied().getIndex())
            throw invalid("Foreign index reference predecessor");return Optional.of(base);
    }
    private Optional<org.pangrova.protocol.meta.v1.IndexDirectoryObservation> readReferenceSlot(Scope scope,Generation id,byte[] selector,
            boolean observer,Instant deadline,MetaCallDeadline workflow){
        workflow.limit(deadline);var builder=ReadIndexDirectoryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setTenant(scope.tenant()).setPrincipal(scope.principal())
                .setAuthorizationRevision(scope.authorizationRevision()).setCatalog(scope.catalog()).setCatalogIncarnation(scope.incarnation())
                .setCatalogRevision(scope.catalogRevision()).setSchema(scope.schema()).setTable(scope.table())
                .setPublicationIndex(ByteString.copyFrom(encode(out->{out.writeLong(id.index().getMostSignificantBits());out.writeLong(id.index().getLeastSignificantBits());})))
                .setPublicationGeneration(id.generation());
        if(observer)builder.setIndexReferenceCandidate(ByteString.copyFrom(selector));else builder.setIndexReferenceBase(ByteString.copyFrom(selector));var request=builder.build();
        var response=MetaClient.unary(channel,READ,request,64*1024,workflow);
        if(response.hasUnavailable()){SourceAuthorityChecks.requireReason(response.getUnavailable());return Optional.empty();}
        var o=response.getObservation();var actual=new Scope(o.getTenant(),o.getPrincipal(),o.getAuthorizationRevision(),o.getCatalog(),
                o.getCatalogIncarnation(),o.getCatalogRevision(),o.getSchema(),o.getTable());
        if(!scope.equals(actual)||o.hasRetainedIndexReference()||o.hasIndexReferenceCandidate()!=observer||o.hasIndexReferenceBase()==observer||o.hasPublication()||o.hasNativeGeneration()||o.getRowsCount()!=0
                ||!o.hasDirectoryRevision())throw invalid("Foreign index reference response");
        var at=ReadObservationChecks.requireReadCut(route,o.getRoute(),o.getApplied(),o.getObservedAt(),deadline);
        ReadObservationChecks.requireExpiry(at,o.getObservationExpiresAt(),deadline,"Stale index reference observation");
        return Optional.of(o);
    }
    private Projected observe(Scope scope, Optional<Generation> detail,boolean retained,boolean nativeDetail,Instant deadline, MetaCallDeadline workflow) {
        workflow.limit(deadline);
        var request = ReadIndexDirectoryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setTenant(scope.tenant())
                .setPrincipal(scope.principal()).setAuthorizationRevision(scope.authorizationRevision())
                .setCatalog(scope.catalog()).setCatalogIncarnation(scope.incarnation())
                .setCatalogRevision(scope.catalogRevision()).setSchema(scope.schema()).setTable(scope.table());
        if(retained)request.setRetainedGeneration(true);
        detail.ifPresent(id -> request.setPublicationIndex(ByteString.copyFrom(encode(out -> {
            out.writeLong(id.index().getMostSignificantBits());
            out.writeLong(id.index().getLeastSignificantBits());
        }))).setPublicationGeneration(id.generation()));
        var response = MetaClient.unary(channel, READ, request.build(), 64 * 1024, workflow);
        if (response.hasUnavailable()) {
            return new Projected(new Refused(SourceAuthorityChecks.requireReason(response.getUnavailable())),Optional.empty(),Optional.empty());
        }
        var observed = response.getObservation();
        if (observed.hasRetainedIndexReference() && !retained || observed.hasIndexReferenceBase() || observed.hasIndexReferenceCandidate() || !observed.hasDirectoryRevision() || observed.getDirectoryRevision() > observed.getApplied().getIndex()
                || !scope.equals(new Scope(observed.getTenant(), observed.getPrincipal(),
                observed.getAuthorizationRevision(), observed.getCatalog(), observed.getCatalogIncarnation(),
                observed.getCatalogRevision(), observed.getSchema(), observed.getTable()))) {
            throw invalid("Mismatched index directory");
        }
        Instant at = ReadObservationChecks.requireReadCut(route, observed.getRoute(), observed.getApplied(),
                observed.getObservedAt(), deadline);
        Instant expiry = ReadObservationChecks.requireExpiry(at, observed.getObservationExpiresAt(), deadline,
                "Invalid index directory expiry");
        workflow.limit(expiry);
        var ids = new HashSet<UUID>();
        var names = new HashSet<String>();
        var rows = observed.getRowsList().stream().map(raw -> {
            var row = decode(raw, at);
            if (row.activeRevision().isPresent() && (row.activeRevision().orElseThrow() <= 0
                    || row.activeRevision().orElseThrow() > observed.getApplied().getIndex())) {
                throw invalid("Index publication outside observed revision");
            }
            if (!ids.add(row.id()) || !names.add(row.definition().name())) throw invalid("Duplicate index identity");
            return row;
        }).toList();
        Optional<IndexPublication> selected = Optional.empty();
        Optional<RetainedGeneration> audit=Optional.empty();
        if (observed.hasPublication()) {
            var expected = detail.orElseThrow(() -> invalid("Unrequested publication"));
            selected = Optional.of(publication(rows, expected, observed.getPublication(),
                    observed.getApplied().getIndex(), at));
            var proof=observed.getPublication();
            if (retained) {
                if(!proof.hasDeclarationDropped() || !proof.hasCurrentGeneration() || proof.getActive() || rows.size()!=1
                    || rows.get(0).generation()!=proof.getCurrentGeneration() || rows.get(0).activeRevision().isPresent())
                    throw invalid("Wrong retained index authority response");
                Optional<Instant> through=proof.hasSourceProtectedThrough()?
                    Optional.of(MetaWireCodec.decodeInstant(proof.getSourceProtectedThrough())):Optional.empty();
                // May be expired; never invent an Iceberg tag or extend provider protection beyond this horizon.
                var tableId=uuid(observed.getTableUuid());
                var ref=observed.hasRetainedIndexReference()?Optional.of(IndexRetainedReference.decode(observed.getRetainedIndexReference(),
                        expected,tableId,proof.getRevision(),scope)):Optional.<IndexRetainedReference>empty();
                if(ref.isPresent()&&(through.isEmpty()||ref.orElseThrow().snapshot()!=selected.orElseThrow().content().snapshot().snapshotId()))
                    throw invalid("Changed retained source generation");
                audit=Optional.of(new RetainedGeneration(tableId,rows.get(0),
                    proof.getDeclarationDropped(),selected.orElseThrow(),through,ref));
            } else if(proof.hasDeclarationDropped()||proof.hasCurrentGeneration()||proof.hasSourceProtectedThrough()){
                throw invalid("Unexpected retained generation data");
            }
        }
        Optional<NativeGeneration> nativeRow=Optional.empty();
        if(observed.hasNativeGeneration()) {
            var n=observed.getNativeGeneration();var id=detail.orElseThrow();
            if(!nativeDetail || retained || selected.isPresent() || rows.size()!=1 || !uuid(n.getIndexId()).equals(id.index())
                    || n.getGeneration()!=id.generation() || !rows.get(0).id().equals(id.index()) || rows.get(0).generation()!=id.generation()
                    || !List.of(2,11).contains(rows.get(0).definition().type()) || rows.get(0).activeRevision().isPresent()
                    || n.getDeclarationRevision()<=0 || n.getDeclarationRevision()>observed.getDirectoryRevision()
                    || n.getPublicationRevision()<=n.getDeclarationRevision() || n.getPublicationRevision()>observed.getApplied().getIndex()
                    || !n.hasPublishedAt())throw invalid("Native index pointer does not match the exact current declaration");
            var pub=new GenerationClient.Publication(nativeHash(n.getManifestSha256()),nativeHash(n.getReportsSha256()),
                    MetaWireCodec.decodeInstant(n.getPublishedAt()),n.getPublicationRevision());
            validate(n.getJobId(),1024);
            if(pub.publishedAt().isAfter(at) || pub.publishedAt().isBefore(rows.get(0).updated()))throw invalid("Wrong Native index clock");
            nativeRow=Optional.of(new NativeGeneration(uuid(observed.getTableUuid()),rows.get(0),n.getJobId(),nativeHash(n.getOriginalSha256()),n.getDeclarationRevision(),pub));
        }else if(nativeDetail && (observed.hasPublication() || !rows.isEmpty())){throw invalid("Wrong Native index purpose");}
        return new Projected(new Directory(scope, uuid(observed.getTableUuid()), observed.getDirectoryRevision(), rows, expiry, selected),audit,nativeRow);
    }

    /** An authorized historical generation is readable for rollback but cannot be the current READY generation. */
    private static String nativeHash(ByteString value){
        if(value.size()!=32 || value.equals(ByteString.copyFrom(new byte[32]))) throw invalid("Missing Native index original fingerprint");
        return HexFormat.of().formatHex(value.toByteArray());
    }
    static IndexPublication publication(List<Row> rows, Generation expected, IndexPublicationObservation proof,
            long applied, Instant at) {
        var content = IndexPublication.decode(proof.getPublicationBody());
        var published = MetaWireCodec.decodeInstant(proof.getPublishedAt());
        var row = rows.stream().filter(r -> r.id().equals(content.id())).findFirst()
                .orElseThrow(() -> invalid("Missing publication declaration"));
        if (!content.id().equals(expected.index()) || content.generation() != expected.generation()
                || content.generation() > row.generation() || content.kind() != row.definition().type()
                || proof.getRevision() <= 0 || proof.getRevision() > applied
                || !proof.hasPublishedAt() || published.isAfter(at) || published.isBefore(row.created())
                || proof.getActive() != row.activeRevision().filter(v -> v == proof.getRevision()).isPresent()
                || proof.getActive() && (row.generation() != content.generation()
                        || !row.definition().snapshot().equals(content.snapshot()) || published.isBefore(row.updated()))) {
            throw invalid("Wrong publication identity or read cut");
        }
        return new IndexPublication(content, proof.getRevision(), published, proof.getActive());
    }

    private static Row decode(IndexDefinitionObservation value, Instant at) {
        var properties = new TreeMap<String, String>();
        for (var item : value.getPropertiesList()) {
            if (properties.put(item.getName(), item.getValue()) != null) throw invalid("Duplicate index property");
        }
        var snapshot = value.getSourceSnapshot();
        var definition = new Definition(value.getName(), value.getIndexType(), value.getColumnsList(),
                properties, new IcebergInputReader.Snapshot(snapshot.getHeadRevision(), snapshot.getSnapshotId(),
                        HexFormat.of().formatHex(snapshot.getHeadSha256().toByteArray())));
        var created = MetaWireCodec.decodeInstant(value.getCreatedAt());
        var updated = MetaWireCodec.decodeInstant(value.getUpdatedAt());
        if (!value.hasGeneration() || value.getGeneration() < 0 || !value.hasCreatedAt() || !value.hasUpdatedAt()
                || created.isAfter(updated) || updated.isAfter(at)) throw invalid("Invalid index timestamps");
        return new Row(uuid(value.getIndexId()), value.getGeneration(), definition, created, updated,
                value.hasActiveRevision() ? Optional.of(value.getActiveRevision()) : Optional.empty());
    }

    private static UUID uuid(ByteString value) {
        if (value.size() != 16) throw invalid("Invalid index UUID");
        var b = value.asReadOnlyByteBuffer();
        var id = new UUID(b.getLong(), b.getLong());
        if (id.equals(new UUID(0, 0))) throw invalid("Empty index UUID");
        return id;
    }

    static byte[] body(Intent intent) {
        return encode(out -> {
            var scope = intent.directory().scope();
            SourceCatalogIntentCodec.writeOwner(out, intent.owner());
            out.write(digestBytes(intent.acceptanceSha256()));
            text(out, scope.principal(), 1024);
            out.writeLong(scope.authorizationRevision());
            for (String field : List.of(scope.tenant(), scope.catalog(), scope.incarnation(),
                    scope.schema(), scope.table())) {
                text(out, field, 256);
            }
            out.writeLong(intent.directory().tableUuid().getMostSignificantBits());
            out.writeLong(intent.directory().tableUuid().getLeastSignificantBits());
            out.writeLong(scope.catalogRevision());
            out.writeLong(intent.directory().revision());
            out.writeLong(intent.id().getMostSignificantBits());
            out.writeLong(intent.id().getLeastSignificantBits());
            out.writeInt(intent.generation());
            out.writeByte(intent.nativeLaunch().isPresent() ? 2 : intent.definition().isPresent() ? 1 : 0);
            if (intent.definition().isEmpty()) return;
            var def = intent.definition().orElseThrow();
            text(out, def.name(), 256);
            out.writeByte(def.type());
            out.writeByte(def.columns().size());
            for (String column : def.columns()) text(out, column, 256);
            out.writeByte(def.properties().size());
            for (var item : new TreeMap<>(def.properties()).entrySet()) {
                text(out, item.getKey(), 256);
                text(out, item.getValue(), 1024);
            }
            out.writeLong(def.snapshot().headRevision());
            out.writeLong(def.snapshot().snapshotId());
            out.write(digestBytes(def.snapshot().headSha256()));
            if (intent.nativeLaunch().isPresent()) {
                var launch=intent.nativeLaunch().orElseThrow();
                out.write(digestBytes(launch.signedRosterSha256()));
                out.writeLong(launch.protectedThrough().getEpochSecond());
                out.writeInt(launch.protectedThrough().getNano());
                out.write(launch.original().canonical());
            }
        });
    }

    static SourceAuthorityMutationRequest original(ReadRoute route, Intent intent, Instant deadline) {
        var operation = ByteString.copyFrom(hash(ascii("PANGROVA-INDEX-DDL-OP-V1\0"),
                encode(out -> text(out, intent.owner().anchor().executionId(), 128))));
        var encoded = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_INDEX_VALUE, operation, body(intent), deadline);
        return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                .setIndex(encoded.envelope()).build();
    }

    static Committed checked(SourceAuthorityMutationRequest request, Intent intent,
            SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var result = receipt.getIndex();
        if (!result.hasGeneration() || !result.hasDropped() || !uuid(result.getIndexId()).equals(intent.id())
                || result.getGeneration() != intent.generation() || result.getDropped() != intent.definition().isEmpty()
                || receipt.getAppliedRevision() <= intent.directory().revision()) {
            throw invalid("Index receipt differs from its original operation");
        }
        return new Committed(intent.id(), receipt.getAppliedRevision());
    }

    /** Submit the original once and resolve any uncertain response using the same operation identity. */
    public Result submit(Intent intent, Instant deadline, MetaCallDeadline workflow) {
        if (!certificate.equals(intent.owner().coordinatorCertificate())) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
        workflow.limit(deadline);
        var request = original(route, intent, deadline);
        return new SourceMutationCall<Result>(channel, request, row -> checked(request, intent, row),
                Refused::new, new Unknown()).mutate(deadline, workflow);
    }
}
