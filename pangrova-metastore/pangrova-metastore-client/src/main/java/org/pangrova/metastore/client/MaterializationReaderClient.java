package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Scope;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsRequest;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Receipted query-bound generation holds, never a source-directory-only read grant. */
@Internal
public final class MaterializationReaderClient {
    private static final int MAX_FRAME = 64 * 1024;
    private static final int MAX_TEXT = 1024;
    private static final int MAX_IDENTIFIER = 256;
    private static final MethodDescriptor<ReadMaterializationPublicationsRequest, ReadMaterializationPublicationsResponse>
            READ = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadMaterializationPublicationsMethod(),
                    ReadMaterializationPublicationsResponse.parser(), MAX_FRAME);

    private final Channel channel;
    private final ReadRoute route;

    MaterializationReaderClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
    }

    /** The exact logical dependency of one original private writer. */
    public record DependencyWrite(Name downstream,String catalogIncarnation,UUID incarnation,String definitionSha256,
            long epoch,String originalSubjectSha256) {
        public DependencyWrite {
            Objects.requireNonNull(downstream);Objects.requireNonNull(incarnation);
            if(catalogIncarnation==null||catalogIncarnation.isBlank()||incarnation.equals(new UUID(0,0))||epoch<=0)throw invalid();
            digestBytes(definitionSha256);digestBytes(originalSubjectSha256);
        }
        private void writeFields(DataOutputStream out,String tenant)throws IOException{
            text(out,tenant,MAX_TEXT);text(out,downstream.catalog(),MAX_IDENTIFIER);text(out,downstream.schema(),MAX_IDENTIFIER);
            text(out,downstream.table(),MAX_IDENTIFIER);text(out,catalogIncarnation,MAX_IDENTIFIER);
            out.writeLong(incarnation.getMostSignificantBits());out.writeLong(incarnation.getLeastSignificantBits());
            out.write(digestBytes(definitionSha256));out.writeLong(epoch);
        }
        private String refreshSubject(Request original){
            var fields=SourceCatalogIntentCodec.encode(out->{out.write(original.originalBody());writeFields(out,original.scope().tenant());});
            return java.util.HexFormat.of().formatHex(hash(ascii("PANGROVA-META-MATERIALIZATION-DEPENDENCY-WRITE-V17\0"),fields));
        }
        public static DependencyWrite refresh(Request original,Name downstream,String catalogIncarnation,UUID incarnation,
                String definitionSha256,long epoch){
            if(original.dependency().isPresent()||epoch<=1)throw invalid();
            var proposed=new DependencyWrite(downstream,catalogIncarnation,incarnation,definitionSha256,epoch,definitionSha256);
            return new DependencyWrite(downstream,catalogIncarnation,incarnation,definitionSha256,epoch,proposed.refreshSubject(original));
        }
    }

    public record Request(DdlOwner owner, String acceptanceSha256, Scope scope, Name logical,Optional<DependencyWrite> dependency) {
        public Request {
            Objects.requireNonNull(owner);
            digestBytes(acceptanceSha256);
            Objects.requireNonNull(scope);
            Objects.requireNonNull(logical);Objects.requireNonNull(dependency);
            if(dependency.filter(value->value.downstream().equals(logical)).isPresent())throw invalid();
            if (logical.schema().equalsIgnoreCase("__pangrova_materializations")
                    || logical.table().toLowerCase(java.util.Locale.ROOT).startsWith("__pangrova_mat_")
                    || logical.table().toLowerCase(java.util.Locale.ROOT).startsWith("__pg_dt_")) {
                throw invalid();
            }
        }

        public Request(DdlOwner owner,String acceptanceSha256,Scope scope,Name logical){this(owner,acceptanceSha256,scope,logical,Optional.empty());}
        byte[] originalBody() {
            return SourceCatalogIntentCodec.encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptanceSha256));
                text(out, scope.tenant(), MAX_TEXT);
                text(out, scope.principal(), MAX_TEXT);
                out.writeLong(scope.authorizationRevision());
                out.writeLong(scope.minimumPublicationRevision());
                writeName(out);
            });
        }

        byte[] body(){
            var original=originalBody();
            if(dependency.isEmpty())return original;
            var exact=dependency.orElseThrow();
            if(exact.epoch()>1&&!exact.refreshSubject(this).equals(exact.originalSubjectSha256()))throw invalid();
            if(exact.epoch()==1){var digest=java.nio.ByteBuffer.wrap(hash(owner.anchor().executionId().getBytes(java.nio.charset.StandardCharsets.UTF_8),new byte[0]));
                if(!exact.incarnation().equals(new UUID(digest.getLong(),digest.getLong())))throw invalid();}
            return SourceCatalogIntentCodec.encode(out->{out.write(original);out.writeByte(0x78);exact.writeFields(out,scope.tenant());
                out.write(digestBytes(exact.originalSubjectSha256()));});
        }

        private void writeName(DataOutputStream out) throws IOException {
            text(out, scope.tenant(), MAX_TEXT);
            text(out, logical.catalog(), MAX_IDENTIFIER);
            text(out, logical.schema(), MAX_IDENTIFIER);
            text(out, logical.table(), MAX_IDENTIFIER);
        }

        public byte[] digest() {
            return hash(ascii("PANGROVA-META-MATERIALIZATION-READER-V17\0"), body());
        }

        byte[] operationId() {
            return hash(ascii("PANGROVA-META-MATERIALIZATION-READER-OP-V17\0"),
                    SourceCatalogIntentCodec.encode(out -> {
                        text(out, owner.anchor().executionId(), 128);
                        writeName(out);
                    }));
        }
    }

    public sealed interface Result permits Observation, Rejected, Unconfirmed {}
    public record Rejected(Reason reason) implements Result {}
    public record Unconfirmed() implements Result {}

    public sealed interface Selection permits Ordinary, Pending, Pinned {}
    public record Ordinary() implements Selection {}
    public record Pending() implements Selection {}
    public record Pinned(UUID incarnation, UUID generation, UUID tableUuid, long generationRevision,
            long catalogRevision, long nativeHeadRevision, long nativeSnapshot, String catalogIncarnation,
            String physicalTable, String nativeHeadSha256, String commitFingerprint, String metadataLocationSha256,
            ObjectRef metadata) implements Selection {}

    public record ProtectedLocation(String root, String metadataUri) {
        public ProtectedLocation {
            if (root.length() > 4096 || metadataUri.length() > 4096) throw invalid();
            var provider = StorageObjectScope.requireRemoteProvider(root);
            StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT), root + "/metadata", metadataUri);
        }
    }

    public record Observation(Request request, long pinRevision, Instant admittedAt, Instant pinExpiresAt,
            Instant observationExpiresAt, Selection selection, Optional<ProtectedLocation> protectedLocation) implements Result {
        public UUID pinId() {
            var id = java.nio.ByteBuffer.wrap(request.digest());
            return new UUID(id.getLong(), id.getLong());
        }
    }

    private sealed interface Mutation permits Committed, Refused, Unknown {}
    private record Committed(long revision) implements Mutation {}
    private record Refused(Reason reason) implements Mutation {}
    private record Unknown() implements Mutation {}

    /** A missing receipt cannot authorize re-submitting a new read hold or exposing a physical name. */
    public Result acquire(Request request, Instant deadline, MetaCallDeadline workflow) {
        var id = ByteString.copyFrom(request.operationId());
        var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_MATERIALIZATION_READER_VALUE,
                id, request.body(), deadline);
        var mutation = SourceAuthorityChecks.original(route, id, command.intentSha256(), deadline)
                .setMaterializationReader(command.envelope()).build();
        var result = new SourceMutationCall<Mutation>(channel, mutation, receipt -> {
            SourceAuthorityChecks.requireReceipt(mutation, receipt);
            if (!receipt.hasMaterializationReaderSha256()
                    || !receipt.getMaterializationReaderSha256().equals(ByteString.copyFrom(request.digest()))) {
                throw invalid();
            }
            return new Committed(receipt.getAppliedRevision());
        }, Refused::new, new Unknown()).mutate(deadline, workflow);
        if (result instanceof Refused rejected) return new Rejected(rejected.reason());
        if (!(result instanceof Committed confirmed)) return new Unconfirmed();
        var observed = read(request, deadline, workflow);
        if (observed instanceof Observation selected && selected.pinRevision() != confirmed.revision()) throw invalid();
        return observed;
    }

    /** Exact one-key lookup also rechecks Meta's original query and current authorization. */
    public Result read(Request request, Instant deadline, MetaCallDeadline workflow) {
        var scope = request.scope();
        workflow.limit(deadline);
        var rpc = ReadMaterializationPublicationsRequest.newBuilder().setRoute(route)
                .setTenant(scope.tenant()).setPrincipal(scope.principal())
                .setExpectedAuthorizationRevision(scope.authorizationRevision())
                .setMinimumPublicationRevision(scope.minimumPublicationRevision())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setReaderIntent(ByteString.copyFrom(request.body())).build();
        var response = MetaClient.unary(channel, READ, rpc, MAX_FRAME, workflow);
        if (response.hasUnavailable()) return new Rejected(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        if (!response.hasReader()) throw invalid();
        var found = response.getReader();
        var at = ReadObservationChecks.requireReadCut(route, found.getRoute(), found.getApplied(),
                found.getObservedAt(), deadline);
        var expires = ReadObservationChecks.requireExpiry(at, found.getObservationExpiresAt(), deadline,
                "Invalid materialization reader observation expiry");
        long revision = found.getPinRevision();
        if (revision <= scope.minimumPublicationRevision() || revision > found.getApplied().getIndex()) throw invalid();
        if (found.hasPhysicalRoot() != found.hasMetadataUri()) throw invalid();
        var location = found.hasPhysicalRoot()
                ? Optional.of(new ProtectedLocation(found.getPhysicalRoot(), found.getMetadataUri()))
                : Optional.<ProtectedLocation>empty();
        var observation = decode(request, revision, found.getCanonicalReaderObservation().toByteArray(),
                at, expires, location);
        workflow.limit(expires);
        return observation;
    }

    static Observation decode(Request request, long revision, byte[] body, Instant observed, Instant expires,
            Optional<ProtectedLocation> protectedLocation) {
        byte[] original = request.body();
        if (body.length > MAX_FRAME || revision <= request.scope().minimumPublicationRevision()) throw invalid();
        try (var in = new DataInputStream(new ByteArrayInputStream(body))) {
            if (!Arrays.equals(in.readNBytes(original.length), original)) throw invalid();
            Instant admitted = instant(in);
            Instant through = instant(in);
            if (admitted.isAfter(observed) || !admitted.isBefore(through) || through.isBefore(expires)
                    || through.isAfter(request.owner().anchor().expiresAt())) throw invalid();
            Selection selected = switch (in.readUnsignedByte()) {
                case 1 -> new Ordinary();
                case 2 -> new Pending();
                case 3 -> pinned(in, request);
                default -> throw invalid();
            };
            if (in.read() != -1 || (selected instanceof Pinned) != protectedLocation.isPresent()) throw invalid();
            if (selected instanceof Pinned generation) {
                var location = protectedLocation.orElseThrow();
                var metadata = generation.metadata().revision();
                if (!Sha256Digests.sha256Hex(location.metadataUri()).equals(generation.metadataLocationSha256())
                        || !metadata.matchesLocation(location.metadataUri(), metadata.sizeBytes())
                        || metadata.provider() != StorageObjectScope.requireRemoteProvider(location.root())) {
                    throw invalid();
                }
            }
            return new Observation(request, revision, admitted, through, expires, selected, protectedLocation);
        } catch (IOException | java.time.DateTimeException failure) {
            throw invalid();
        }
    }

    /** The Worker receives this row only through its independently selected original task proof. */
    public static Pinned decodeWorkerPin(byte[] row, ByteString originalIntent, long publicationRevision, Instant now) {
        if (row.length <= originalIntent.size() || row.length > 64 * 1024 || originalIntent.isEmpty()
                || publicationRevision < 0) throw invalid();
        try (var in = new DataInputStream(new ByteArrayInputStream(row))) {
            if (!Arrays.equals(in.readNBytes(originalIntent.size()), originalIntent.toByteArray())) throw invalid();
            Instant admitted = instant(in);
            Instant through = instant(in);
            if (admitted.isAfter(now) || !through.isAfter(now) || !through.isAfter(admitted) || in.readUnsignedByte() != 3) {
                throw invalid();
            }
            var pinned = pinned(in, publicationRevision);
            if (in.read() != -1) throw invalid();
            return pinned;
        } catch (IOException | java.time.DateTimeException failure) {
            throw invalid();
        }
    }

    static Pinned decodePhysicalGeneration(ByteString body,long publicationRevision) throws IOException {
        if (body.isEmpty() || body.size()>64*1024) throw invalid();
        try(var in=new DataInputStream(body.newInput())){
            var generation=pinned(in,publicationRevision);
            if(in.read()!=-1)throw invalid();
            return generation;
        }
    }

    private static Pinned pinned(DataInputStream in, Request request) throws IOException {
        return pinned(in, request.scope().minimumPublicationRevision());
    }

    private static Pinned pinned(DataInputStream in, long publicationRevision) throws IOException {
        UUID incarnation = uuid(in);
        UUID generation = uuid(in);
        UUID table = uuid(in);
        long generationRevision = positive(in.readLong());
        long catalogRevision = positive(in.readLong());
        long head = positive(in.readLong());
        long snapshot = positive(in.readLong());
        String catalogIncarnation = identifier(in);
        String physical = identifier(in);
        if (generationRevision > publicationRevision
                || !physical.matches("__pangrova_mat_[a-f0-9]{32}")) throw invalid();
        String headDigest = digest(in);
        String commit = digest(in);
        String locationDigest = digest(in);
        ObjectRef metadata = ImmutableRootRefCodec.readObject(in);
        return new Pinned(incarnation, generation, table, generationRevision, catalogRevision, head, snapshot,
                catalogIncarnation, physical, headDigest, commit, locationDigest, metadata);
    }

    private static long positive(long value) {
        if (value <= 0) throw invalid();
        return value;
    }

    private static UUID uuid(DataInputStream in) throws IOException {
        var id = new UUID(in.readLong(), in.readLong());
        if (id.equals(new UUID(0, 0))) throw invalid();
        return id;
    }

    private static Instant instant(DataInputStream in) throws IOException {
        long seconds = in.readLong();
        int nanos = in.readInt();
        if (nanos < 0 || nanos >= 1_000_000_000) throw invalid();
        return Instant.ofEpochSecond(seconds, nanos);
    }

    private static String digest(DataInputStream in) throws IOException {
        String value = HexFormat.of().formatHex(in.readNBytes(32));
        digestBytes(value);
        return value;
    }

    private static String identifier(DataInputStream in) throws IOException {
        int length = in.readUnsignedShort();
        if (length == 0 || length > MAX_IDENTIFIER) throw invalid();
        byte[] bytes = in.readNBytes(length);
        String value = new String(bytes, StandardCharsets.UTF_8);
        if (bytes.length != length || !Arrays.equals(bytes, value.getBytes(StandardCharsets.UTF_8))) throw invalid();
        return value;
    }

    private static RuntimeException invalid() {
        return SourceAuthorityChecks.invalid("Invalid materialization reader observation or receipt");
    }
}
