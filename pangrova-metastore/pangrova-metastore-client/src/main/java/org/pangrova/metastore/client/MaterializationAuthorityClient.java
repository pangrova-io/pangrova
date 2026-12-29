package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.MaterializationDirectory;
import org.pangrova.protocol.meta.v1.MaterializationHead;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsRequest;
import org.pangrova.protocol.meta.v1.ReadMaterializationPublicationsResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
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

    MaterializationAuthorityClient(Channel channel, MetaRoute route, String leaf) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        if (!SOURCE.equals(this.route.getScopeId())) throw invalid();
        seeds = new MaterializationSeedClient(channel, route, leaf);
    }

    /** Private metadata staging on the same admitted Coordinator channel. */
    public MaterializationSeedClient seeds() {
        return seeds;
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

    public record Source(Name name, String catalogIncarnation, UUID tableUuid) {}

    public record Head(Name name, String catalogIncarnation, UUID generation, long definitionRevision,
            boolean suspended, Instant publishedAt, ExactObjectRevision publication, String contentSha256,
            List<Source> sources) {
        public Head {
            sources = List.copyOf(sources);
        }
    }

    public record ActiveGeneration(UUID id, long revision, Instant publishedAt) {}

    /** The same declaration continues to own its name after publication. */
    public record Declaration(Name name, String catalogIncarnation, long catalogRevision, UUID incarnation,
            long epoch, boolean suspended, boolean dynamicTable, Instant created, Instant updated,
            ExactObjectRevision original, String digest, List<Source> sources, Optional<ActiveGeneration> active) {
        public Declaration {
            sources = List.copyOf(sources);
        }
    }

    public sealed interface Result permits Observation, Unavailable {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason) implements Result {}

    /** Reading the directory after the original authority deadline is forbidden. */
    public static final class Observation implements Result {
        private final long revision;
        private final List<Declaration> declarations;
        private final List<Head> heads;
        private final MetaCallDeadline workflow;

        private Observation(long revision, List<Head> heads, List<Declaration> declarations,
                MetaCallDeadline workflow) {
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
    public Result publications(Scope scope, Instant deadline, MetaCallDeadline workflow) {
        workflow.limit(deadline);
        var request = ReadMaterializationPublicationsRequest.newBuilder().setRoute(route)
                .setTenant(scope.tenant()).setPrincipal(scope.principal())
                .setExpectedAuthorizationRevision(scope.authorizationRevision())
                .setMinimumPublicationRevision(scope.minimumPublicationRevision())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var response = MetaClient.unary(channel, READ, request, REQUEST_BYTES, workflow);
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
            workflow.limit(expires);
            return new Observation(observed.getPublicationRevision(), heads,
                    declarations(observed, at, heads), workflow);
        } catch (IOException | IllegalArgumentException malformed) {
            throw Status.DATA_LOSS.withDescription("Malformed publication directory")
                    .withCause(malformed).asRuntimeException();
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
            var id = uuid(source.getTableUuid());
            if (!ids.add(id)) throw invalid();
            sources.add(new Source(table, source.getCatalogIncarnation(), id));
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
                || publishedAt.isBefore(created) || publishedAt.isAfter(updated)) throw invalid();
        return Optional.of(new ActiveGeneration(generation, active.getRevision(), publishedAt));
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
            result.add(new Declaration(name, row.getCatalogIncarnation(), row.getCatalogRevision(), id,
                    row.getEpoch(), row.getSuspended(), row.getDynamicTable(), created, updated, ref.revision(),
                    ref.contentSha256(), sources(row.getSourcesList()), activeGeneration));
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
