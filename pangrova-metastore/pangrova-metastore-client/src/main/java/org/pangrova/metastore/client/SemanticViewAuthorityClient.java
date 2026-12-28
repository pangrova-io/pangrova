package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadSemanticViewRequest;
import org.pangrova.protocol.meta.v1.ReadSemanticViewResponse;
import org.pangrova.protocol.meta.v1.SemanticPublicationObservation;
import org.pangrova.protocol.meta.v1.SemanticPublicationQuery;
import org.pangrova.protocol.meta.v1.SemanticSourceTable;
import org.pangrova.protocol.meta.v1.SemanticStatusObservation;
import org.pangrova.protocol.meta.v1.SemanticStatusQuery;
import org.pangrova.protocol.meta.v1.SemanticStatuses;
import org.pangrova.protocol.meta.v1.SemanticVersionObservation;
import org.pangrova.protocol.meta.v1.SemanticVersionQuery;
import org.pangrova.protocol.meta.v1.SemanticViewObservation;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** One current source read per Semantic View query under the original statement authorization. */
@Internal
public final class SemanticViewAuthorityClient {
    private static final int MAX_REQUEST = 16 * 1024;
    private static final int MAX_RESPONSE = 4 * 1024 * 1024;
    private static final int MAX_DEFINITION = 1024 * 1024;
    private static final int MAX_CELL = 64 * 1024;
    private static final int MAX_SOURCES = MAX_CELL / 12;
    private static final int MAX_ROWS = 10_000;
    private static final int MAX_NAME = 255;
    private static final int MAX_PRINCIPAL = 512;
    private static final int MAX_DIAGNOSTIC = 2048;
    private static final int NEXT_LINE = 0x85;
    private static final int NANOS_PER_MICRO = 1000;
    private static final ByteString SOURCE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final MethodDescriptor<ReadSemanticViewRequest, ReadSemanticViewResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadSemanticViewMethod(),
                    ReadSemanticViewResponse.parser(), MAX_RESPONSE);
    private static final Comparator<String> UTF8 = (a, b) -> Arrays.compareUnsigned(
            a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    public static final Comparator<Source> DEPENDENCIES = Comparator.comparing(Source::catalog, UTF8)
            .thenComparing(Source::schema, UTF8).thenComparing(Source::table, UTF8);

    private final Channel channel;
    private final ReadRoute route;

    SemanticViewAuthorityClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        if (!SOURCE.equals(this.route.getScopeId())) throw invalid("source route");
    }

    public record Scope(String tenant, String principal, String catalog, String schema, long authorizationRevision) {
        public Scope {
            identifier(tenant);
            text(principal, MAX_PRINCIPAL);
            identifier(catalog);
            identifier(schema);
            positive(authorizationRevision);
        }
    }

    public sealed interface ReadResult permits Observation, Unavailable {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason) implements ReadResult {}

    /** Every value access checks the original narrowed monotonic and wall-clock budget. */
    public static final class Observation implements ReadResult {
        private final Value value;
        private final Instant expiresAt;
        private final MetaCallDeadline workflow;

        private Observation(Value value, Instant expiresAt, MetaCallDeadline workflow) {
            this.value = value;
            this.expiresAt = expiresAt;
            this.workflow = workflow;
        }

        public Value value() {
            workflow.requireLive();
            return value;
        }

        public Instant expiresAt() { return expiresAt; }
    }

    public sealed interface Value permits Version, Publication, Statuses, Absent, TooMany {}

    public record Absent() implements Value {}

    public record TooMany() implements Value {}

    public record Source(String catalog, String schema, String table) {
        private Source(SemanticSourceTable source) {
            this(source.getCatalog(), source.getSchema(), source.getTable());
        }

        public Source {
            identifier(catalog);
            identifier(schema);
            identifier(table);
        }
    }

    public record Version(String view, long version, String ownerPrincipal, Instant createdAt,
            ExactObjectRevision definition, String contentSha256, List<Source> sources,
            boolean validated, Optional<String> diagnostic) implements Value {
        public Version {
            sources = List.copyOf(sources);
        }
    }

    public record Publication(String view, long activeVersion, long epoch, String publisherPrincipal,
            Instant publishedAt) implements Value {}

    public record StatusRow(String view, long version, String ownerPrincipal, boolean validated,
            Instant createdAt, OptionalLong activeVersion, long publicationEpoch) {}

    public record Statuses(List<StatusRow> rows) implements Value {
        public Statuses {
            rows = List.copyOf(rows);
        }
    }

    /** Look up one immutable version for an explicit CREATE or PUBLISH check. */
    public ReadResult version(Scope scope, String view, long version, SemanticVersionQuery.Purpose purpose,
            Instant deadline, MetaCallDeadline workflow) {
        identifier(view);
        positive(version);
        if (purpose != SemanticVersionQuery.Purpose.CREATE && purpose != SemanticVersionQuery.Purpose.PUBLISH) {
            throw invalid("version purpose");
        }
        return read(request(scope, deadline).setVersion(SemanticVersionQuery.newBuilder()
                .setView(view).setVersion(version).setPurpose(purpose)).build(), deadline, workflow);
    }

    /** Read the current publication pointer or explicit absence. */
    public ReadResult publication(Scope scope, String view, Instant deadline, MetaCallDeadline workflow) {
        identifier(view);
        return read(request(scope, deadline).setPublication(SemanticPublicationQuery.newBuilder()
                .setView(view)).build(), deadline, workflow);
    }

    /** Read the entire bounded status set. An overflow is distinct from an empty schema. */
    public ReadResult statuses(Scope scope, int limit, Instant deadline, MetaCallDeadline workflow) {
        if (limit <= 0 || limit > MAX_ROWS) throw invalid("status limit");
        return read(request(scope, deadline).setStatuses(SemanticStatusQuery.newBuilder()
                .setLimit(limit)).build(), deadline, workflow);
    }

    private ReadSemanticViewRequest.Builder request(Scope scope, Instant deadline) {
        return ReadSemanticViewRequest.newBuilder().setRoute(route)
                .setTenant(scope.tenant()).setPrincipal(scope.principal()).setCatalog(scope.catalog())
                .setSchema(scope.schema()).setExpectedAuthorizationRevision(scope.authorizationRevision())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
    }

    private ReadResult read(ReadSemanticViewRequest request, Instant deadline, MetaCallDeadline workflow) {
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, READ, request, MAX_REQUEST, workflow);
        if (response.hasUnavailable()) {
            return new Unavailable(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var observed = response.getObservation();
        if (!response.hasObservation() || !observed.getTenant().equals(request.getTenant())
                || !observed.getPrincipal().equals(request.getPrincipal())
                || !observed.getCatalog().equals(request.getCatalog())
                || !observed.getSchema().equals(request.getSchema())
                || observed.getAuthorizationRevision() != request.getExpectedAuthorizationRevision()) {
            throw SourceAuthorityChecks.invalid("Semantic View read scope mismatch");
        }
        var at = ReadObservationChecks.requireReadCut(route, observed.getRoute(), observed.getApplied(),
                observed.getObservedAt(), deadline);
        var expires = ReadObservationChecks.requireExpiry(at, observed.getObservationExpiresAt(), deadline,
                "Invalid Semantic View observation expiry");
        try {
            var value = decode(request, observed, at);
            workflow.limit(expires);
            return new Observation(value, expires, workflow);
        } catch (IOException | IllegalArgumentException malformed) {
            throw Status.DATA_LOSS.withDescription("Malformed Semantic View read")
                    .withCause(malformed).asRuntimeException();
        }
    }

    private static Value decode(ReadSemanticViewRequest request, SemanticViewObservation observed, Instant at)
            throws IOException {
        if (request.hasStatuses()) {
            if (observed.hasTooMany()) return new TooMany();
            if (!observed.hasStatuses()) throw invalid("status response");
            return statuses(observed.getStatuses(), request.getStatuses().getLimit(), at);
        }
        if (observed.hasAbsent()) return new Absent();
        if (request.hasPublication() && observed.hasPublication()) {
            return publication(request.getPublication(), observed.getPublication(), at);
        }
        if (request.hasVersion() && observed.hasVersion()) {
            return version(request.getVersion(), observed.getVersion(), at);
        }
        throw invalid("query response");
    }

    private static Publication publication(SemanticPublicationQuery query, SemanticPublicationObservation row,
            Instant at) {
        if (!row.getView().equals(query.getView())) throw invalid("publication view");
        positive(row.getActiveVersion());
        positive(row.getEpoch());
        text(row.getPublisherPrincipal(), MAX_PRINCIPAL);
        return new Publication(row.getView(), row.getActiveVersion(), row.getEpoch(), row.getPublisherPrincipal(),
                stamp(row.getPublishedAt(), at));
    }

    private static Version version(SemanticVersionQuery query, SemanticVersionObservation row, Instant at)
            throws IOException {
        if (!row.getView().equals(query.getView()) || row.getVersion() != query.getVersion()
                || !row.hasValidated() || row.hasDiagnostic() == row.getValidated()
                || row.getSourcesCount() == 0 || row.getSourcesCount() > MAX_SOURCES
                || row.getSerializedSize() > MAX_CELL) throw invalid("version record");
        text(row.getOwnerPrincipal(), MAX_PRINCIPAL);
        if (row.hasDiagnostic()) diagnostic(row.getDiagnostic());
        var ref = ImmutableRootRefCodec.decodeObject(row.getCanonicalDefinitionRef().toByteArray(), MAX_DEFINITION);
        SourceAuthorityChecks.requireNonzeroDigest(java.util.HexFormat.of().parseHex(ref.revision().scopeSha256()),
                "definition scope");
        SourceAuthorityChecks.requireNonzeroDigest(row.getDefinitionSha256().toByteArray(), "definition SHA-256");
        if (!SourceAuthorityChecks.digestMatches(ref.contentSha256(), row.getDefinitionSha256())) {
            throw invalid("definition reference digest");
        }
        var sources = new ArrayList<Source>(row.getSourcesCount());
        Source previous = null;
        for (var table : row.getSourcesList()) {
            var source = new Source(table);
            if (previous != null && DEPENDENCIES.compare(previous, source) >= 0) throw invalid("source order");
            sources.add(source);
            previous = source;
        }
        return new Version(row.getView(), row.getVersion(), row.getOwnerPrincipal(), stamp(row.getCreatedAt(), at),
                ref.revision(), ref.contentSha256(), sources, row.getValidated(),
                row.hasDiagnostic() ? Optional.of(row.getDiagnostic()) : Optional.empty());
    }

    private static StatusRow status(SemanticStatusObservation row, Instant at) {
        identifier(row.getView());
        positive(row.getVersion());
        text(row.getOwnerPrincipal(), MAX_PRINCIPAL);
        if (!row.hasValidated()) throw invalid("validation state");
        if (row.hasActiveVersion()) {
            positive(row.getActiveVersion());
            positive(row.getPublicationEpoch());
        } else if (row.getPublicationEpoch() != 0) {
            throw invalid("unpublished epoch");
        }
        return new StatusRow(row.getView(), row.getVersion(), row.getOwnerPrincipal(), row.getValidated(),
                stamp(row.getCreatedAt(), at), row.hasActiveVersion() ? OptionalLong.of(row.getActiveVersion())
                        : OptionalLong.empty(), row.getPublicationEpoch());
    }

    private static Statuses statuses(SemanticStatuses statuses, int limit, Instant at) {
        if (statuses.getRowsCount() > limit) throw invalid("status count");
        var rows = new ArrayList<StatusRow>(statuses.getRowsCount());
        StatusRow previous = null;
        boolean foundActive = false;
        for (var row : statuses.getRowsList()) {
            var current = status(row, at);
            if (previous != null && previous.view().equals(current.view())) {
                if (previous.version() <= current.version() || !previous.activeVersion().equals(current.activeVersion())
                        || previous.publicationEpoch() != current.publicationEpoch()) throw invalid("version order");
            } else {
                if (previous != null && (UTF8.compare(previous.view(), current.view()) >= 0 || !foundActive)) {
                    throw invalid("view order or missing active version");
                }
                foundActive = current.activeVersion().isEmpty();
            }
            if (current.version() == row.getActiveVersion()) {
                if (!current.validated()) throw invalid("unvalidated publication");
                foundActive = true;
            }
            rows.add(current);
            previous = current;
        }
        if (previous != null && !foundActive) throw invalid("missing active version");
        return new Statuses(rows);
    }

    private static Instant stamp(AnchorInstant value, Instant observed) {
        var at = ReadObservationChecks.requireInstant(value, "Invalid Semantic View timestamp");
        if (at.getNano() % NANOS_PER_MICRO != 0 || at.isAfter(observed)) throw invalid("timestamp");
        return at;
    }

    private static void positive(long value) {
        if (value <= 0) throw invalid("positive number");
    }

    private static void diagnostic(String message) {
        text(message, MAX_DIAGNOSTIC);
        if (message.codePoints().allMatch(c -> Character.isWhitespace(c) || Character.isSpaceChar(c)
                || c == NEXT_LINE)) {
            throw invalid("empty diagnostic");
        }
    }

    static void identifier(String value) {
        text(value, MAX_NAME);
        if ("*".equals(value)) throw invalid("wildcard");
    }

    private static void text(String value, int limit) {
        if (value == null || value.isBlank() || value.length() > limit || value.indexOf('\0') >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) throw invalid("text");
    }

    private static IllegalArgumentException invalid(String field) {
        return new IllegalArgumentException("Invalid Semantic View " + field);
    }
}
