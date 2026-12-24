package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.EncodedIssuerIntent;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FrozenAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Issuer;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.SessionAction;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.ReadSourceQueryAdmissionRequest;
import org.pangrova.protocol.meta.v1.ReadSourceQueryAdmissionResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceQueryFreezeOperationIntent;
import org.pangrova.protocol.meta.v1.SourceSessionOperationIntent;
import org.pangrova.protocol.meta.v1.SourceSubjectOperationIntent;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** One selected original AuthenticationIssuer channel. No ordinary Coordinator identity fallback. */
@Internal
public final class SourceIssuerAuthorityClient {
    private static final ByteString SOURCE_SCOPE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final int MAX_FRAME = 16 * 1024;
    private static final int MAX_SESSION_REVISION = 4096;
    private static final int SUBJECT_DISCRIMINATOR = 24;
    private static final int SESSION_DISCRIMINATOR = 25;
    private static final int FREEZE_DISCRIMINATOR = 26;
    private static final MethodDescriptor<SourceAuthorityMutationRequest, SourceAuthorityMutationResponse> MUTATE =
            MetaWireCodec.strict(SourceAuthorityServiceGrpc.getMutateSourceAuthorityMethod(),
                    SourceAuthorityMutationResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadSourceQueryAdmissionRequest, ReadSourceQueryAdmissionResponse> READ =
            MetaWireCodec.strict(SourceAuthorityServiceGrpc.getReadSourceQueryAdmissionMethod(),
                    ReadSourceQueryAdmissionResponse.parser(), MAX_FRAME);
    private final Channel channel;
    private final ReadRoute route;

    SourceIssuerAuthorityClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = CurrentAnchorReplyCodec.encodeRoute(route);
        if (!SOURCE_SCOPE.equals(this.route.getScopeId())) throw new IllegalArgumentException("Wrong source scope");
    }

    /** Select this actual channel's current dedicated actor; no caller-supplied certificate. */
    public SourceAuthorityActorClient.VerifiedCurrentActor currentIssuerActor(Instant deadline,
            MetaCallDeadline workflow) {
        return SourceAuthorityActorClient.read(channel, route,
                RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER,
                deadline, workflow);
    }

    /** Bind the selected live proof to this exact issuer channel and original workflow. */
    public Issuer requireIssuerActor(SourceIssuerIntentCodec.Owner owner,
            SourceAuthorityActorClient.VerifiedCurrentActor selected,
            MetaCallDeadline workflow) {
        selected.require(channel, route,
                RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER,
                workflow);
        return new Issuer(owner, selected.certificate(), selected.enrollmentRevision());
    }

    public sealed interface SessionResult permits SessionCommitted, Rejected {}

    public sealed interface AdmissionResult permits VerifiedAdmission, HistoricalAdmission, Rejected {}

    public sealed interface SubjectResult permits SubjectCommitted, Rejected {}

    public record Rejected(SourceAuthorityUnavailable.Reason reason)
            implements SessionResult, AdmissionResult, SubjectResult {}

    public record SessionCommitted(UUID session, long revision, Instant expiresAt, List<Property> properties,
            boolean closed, SourceAuthorityMutationReceipt receipt) implements SessionResult {
        public SessionCommitted { properties = List.copyOf(properties); }
    }

    /** Exact historical committed receipt, intentionally not usable for a new subject. */
    public record HistoricalAdmission(FrozenAdmission admission, SourceAuthorityMutationReceipt receipt)
            implements AdmissionResult {}

    /** Exact original response from genuine selected Meta; not a local fabricated timestamp. */
    public static final class VerifiedAdmission implements AdmissionResult {
        private final FrozenAdmission admission;
        private final MetaCallDeadline originalWorkflow;

        private VerifiedAdmission(FrozenAdmission admission, MetaCallDeadline originalWorkflow) {
            this.admission = admission;
            this.originalWorkflow = originalWorkflow;
        }

        public FrozenAdmission admission() { return admission; }

        public void requireLive(MetaCallDeadline workflow) {
            if (workflow != originalWorkflow) throw new IllegalArgumentException("Changed original issuer workflow");
            workflow.limit(admission.expiresAt());
        }
    }

    public record SubjectCommitted(String attestationSha256, SourceAuthorityMutationReceipt receipt)
            implements SubjectResult {}

    /** Execute one exact accepted original SQL session mutation. */
    public SessionResult mutateSession(Issuer issuer, SessionAction action, Instant deadline,
            MetaCallDeadline workflow) {
        var request = request(SourceIssuerIntentCodec.session(issuer, action, deadline));
        var response = mutate(request, deadline, workflow);
        if (response.hasUnavailable()) return rejected(response.getUnavailable());
        var receipt = receipt(request, response);
        if (!receipt.hasSqlSession()) throw invalid("Wrong original session receipt");
        var value = receipt.getSqlSession();
        if (!value.hasRevision() || value.getRevision() < 0 || value.getRevision() > MAX_SESSION_REVISION
                || !value.hasExpiresAt() || !value.hasClosed()) throw invalid("Malformed original session outcome");
        UUID session = uuid(value.getSessionId());
        var properties = value.getPropertiesList().stream().map(p -> switch (p.getValueCase()) {
            case CATALOG -> new Property(PropertyName.CATALOG, p.getCatalog());
            case SCHEMA -> new Property(PropertyName.SCHEMA, p.getSchema());
            case TIMEZONE -> new Property(PropertyName.TIMEZONE, p.getTimezone());
            case LOCALE -> new Property(PropertyName.LOCALE, p.getLocale());
            default -> throw invalid("Unknown original session property");
        }).toList();
        SourceIssuerIntentCodec.propertiesCommitment(properties);
        if (action instanceof SourceIssuerIntentCodec.OpenSession open) {
            if (value.getRevision() != 0 || value.getClosed() || !properties.equals(open.properties())) {
                throw invalid("Wrong original session open outcome");
            }
        } else if (!session.equals(action.session())) {
            throw invalid("Changed original session identifier");
        } else if (action instanceof SourceIssuerIntentCodec.SetProperty set) {
            if (value.getClosed() || value.getRevision() != set.expectedRevision() + 1
                    || !properties.contains(set.property())) throw invalid("Wrong original assignment outcome");
        } else if (!value.getClosed()) {
            throw invalid("Wrong original close outcome");
        }
        return new SessionCommitted(session, value.getRevision(),
                CurrentAnchorReplyCodec.decodeInstant(value.getExpiresAt()), properties, value.getClosed(), receipt);
    }

    /** Freeze original current session admission using the exact server-committed admitted time and expiry. */
    public AdmissionResult freeze(FreezeQuery query, Instant deadline, MetaCallDeadline workflow) {
        var request = request(SourceIssuerIntentCodec.freeze(query, deadline));
        var response = mutate(request, deadline, workflow);
        if (response.hasUnavailable()) return rejected(response.getUnavailable());
        var receipt = receipt(request, response);
        var value = receipt.getQueryFrozen();
        if (!receipt.hasQueryFrozen() || !value.hasAdmittedAt() || !value.hasExpiresAt()) {
            throw invalid("Missing original committed query admission times");
        }
        var selected = admission(query, value.getAdmittedAt(), value.getExpiresAt(), value.getAdmissionSha256(),
                workflow);
        Instant now = Instant.now();
        if (selected.admission().admittedAt().isAfter(now)) throw invalid("Future original query admission");
        if (!now.isBefore(selected.admission().expiresAt())) {
            return new HistoricalAdmission(selected.admission(), receipt);
        }
        selected.requireLive(workflow);
        return selected;
    }

    /** Reopen the exact selected original live query admission, not an old session head or local cache. */
    public AdmissionResult readAdmission(FreezeQuery query, Instant originalDeadline, Instant statusDeadline,
            MetaCallDeadline workflow) {
        workflow.limit(statusDeadline);
        var response = unary(READ, ReadSourceQueryAdmissionRequest.newBuilder()
                .setOriginal(request(SourceIssuerIntentCodec.freeze(query, originalDeadline)))
                .setStatusDeadline(instant(statusDeadline)).build(), workflow);
        if (response.hasUnavailable()) return rejected(response.getUnavailable());
        if (!response.hasObservation()) throw invalid("Missing selected original query admission");
        var value = response.getObservation();
        if (!value.hasObservedAt() || !value.hasAdmittedAt() || !value.hasExpiresAt()
                || !value.hasSessionRevision()) throw invalid("Missing original query admission identity");
        Instant observed = SourceAuthorityChecks.requireCut(route, value.getRoute(), value.getApplied(),
                value.hasCellRevision(), value.getCellRevision(), value.getObservedAt(), statusDeadline);
        if (!value.getTenant().equals(query.issuer().owner().tenant())
                || !value.getPrincipal().equals(query.issuer().owner().principal())
                || !value.getQueryOperationId().equals(ByteString.copyFromUtf8(query.query()))
                || !uuid(value.getSessionId()).equals(query.session()) || value.getSessionRevision() != query.revision()
                || !SourceAuthorityChecks.digestMatches(query.rawRequestSha256(), value.getRawRequestFingerprint())
                || !SourceAuthorityChecks.digestMatches(SourceIssuerIntentCodec.scopedRequestCommitment(query),
                    value.getScopedRequestFingerprint())
                || !SourceAuthorityChecks.digestMatches(SourceIssuerIntentCodec.propertiesCommitment(
                    query.effectiveProperties()), value.getEffectivePropertiesSha256())) {
            throw invalid("Changed original query admission");
        }
        var selected = admission(query, value.getAdmittedAt(), value.getExpiresAt(), value.getAdmissionSha256(),
                workflow);
        if (observed.isBefore(selected.admission().admittedAt())
                || !observed.isBefore(selected.admission().expiresAt())) {
            throw invalid("Original selected query is not live");
        }
        selected.requireLive(workflow);
        return selected;
    }

    /** The actual original private authentication proof is verified by the configured issuer before calling. */
    public SubjectResult issueSubject(Issuer issuer, VerifiedAdmission selected, Instant authenticatedAt,
            Instant subjectExpiresAt, String statementSha256, Instant deadline, MetaCallDeadline workflow) {
        selected.requireLive(workflow);
        var original = selected.admission();
        var request = request(SourceIssuerIntentCodec.subject(issuer, original, authenticatedAt, subjectExpiresAt,
                statementSha256, deadline));
        var response = mutate(request, deadline, workflow);
        if (response.hasUnavailable()) return rejected(response.getUnavailable());
        var receipt = receipt(request, response);
        String expected = SourceIssuerIntentCodec.subjectCommitment(issuer, original, authenticatedAt,
                subjectExpiresAt,
                statementSha256);
        if (!receipt.hasSubjectAttested()
                || !SourceAuthorityChecks.digestMatches(expected,
                    receipt.getSubjectAttested().getAttestationSha256())) {
            throw invalid("Changed original foreground subject");
        }
        return new SubjectCommitted(expected, receipt);
    }

    private static VerifiedAdmission admission(FreezeQuery query, AnchorInstant admittedAt, AnchorInstant expiresAt,
            ByteString sha256, MetaCallDeadline workflow) {
        try {
            return new VerifiedAdmission(new FrozenAdmission(query, CurrentAnchorReplyCodec.decodeInstant(admittedAt),
                    CurrentAnchorReplyCodec.decodeInstant(expiresAt), SourceAuthorityChecks.digest(sha256)), workflow);
        } catch (IllegalArgumentException malformed) {
            throw invalid("Invalid exact original committed query admission");
        }
    }

    private SourceAuthorityMutationRequest request(EncodedIssuerIntent original) {
        var request = SourceAuthorityMutationRequest.newBuilder().setRoute(route).setOperationId(original.operationId())
                .setIntentSha256(original.intentSha256()).setAbsoluteDeadline(instant(original.originalDeadline()));
        switch (original.discriminator()) {
            case SUBJECT_DISCRIMINATOR -> request.setSubject(SourceSubjectOperationIntent.newBuilder()
                    .setCanonicalOriginalBody(original.canonicalOriginalBody()));
            case SESSION_DISCRIMINATOR -> request.setSession(SourceSessionOperationIntent.newBuilder()
                    .setCanonicalOriginalBody(original.canonicalOriginalBody()));
            case FREEZE_DISCRIMINATOR -> request.setFreezeQuery(SourceQueryFreezeOperationIntent.newBuilder()
                    .setCanonicalOriginalBody(original.canonicalOriginalBody()));
            default -> throw new IllegalArgumentException("Unsupported source issuer discriminator");
        }
        return request.build();
    }

    private SourceAuthorityMutationResponse mutate(SourceAuthorityMutationRequest request, Instant deadline,
            MetaCallDeadline workflow) {
        workflow.limit(deadline);
        return unary(MUTATE, request, workflow);
    }

    private static SourceAuthorityMutationReceipt receipt(SourceAuthorityMutationRequest request,
            SourceAuthorityMutationResponse response) {
        if (!response.hasReceipt()) throw invalid("Issuer operation cannot return an external I/O entry");
        var receipt = response.getReceipt();
        SourceAuthorityChecks.requireReceipt(request, receipt);
        return receipt;
    }

    private static Rejected rejected(SourceAuthorityUnavailable unavailable) {
        var reason = unavailable.getReason();
        if (reason == SourceAuthorityUnavailable.Reason.REASON_UNSPECIFIED
                || reason == SourceAuthorityUnavailable.Reason.UNRECOGNIZED) throw invalid("Unknown source rejection");
        return new Rejected(reason);
    }

    private <Q extends Message, S extends Message> S unary(MethodDescriptor<Q, S> method, Q request,
            MetaCallDeadline workflow) {
        if (request.getSerializedSize() > MAX_FRAME) throw new IllegalArgumentException("Source issuer frame bound");
        var response = ClientCalls.blockingUnaryCall(channel, method, CallOptions.DEFAULT
                .withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS), request);
        workflow.requireLive();
        return response;
    }

    private static UUID uuid(ByteString bytes) {
        if (bytes.size() != 16) throw invalid("Invalid exact source session UUID");
        var input = ByteBuffer.wrap(bytes.toByteArray());
        var uuid = new UUID(input.getLong(), input.getLong());
        if (uuid.getMostSignificantBits() == 0 && uuid.getLeastSignificantBits() == 0) {
            throw invalid("Zero source session UUID");
        }
        return uuid;
    }

    private static AnchorInstant instant(Instant value) {
        return AnchorInstant.newBuilder().setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }
}
