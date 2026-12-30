package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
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
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Ordinary;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.ScheduledQuality;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Session;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.SessionAction;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.ReadSourceQueryAdmissionRequest;
import org.pangrova.protocol.meta.v1.ReadSourceQueryAdmissionResponse;
import org.pangrova.protocol.meta.v1.ReadSourceSqlSessionRequest;
import org.pangrova.protocol.meta.v1.ReadSourceSqlSessionResponse;
import org.pangrova.protocol.meta.v1.SourceQueryAdmissionObservation;
import org.pangrova.protocol.meta.v1.SourceQueryOrigin;
import org.pangrova.protocol.meta.v1.SourceSqlSessionActiveHead;
import org.pangrova.protocol.meta.v1.SourceSqlSessionClosedHead;
import org.pangrova.protocol.meta.v1.SourceSqlSessionAssignmentReceipt;
import org.pangrova.protocol.meta.v1.SourceSqlSessionObservation;
import org.pangrova.protocol.meta.v1.SourceSqlSessionOpenReceipt;
import org.pangrova.protocol.meta.v1.SourceSqlSessionRejection;
import org.pangrova.protocol.meta.v1.SourceSqlProperty;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.Duration;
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
    private static final MethodDescriptor<SourceAuthorityMutationRequest, SourceAuthorityMutationResponse> MUTATE =
            SourceAuthorityChecks.mutationMethod(MAX_FRAME);
    private static final MethodDescriptor<ReadSourceQueryAdmissionRequest, ReadSourceQueryAdmissionResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadSourceQueryAdmissionMethod(),
                    ReadSourceQueryAdmissionResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadSourceSqlSessionRequest, ReadSourceSqlSessionResponse> SESSION_READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadSourceSqlSessionMethod(),
                    ReadSourceSqlSessionResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ResolveSourceAuthorityRequest,
            ResolveSourceAuthorityResponse> RESOLVE_SUBJECT =
            SourceAuthorityChecks.resolutionMethod(MAX_FRAME);

    private final Channel channel;
    private final ReadRoute route;

    SourceIssuerAuthorityClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        if (!SOURCE_SCOPE.equals(this.route.getScopeId())) throw new IllegalArgumentException("Wrong source scope");
    }

    /** The journal must use the same issuer certificate and source cut as its current role proof. */
    ReadRoute sourceRoute(Channel expected) {
        if (channel != expected) throw new IllegalArgumentException("Different authentication issuer channel");
        return route;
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

    public sealed interface SessionReadResult permits VerifiedSessionRead, Rejected, SessionConditionRejected {}

    /** Exact positive owner-qualified original SQL condition, not an inferred transport reason. */
    public record SessionConditionRejected(SourceSqlSessionRejection reason) implements SessionReadResult {}

    public sealed interface AdmissionResult permits VerifiedAdmission, HistoricalAdmission, Rejected {}

    public sealed interface SubjectResult permits SubjectCommitted, Rejected {}

    public record Rejected(SourceAuthorityUnavailable.Reason reason)
            implements SessionResult, AdmissionResult, SubjectResult, SessionReadResult {}

    public record SessionCommitted(UUID session, long revision, Instant expiresAt, List<Property> properties,
            boolean closed, SourceAuthorityMutationReceipt receipt) implements SessionResult {
        public SessionCommitted {
            properties = List.copyOf(properties);
            receipt = MetaWireCodec.snapshot(receipt, SourceAuthorityMutationReceipt.parser());
        }

        @Override public SourceAuthorityMutationReceipt receipt() { return receipt.toBuilder().build(); }
    }

    /** Exact historical committed receipt, intentionally not usable for a new subject. */
    public record HistoricalAdmission(FrozenAdmission admission, SourceAuthorityMutationReceipt receipt)
            implements AdmissionResult {
        public HistoricalAdmission {
            receipt = MetaWireCodec.snapshot(receipt, SourceAuthorityMutationReceipt.parser());
        }

        @Override public SourceAuthorityMutationReceipt receipt() { return receipt.toBuilder().build(); }
    }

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
            implements SubjectResult {
        public SubjectCommitted {
            receipt = MetaWireCodec.snapshot(receipt, SourceAuthorityMutationReceipt.parser());
        }

        @Override public SourceAuthorityMutationReceipt receipt() { return receipt.toBuilder().build(); }
    }

    /** Execute one exact accepted original SQL session mutation. */
    public SessionResult mutateSession(Issuer issuer, SessionAction action, Instant deadline,
            MetaCallDeadline workflow) {
        var request = request(SourceIssuerIntentCodec.session(issuer, action, deadline));
        var response = mutate(request, deadline, workflow);
        if (response.hasUnavailable()) {
            var reason = response.getUnavailable().getReason();
            if (action instanceof SourceIssuerIntentCodec.OpenSession
                    && reason == SourceAuthorityUnavailable.Reason.SQL_SESSION_ACTIVE_QUOTA) {
                return new Rejected(reason);
            }
            return rejected(response.getUnavailable());
        }
        var receipt = receipt(request, response);
        if (!receipt.hasSqlSession()) throw invalid("Wrong original session receipt");
        var value = receipt.getSqlSession();
        if (!value.hasRevision() || value.getRevision() < 0 || value.getRevision() > MAX_SESSION_REVISION
                || !value.hasExpiresAt() || !value.hasClosed()) throw invalid("Malformed original session outcome");
        UUID session = uuid(value.getSessionId());
        var properties = properties(value.getPropertiesList());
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
                ReadObservationChecks.requireInstant(value.getExpiresAt(), "Invalid original session expiry"),
                properties, value.getClosed(), receipt);
    }

    /** Exact selected session value; neither current head nor old receipt admits a query by itself. */
    public static final class VerifiedSessionRead implements SessionReadResult {
        private final SourceIssuerIntentCodec.Owner owner;
        private final UUID session;
        private final long revision;
        private final List<Property> properties;
        private final Property assignedProperty;
        private final Instant expiresAt;
        private final MetaCallDeadline workflow;
        private final ReadSourceSqlSessionRequest.PurposeCase purpose;
        private final ReadObservationChecks.ProofExpiry cutExpiry;

        private VerifiedSessionRead(SourceIssuerIntentCodec.Owner owner, UUID session, long revision,
                List<Property> properties, Property assignedProperty, Instant expiresAt, MetaCallDeadline workflow,
                ReadSourceSqlSessionRequest.PurposeCase purpose,
                ReadObservationChecks.ProofExpiry cutExpiry) {
            this.owner = owner;
            this.session = session;
            this.revision = revision;
            this.properties = List.copyOf(properties);
            this.assignedProperty = assignedProperty;
            this.expiresAt = expiresAt;
            this.workflow = workflow;
            this.purpose = purpose;
            this.cutExpiry = cutExpiry;
        }

        public SourceIssuerIntentCodec.Owner owner() { return owner; }
        public UUID session() { return session; }
        public long revision() { return revision; }
        public List<Property> properties() { return properties; }
        public Instant expiresAt() { return expiresAt; }

        /** Consume only the original live head observation. */
        public void requireActiveHead(MetaCallDeadline expected) {
            if (purpose != ReadSourceSqlSessionRequest.PurposeCase.ACTIVE_HEAD) {
                throw invalid("Historical receipt is not an active session head");
            }
            requireLive(expected);
        }

        /** Verify that the closed head is still observable in its original owner-bound workflow. */
        public void requireClosedHead(MetaCallDeadline expected) {
            if (purpose != ReadSourceSqlSessionRequest.PurposeCase.CLOSED_HEAD) {
                throw invalid("Expected a closed session head");
            }
            requireLive(expected);
        }

        /** Consume only the original retained assignment observation. */
        public void requireAssignmentReceipt(MetaCallDeadline expected) {
            if (purpose != ReadSourceSqlSessionRequest.PurposeCase.ASSIGNMENT_RECEIPT) {
                throw invalid("Selected read is not an original assignment receipt");
            }
            requireLive(expected);
        }

        /** Return the original SET key and value even when the assignment left the revision's values unchanged. */
        public Property assignedProperty(MetaCallDeadline expected) {
            requireAssignmentReceipt(expected);
            return assignedProperty;
        }

        /** Consume only the exact original keyed OPEN receipt. */
        public void requireOpenReceipt(MetaCallDeadline expected) {
            if (purpose != ReadSourceSqlSessionRequest.PurposeCase.OPEN_RECEIPT) {
                throw invalid("Selected read is not an original keyed OPEN receipt");
            }
            requireLive(expected);
        }

        private void requireLive(MetaCallDeadline expected) {
            if (workflow != expected || !cutExpiry.live(Instant.now(), System.nanoTime())) {
                throw invalid("Expired original selected SQL session observation");
            }
            workflow.requireLive();
        }
    }

    /** Reads one exact currently active original head, not a generic owner-only repository. */
    public SessionReadResult readActiveHead(SourceIssuerIntentCodec.Owner owner, UUID session,
            SourceAuthorityActorClient.VerifiedCurrentActor actor, Instant deadline, MetaCallDeadline workflow) {
        return readSession(owner, session, actor, deadline, workflow,
                ReadSourceSqlSessionRequest.newBuilder()
                        .setActiveHead(SourceSqlSessionActiveHead.getDefaultInstance()));
    }

    /** Confirm the committed close with a fresh owner and issuer check. */
    public SessionReadResult readClosedHead(SourceIssuerIntentCodec.Owner owner, UUID session,
            SourceAuthorityActorClient.VerifiedCurrentActor actor, Instant deadline, MetaCallDeadline workflow) {
        return readSession(owner, session, actor, deadline, workflow,
                ReadSourceSqlSessionRequest.newBuilder()
                        .setClosedHead(SourceSqlSessionClosedHead.getDefaultInstance()));
    }

    /** Reads one exact accepted SET receipt in its original replay horizon; no new assignment authority. */
    public SessionReadResult readAssignmentReceipt(SourceIssuerIntentCodec.Owner owner, UUID session,
            String operation, SourceAuthorityActorClient.VerifiedCurrentActor actor, Instant deadline,
            MetaCallDeadline workflow) {
        return readSession(owner, session, actor, deadline, workflow, ReadSourceSqlSessionRequest.newBuilder()
                .setAssignmentReceipt(SourceSqlSessionAssignmentReceipt.newBuilder()
                        .setOriginalOperationId(SourceIssuerIntentCodec.assignmentOperationId(operation))));
    }

    /** Exact original keyed OPEN receipt, with server-issued session identity and no candidate UUID. */
    public SessionReadResult readOpenReceipt(SourceIssuerIntentCodec.Owner owner, String originalKeySha256,
            long lifetimeMillis, List<Property> originalProperties,
            SourceAuthorityActorClient.VerifiedCurrentActor actor, Instant deadline, MetaCallDeadline workflow) {
        SourceIssuerIntentCodec.requireOpenRequest(originalKeySha256, lifetimeMillis, originalProperties);
        return readSession(owner, null, actor, deadline, workflow, ReadSourceSqlSessionRequest.newBuilder()
                .setOpenReceipt(SourceSqlSessionOpenReceipt.newBuilder()
                        .setOriginalKeySha256(ByteString.copyFrom(
                                SourceCatalogIntentCodec.digestBytes(originalKeySha256)))
                        .setOriginalLifetimeMs(lifetimeMillis)
                        .addAllOriginalProperties(wireProperties(originalProperties))));
    }

    private SessionReadResult readSession(SourceIssuerIntentCodec.Owner owner, UUID session,
            SourceAuthorityActorClient.VerifiedCurrentActor actor, Instant deadline, MetaCallDeadline workflow,
            ReadSourceSqlSessionRequest.Builder builder) {
        requireIssuerActor(owner, actor, workflow);
        SourceIssuerIntentCodec.requireOwner(owner);
        workflow.limit(deadline);
        builder.setRoute(route).setTenant(owner.tenant()).setPrincipal(owner.principal())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        if (!builder.hasOpenReceipt()) builder.setSessionId(SourceIssuerIntentCodec.sessionId(session));
        var original = builder.build();
        long started = System.nanoTime();
        var response = ClientCalls.blockingUnaryCall(channel, SESSION_READ,
                CallOptions.DEFAULT.withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS), original);
        workflow.requireLive();
        if (response.hasUnavailable()) return rejected(response.getUnavailable());
        if (response.hasRejected()) return selectedCondition(original, response.getRejected().getReason());
        if (!response.hasObservation()) throw invalid("Absent selected original SQL session observation");
        try {
            return requireSelectedSession(original, response.getObservation(), owner, session,
                    deadline, workflow, started);
        } catch (IllegalArgumentException | DateTimeException malformed) {
            throw invalid("Malformed original selected SQL session response");
        }
    }

    private VerifiedSessionRead requireSelectedSession(ReadSourceSqlSessionRequest original,
            SourceSqlSessionObservation value, SourceIssuerIntentCodec.Owner owner, UUID session, Instant deadline,
            MetaCallDeadline workflow, long started) {
        Instant observed = ReadObservationChecks.requireCut(route, value.getRoute(), value.getApplied(),
                value.hasRowRevision(), value.getRowRevision(), value.getObservedAt(), deadline);
        boolean head = original.hasActiveHead();
        boolean opened = original.hasOpenReceipt();
        UUID selectedSession = uuid(value.getSessionId());
        if (!value.getTenant().equals(owner.tenant()) || !value.getPrincipal().equals(owner.principal())
                || !opened && !selectedSession.equals(session) || !value.hasRevision()
                || value.getRevision() < 0 || value.getRevision() > MAX_SESSION_REVISION || !value.hasExpiresAt()
                || !value.hasObservationExpiresAt() || !samePurpose(original, value)) {
            throw invalid("Changed original SQL session read");
        }
        var selectedProperties = properties(value.getPropertiesList());
        if (value.hasAssignedProperty() != original.hasAssignmentReceipt()) {
            throw invalid("Wrong SQL session assignment property presence");
        }
        Property assignedProperty = value.hasAssignedProperty() ? property(value.getAssignedProperty()) : null;
        if (assignedProperty != null && !selectedProperties.contains(assignedProperty)) {
            throw invalid("Original SET property disagrees with its revision");
        }
        if (opened && (value.getRevision() != 0
                || !selectedProperties.equals(properties(original.getOpenReceipt().getOriginalPropertiesList())))) {
            throw invalid("Changed original keyed OPEN receipt");
        }
        Instant expires = MetaWireCodec.decodeInstant(value.getExpiresAt());
        Instant horizon = head ? expires : expires.plus(Duration.ofDays(7));
        Instant cutExpires = ReadObservationChecks.requireExpiry(observed, value.getObservationExpiresAt(),
                horizon.isBefore(deadline) ? horizon : deadline, "Invalid selected SQL session observation lifetime");
        var expiry = ReadObservationChecks.ProofExpiry.from(started, observed, cutExpires,
                Instant.now(), workflow.remainingNanos());
        var selected = new VerifiedSessionRead(owner, selectedSession, value.getRevision(),
                selectedProperties, assignedProperty, expires, workflow, original.getPurposeCase(), expiry);
        selected.requireLive(workflow);
        return selected;
    }

    private static boolean samePurpose(ReadSourceSqlSessionRequest original, SourceSqlSessionObservation value) {
        return switch (original.getPurposeCase()) {
            case ACTIVE_HEAD -> value.hasActiveHead();
            case CLOSED_HEAD -> value.hasClosedHead();
            case ASSIGNMENT_RECEIPT -> value.hasAssignmentReceipt() && value.getRevision() > 0
                    && value.getAssignmentReceipt().equals(original.getAssignmentReceipt());
            case OPEN_RECEIPT -> value.hasOpenReceipt() && value.getOpenReceipt().equals(original.getOpenReceipt());
            default -> false;
        };
    }

    private static SessionConditionRejected selectedCondition(ReadSourceSqlSessionRequest original,
            SourceSqlSessionRejection reason) {
        if (reason == SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_RECEIPT_EXPIRED
                && (original.hasAssignmentReceipt() || original.hasOpenReceipt())
                || reason == SourceSqlSessionRejection.SOURCE_SQL_SESSION_REJECTION_OPEN_CONFLICT
                && original.hasOpenReceipt()) {
            return new SessionConditionRejected(reason);
        }
        throw invalid("Unexpected original selected SQL session rejection");
    }

    private static List<SourceSqlProperty> wireProperties(List<Property> properties) {
        SourceIssuerIntentCodec.propertiesCommitment(properties);
        return properties.stream().map(property -> {
            var builder = SourceSqlProperty.newBuilder();
            switch (property.name()) {
                case CATALOG -> builder.setCatalog(property.value());
                case SCHEMA -> builder.setSchema(property.value());
                case TIMEZONE -> builder.setTimezone(property.value());
                case LOCALE -> builder.setLocale(property.value());
                default -> throw invalid("Unknown original SQL property");
            }
            return builder.build();
        }).toList();
    }

    private static List<Property> properties(List<SourceSqlProperty> values) {
        var properties = values.stream().map(SourceIssuerAuthorityClient::property).toList();
        SourceIssuerIntentCodec.propertiesCommitment(properties);
        return properties;
    }

    private static Property property(SourceSqlProperty p) {
        return switch (p.getValueCase()) {
            case CATALOG -> new Property(PropertyName.CATALOG, p.getCatalog());
            case SCHEMA -> new Property(PropertyName.SCHEMA, p.getSchema());
            case TIMEZONE -> new Property(PropertyName.TIMEZONE, p.getTimezone());
            case LOCALE -> new Property(PropertyName.LOCALE, p.getLocale());
            default -> throw invalid("Unknown original session property");
        };
    }

    /** Freeze an authenticated request using the exact committed admission time and expiry. */
    public AdmissionResult freeze(FreezeQuery query, Instant deadline, MetaCallDeadline workflow) {
        var request = request(SourceIssuerIntentCodec.freeze(query, deadline));
        var response = mutate(request, deadline, workflow);
        if (response.hasUnavailable()) return rejected(response.getUnavailable());
        var receipt = receipt(request, response);
        var value = receipt.getQueryFrozen();
        if (!receipt.hasQueryFrozen() || !value.hasAdmittedAt() || !value.hasExpiresAt()) {
            throw invalid("Missing original committed query admission times");
        }
        var selected = admission(query, deadline, value.getAdmittedAt(), value.getExpiresAt(),
                value.getAdmissionSha256(), workflow);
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
        var response = MetaClient.unary(channel, READ, ReadSourceQueryAdmissionRequest.newBuilder()
                .setOriginal(request(SourceIssuerIntentCodec.freeze(query, originalDeadline)))
                .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build(), MAX_FRAME, workflow);
        if (response.hasUnavailable()) return rejected(response.getUnavailable());
        if (!response.hasObservation()) throw invalid("Missing selected original query admission");
        var value = response.getObservation();
        if (!value.hasObservedAt() || !value.hasAdmittedAt() || !value.hasExpiresAt()
                || !matchesOrigin(query, value)) throw invalid("Invalid original query admission identity");
        Instant observed = ReadObservationChecks.requireCut(route, value.getRoute(), value.getApplied(),
                value.hasCellRevision(), value.getCellRevision(), value.getObservedAt(), statusDeadline);
        if (!value.getTenant().equals(query.issuer().owner().tenant())
                || !value.getPrincipal().equals(query.issuer().owner().principal())
                || !value.getQueryOperationId().equals(ByteString.copyFromUtf8(query.query()))
                || !SourceAuthorityChecks.digestMatches(query.rawRequestSha256(), value.getRawRequestFingerprint())
                || !SourceAuthorityChecks.digestMatches(SourceIssuerIntentCodec.scopedRequestCommitment(query),
                    value.getScopedRequestFingerprint())
                || !SourceAuthorityChecks.digestMatches(SourceIssuerIntentCodec.propertiesCommitment(
                    query.effectiveProperties()), value.getEffectivePropertiesSha256())) {
            throw invalid("Changed original query admission");
        }
        var selected = admission(query, originalDeadline, value.getAdmittedAt(), value.getExpiresAt(),
                value.getAdmissionSha256(), workflow);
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
        final SourceAuthorityMutationResponse response;
        try {
            response = mutate(request, deadline, workflow);
        } catch (io.grpc.StatusRuntimeException uncertain) {
            if (uncertain.getStatus().getCode() != io.grpc.Status.Code.UNAVAILABLE) throw uncertain;
            return readOriginalSubject(request, issuer, original, authenticatedAt, subjectExpiresAt, statementSha256,
                    workflow).orElseThrow(() -> uncertain);
        }
        if (response.hasUnavailable()) {
            var rejection = rejected(response.getUnavailable());
            if (rejection.reason() != SourceAuthorityUnavailable.Reason.UNAVAILABLE) return rejection;
            return readOriginalSubject(request, issuer, original, authenticatedAt, subjectExpiresAt, statementSha256,
                    workflow).orElse(rejection);
        }
        return requireOriginalSubject(issuer, original, authenticatedAt, subjectExpiresAt, statementSha256,
                receipt(request, response));
    }

    /** UNKNOWN admits no replay. Even a known original receipt is not a new authorization. */
    private java.util.Optional<SubjectResult> readOriginalSubject(SourceAuthorityMutationRequest request, Issuer issuer,
            SourceIssuerIntentCodec.FrozenAdmission original, Instant authenticatedAt, Instant subjectExpiresAt,
            String statementSha256, MetaCallDeadline workflow) {
        workflow.requireLive();
        var status = MetaClient.unary(channel, RESOLVE_SUBJECT, ResolveSourceAuthorityRequest.newBuilder()
                .setOriginal(request).setStatusDeadline(request.getAbsoluteDeadline()).build(), MAX_FRAME, workflow);
        return switch (status.getResultCase()) {
            case RECEIPT -> {
                var known = status.getReceipt();
                SourceAuthorityChecks.requireReceipt(request, known);
                workflow.requireLive();
                yield java.util.Optional.of(requireOriginalSubject(issuer, original, authenticatedAt,
                        subjectExpiresAt, statementSha256, known));
            }
            case MISSING -> {
                SourceAuthorityChecks.requireMissing(request,
                        MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()), status.getMissing());
                yield java.util.Optional.empty();
            }
            case UNAVAILABLE -> {
                SourceAuthorityChecks.requireReason(status.getUnavailable());
                yield java.util.Optional.empty();
            }
            default -> throw invalid("Absent source subject resolution");
        };
    }

    private static SubjectResult requireOriginalSubject(Issuer issuer, SourceIssuerIntentCodec.FrozenAdmission original,
            Instant authenticatedAt, Instant subjectExpiresAt, String statementSha256,
            SourceAuthorityMutationReceipt receipt) {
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

    private static boolean matchesOrigin(FreezeQuery query, SourceQueryAdmissionObservation value) {
        if (query.origin() instanceof SourceIssuerIntentCodec.ScheduledMaterialization run) {
            var row = value.getScheduledMaterialization();
            return value.getOrigin() == SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SCHEDULED_MATERIALIZATION
                    && value.hasScheduledMaterialization() && !value.hasScheduledCdc() && !value.hasScheduledRun()
                    && value.getSessionId().isEmpty() && !value.hasSessionRevision()
                    && value.hasMaintenanceEpoch() && value.getMaintenanceEpoch() == run.term().epoch()
                    && value.hasHolderGeneration() && value.getHolderGeneration() == run.term().holderGeneration()
                    && value.hasHolderToken() && value.getHolderToken() == run.term().holderToken()
                    && SourceIssuerIntentCodec.sessionId(run.incarnation()).equals(row.getIncarnation())
                    && row.hasOccurrence() && row.getOccurrence().hasEpochSecond() && row.getOccurrence().hasNano()
                    && row.getOccurrence().getEpochSecond() == run.occurrence().getEpochSecond()
                    && row.getOccurrence().getNano() == run.occurrence().getNano()
                    && SourceAuthorityChecks.digestMatches(run.occurrenceSha256(), row.getOccurrenceSha256())
                    && row.getDefinitionRevision() == run.definitionRevision()
                    && row.getObjectEpoch() == run.objectEpoch()
                    && SourceIssuerIntentCodec.sessionId(run.generation()).equals(row.getGeneration())
                    && row.getScheduleVersion() == run.scheduleVersion()
                    && row.getAuthorizationRevision() == run.authorizationRevision();
        }
        if (value.hasScheduledMaterialization()) return false;
        if (query.origin() instanceof SourceIssuerIntentCodec.ScheduledCdc run) {
            var row = value.getScheduledCdc();
            return value.getOrigin() == SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SCHEDULED_CDC
                    && value.hasScheduledCdc() && !value.hasScheduledRun()
                    && value.getSessionId().isEmpty() && !value.hasSessionRevision()
                    && value.hasMaintenanceEpoch() && value.getMaintenanceEpoch() == run.term()
                    && value.hasHolderGeneration() && value.getHolderGeneration() == run.generation()
                    && value.hasHolderToken() && value.getHolderToken() == run.token()
                    && SourceIssuerIntentCodec.sessionId(run.checkpoint()).equals(row.getCheckpoint())
                    && row.getStreamEpoch() == run.streamEpoch()
                    && SourceAuthorityChecks.digestMatches(run.definition(), row.getDefinitionSha256())
                    && row.getAuthorizationRevision() == run.authorizationRevision()
                    && SourceAuthorityChecks.digestMatches(run.topicDigest(), row.getTopicSha256())
                    && row.hasPartition() && row.getPartition() == run.partition()
                    && row.hasStartOffset() && row.getStartOffset() == run.start() && row.getEndOffset() == run.end();
        }
        if (value.hasScheduledCdc()) return false;
        if (query.origin() instanceof SourceIssuerIntentCodec.ScheduledRun run) {
            var row = value.getScheduledRun();
            return value.getOrigin() == SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SCHEDULED_RUN
                    && value.getSessionId().isEmpty() && !value.hasSessionRevision()
                    && value.hasMaintenanceEpoch() && value.getMaintenanceEpoch() == run.term().epoch()
                    && value.hasHolderGeneration() && value.getHolderGeneration() == run.term().holderGeneration()
                    && value.hasHolderToken() && value.getHolderToken() == run.term().holderToken()
                    && row.getRuleId() == run.ruleId() && row.getRuleRevision() == run.ruleRevision()
                    && row.getAuthorizationRevision() == run.authorizationRevision()
                    && row.getScheduledEpochSecond() == run.scheduledAt().getEpochSecond();
        }
        if (value.hasScheduledRun()) return false;
        if (query.origin() instanceof ScheduledQuality read) {
            return value.getOrigin() == SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SCHEDULED_QUALITY
                    && value.getSessionId().isEmpty() && !value.hasSessionRevision()
                    && value.hasMaintenanceEpoch() && value.getMaintenanceEpoch() == read.epoch()
                    && value.hasHolderGeneration() && value.getHolderGeneration() == read.holderGeneration()
                    && value.hasHolderToken() && value.getHolderToken() == read.holderToken();
        }
        if (value.hasMaintenanceEpoch() || value.hasHolderGeneration() || value.hasHolderToken()) return false;
        if (query.origin() instanceof Session session) {
            return value.getOrigin() == SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SESSION
                    && SourceIssuerIntentCodec.sessionId(session.session()).equals(value.getSessionId())
                    && value.hasSessionRevision() && value.getSessionRevision() == session.revision();
        }
        return query.origin() instanceof Ordinary
                && value.getOrigin() == SourceQueryOrigin.SOURCE_QUERY_ORIGIN_ORDINARY
                && value.getSessionId().isEmpty() && !value.hasSessionRevision();
    }

    private static VerifiedAdmission admission(FreezeQuery query, Instant originalDeadline, AnchorInstant admittedAt,
            AnchorInstant expiresAt, ByteString sha256, MetaCallDeadline workflow) {
        try {
            var expiry = MetaWireCodec.decodeInstant(expiresAt);
            if (!(query.origin() instanceof Session) && !expiry.equals(originalDeadline)) {
                throw invalid("Sessionless admission changed the original freeze deadline");
            }
            return new VerifiedAdmission(new FrozenAdmission(query, MetaWireCodec.decodeInstant(admittedAt),
                    expiry, SourceAuthorityChecks.digest(sha256)), workflow);
        } catch (IllegalArgumentException | DateTimeException malformed) {
            throw invalid("Invalid exact original committed query admission");
        }
    }

    private SourceAuthorityMutationRequest request(EncodedIssuerIntent original) {
        var request = SourceAuthorityChecks.original(route, original.operationId(), original.intentSha256(),
                original.originalDeadline());
        var envelope = original.envelope();
        switch (original.discriminator()) {
            case SourceIntentKind.SOURCE_INTENT_KIND_SUBJECT_VALUE -> request.setSubject(envelope);
            case SourceIntentKind.SOURCE_INTENT_KIND_SESSION_VALUE -> request.setSession(envelope);
            case SourceIntentKind.SOURCE_INTENT_KIND_FREEZE_QUERY_VALUE -> request.setFreezeQuery(envelope);
            default -> throw new IllegalArgumentException("Unsupported source issuer discriminator");
        }
        return request.build();
    }

    private SourceAuthorityMutationResponse mutate(SourceAuthorityMutationRequest request, Instant deadline,
            MetaCallDeadline workflow) {
        workflow.limit(deadline);
        return MetaClient.unary(channel, MUTATE, request, MAX_FRAME, workflow);
    }

    private static SourceAuthorityMutationReceipt receipt(SourceAuthorityMutationRequest request,
            SourceAuthorityMutationResponse response) {
        if (!response.hasReceipt()) throw invalid("Issuer operation cannot return an external I/O entry");
        var receipt = response.getReceipt();
        SourceAuthorityChecks.requireReceipt(request, receipt);
        return receipt;
    }

    private static Rejected rejected(SourceAuthorityUnavailable unavailable) {
        return new Rejected(SourceAuthorityChecks.requireReason(unavailable));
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
}
