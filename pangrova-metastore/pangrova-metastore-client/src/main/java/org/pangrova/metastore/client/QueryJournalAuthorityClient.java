package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EncodedJournalIntent;
import org.pangrova.metastore.client.QueryJournalIntentCodec.ProviderActor;
import org.pangrova.metastore.client.QueryJournalIntentCodec.Selector;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptanceObservation;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptedFrameObservation;
import org.pangrova.protocol.meta.v1.QueryJournalAction;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptanceRequest;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptanceResponse;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptedFrameRequest;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptedFrameResponse;
import org.pangrova.protocol.meta.v1.QueryJournalMutationReceipt;
import org.pangrova.protocol.meta.v1.QueryJournalMutationRequest;
import org.pangrova.protocol.meta.v1.QueryJournalMutationResponse;
import org.pangrova.protocol.meta.v1.QueryJournalServiceGrpc;
import org.pangrova.protocol.meta.v1.QueryJournalTerminalEvent;
import org.pangrova.protocol.meta.v1.QueryJournalTransferObservation;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPhase;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPurpose;
import org.pangrova.protocol.meta.v1.ReadCurrentJournalProviderActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorResponse;
import org.pangrova.protocol.meta.v1.ReadQueryJournalTransferRequest;
import org.pangrova.protocol.meta.v1.ReadQueryJournalTransferResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ResolveQueryJournalRequest;
import org.pangrova.protocol.meta.v1.ResolveQueryJournalResponse;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Original query journal actions on the single selected authenticated Meta channel. */
@Internal
public final class QueryJournalAuthorityClient {
    private static final int MAX_FRAME = 16 * 1024;
    private static final String INVALID_OBSERVATION = "Invalid original query journal observation";
    private static final int ACK_ACTION = 4;
    private static final int COMMIT_ACTION = 6;
    private static final int ACK_TERMINAL_ACTION = 9;
    private static final int COMMIT_TERMINAL_ACTION = 11;
    private static final ByteString EXECUTION_SCOPE = ByteString.copyFromUtf8("system/execution-owner/v1");
    private static final ByteString SOURCE_SCOPE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final RootEnrollmentRole ISSUER = RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER;
    private static final RootEnrollmentRole ROLE = RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_QUERY_JOURNAL_PROVIDER;
    private static final MethodDescriptor<QueryJournalMutationRequest, QueryJournalMutationResponse> MUTATE =
            MetaWireCodec.boundedResponse(QueryJournalServiceGrpc.getMutateQueryJournalMethod(),
                    QueryJournalMutationResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ResolveQueryJournalRequest, ResolveQueryJournalResponse> RESOLVE =
            MetaWireCodec.boundedResponse(QueryJournalServiceGrpc.getResolveQueryJournalMethod(),
                    ResolveQueryJournalResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadQueryJournalTransferRequest, ReadQueryJournalTransferResponse> TRANSFER =
            MetaWireCodec.boundedResponse(QueryJournalServiceGrpc.getReadQueryJournalTransferMethod(),
                    ReadQueryJournalTransferResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadCurrentJournalProviderActorRequest, ReadCurrentSourceActorResponse> SELF =
            MetaWireCodec.boundedResponse(QueryJournalServiceGrpc.getReadCurrentJournalProviderActorMethod(),
                    ReadCurrentSourceActorResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadQueryJournalAcceptanceRequest, ReadQueryJournalAcceptanceResponse>
            ACCEPTANCE = MetaWireCodec.boundedResponse(QueryJournalServiceGrpc.getReadQueryJournalAcceptanceMethod(),
                    ReadQueryJournalAcceptanceResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ReadQueryJournalAcceptedFrameRequest, ReadQueryJournalAcceptedFrameResponse>
            FRAME = MetaWireCodec.boundedResponse(QueryJournalServiceGrpc.getReadQueryJournalAcceptedFrameMethod(),
                    ReadQueryJournalAcceptedFrameResponse.parser(), MAX_FRAME);
    private final Channel channel;
    private final ReadRoute route;

    QueryJournalAuthorityClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        if (!EXECUTION_SCOPE.equals(this.route.getScopeId())) throw new IllegalArgumentException("Wrong journal scope");
    }

    /** Exact genuine current provider identity on this authenticated channel. */
    public SourceAuthorityActorClient.VerifiedCurrentActor currentProviderActor(Instant deadline,
            MetaCallDeadline workflow) {
        workflow.limit(deadline);
        long started = System.nanoTime();
        var response = MetaClient.unary(channel, SELF, ReadCurrentJournalProviderActorRequest.newBuilder()
                .setExecutionRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build(), MAX_FRAME, workflow);
        return SourceAuthorityActorClient.verifyCurrentActor(channel, route, ROLE,
                response, deadline, workflow, started);
    }

    public ProviderActor requireProviderActor(SourceAuthorityActorClient.VerifiedCurrentActor selected,
            MetaCallDeadline workflow) {
        selected.require(channel, route, ROLE, workflow);
        return new ProviderActor(selected.certificate(), selected.enrollmentRevision());
    }

    public sealed interface MutationResult permits Committed, Entered, Unavailable {}

    public sealed interface ResolutionResult permits Committed, Unavailable {}

    public sealed interface TransferRead permits VerifiedTransfer, Unavailable {}

    public sealed interface AcceptanceRead permits VerifiedAcceptance, RetainedCondition, Unavailable {}

    public sealed interface AcceptedFrameRead permits VerifiedAcceptedFrame, Unavailable {}

    /** A durable original receipt never authorizes a new physical operation. */
    public record Committed(QueryJournalMutationReceipt receipt) implements MutationResult, ResolutionResult {
        public Committed {
            receipt = MetaWireCodec.snapshot(receipt, QueryJournalMutationReceipt.parser());
        }

        @Override public QueryJournalMutationReceipt receipt() { return receipt.toBuilder().build(); }
    }

    /** A private one-use token exists only for the first committed START. */
    public static final class Entered implements MutationResult {
        private final Channel channel;
        private final ReadRoute route;
        private final QueryJournalMutationReceipt receipt;
        private final EncodedJournalIntent original;
        private final MetaCallDeadline workflow;
        private final AtomicBoolean used = new AtomicBoolean();

        private Entered(Channel channel, ReadRoute route, QueryJournalMutationReceipt receipt,
                EncodedJournalIntent original, MetaCallDeadline workflow) {
            this.channel = channel;
            this.route = route;
            this.receipt = receipt;
            this.original = original;
            this.workflow = workflow;
        }

        public QueryJournalMutationReceipt receipt() { return receipt.toBuilder().build(); }

        /** Consume the exact selected original START once. */
        public String claimStart(Selector selector, SourceAuthorityActorClient.VerifiedCurrentActor currentActor,
                VerifiedTransfer selected, boolean terminal, Instant exactOriginalDeadline,
                MetaCallDeadline expectedWorkflow) {
            currentActor.require(channel, route, ROLE, expectedWorkflow);
            var actor = new ProviderActor(currentActor.certificate(), currentActor.enrollmentRevision());
            selected.requireStart(channel, route, selector, terminal, exactOriginalDeadline, expectedWorkflow);
            var expected = QueryJournalIntentCodec.start(selector, actor, terminal, exactOriginalDeadline);
            if (workflow != expectedWorkflow || !original.equals(expected)) {
                throw new IllegalArgumentException("Changed original journal START");
            }
            workflow.limit(exactOriginalDeadline);
            if (!used.compareAndSet(false, true)) throw new IllegalStateException("Original START already claimed");
            workflow.requireLive();
            return QueryJournalIntentCodec.startCommitment(selector, actor, selected.target, terminal,
                    exactOriginalDeadline);
        }
    }

    public record Unavailable(SourceAuthorityUnavailable.Reason reason)
            implements MutationResult, ResolutionResult, TransferRead, AcceptanceRead, AcceptedFrameRead {}

    /** One reservation per event. A local preflight failure has no remote outcome to resolve. */
    public static final class ReservationAttempt {
        private final AtomicBoolean dispatched = new AtomicBoolean();

        public boolean dispatched() {
            return dispatched.get();
        }

        private void markDispatched() {
            if (!dispatched.compareAndSet(false, true)) {
                throw new IllegalStateException("Journal reservation already dispatched");
            }
        }
    }

    /** Preserve the boundary between a local rejection and an uncertain reservation. */
    public MutationResult reserve(EncodedJournalIntent original, MetaCallDeadline workflow,
            ReservationAttempt attempt) {
        var action = QueryJournalAction.forNumber(original.action());
        if (action != QueryJournalAction.QUERY_JOURNAL_ACTION_RESERVE
                && action != QueryJournalAction.QUERY_JOURNAL_ACTION_RESERVE_WRITE
                && action != QueryJournalAction.QUERY_JOURNAL_ACTION_RESERVE_TERMINAL) {
            throw new IllegalArgumentException("Expected a query journal reservation");
        }
        return mutate(original, workflow, attempt::markDispatched);
    }

    /** Submit the exact original action once, without silent retry. */
    public MutationResult mutate(EncodedJournalIntent original, MetaCallDeadline workflow) {
        return mutate(original, workflow, () -> {});
    }

    private MutationResult mutate(EncodedJournalIntent original, MetaCallDeadline workflow, Runnable onDispatch) {
        workflow.limit(original.originalDeadline());
        var request = request(original);
        QueryJournalMutationResponse result;
        try {
            result = MetaUnaryInvoker.invoke(channel, MUTATE, request, MAX_FRAME, workflow, onDispatch);
        } catch (StatusRuntimeException uncertain) {
            if (uncertain.getStatus().getCode() != Status.Code.UNAVAILABLE || !receiptOnly(original)) {
                throw uncertain;
            }
            return knownOriginal(original, workflow).orElseThrow(() -> uncertain);
        }
        return switch (result.getResultCase()) {
            case RECEIPT -> new Committed(receipt(original, result.getReceipt()));
            case ENTERED -> {
                if ((original.action() != 3 && original.action() != 8) || !result.getEntered().hasReceipt()) {
                    throw invalid();
                }
                yield new Entered(channel, route, receipt(original, result.getEntered().getReceipt()),
                        original, workflow);
            }
            case UNAVAILABLE -> {
                var unavailable = unavailable(result.getUnavailable());
                if (unavailable.reason() == SourceAuthorityUnavailable.Reason.UNAVAILABLE && receiptOnly(original)) {
                    yield knownOriginal(original, workflow).orElse(unavailable);
                }
                yield unavailable;
            }
            default -> throw invalid();
        };
    }

    private static boolean receiptOnly(EncodedJournalIntent original) {
        // Initial/terminal ACK and COMMIT can only return a receipt, never a new START token.
        return switch (original.action()) {
            case ACK_ACTION, COMMIT_ACTION, ACK_TERMINAL_ACTION, COMMIT_TERMINAL_ACTION -> true;
            default -> false;
        };
    }

    private java.util.Optional<MutationResult> knownOriginal(EncodedJournalIntent original, MetaCallDeadline workflow) {
        workflow.requireLive();
        var result = resolve(original, original.originalDeadline(), workflow);
        return result instanceof Committed known ? java.util.Optional.of(known) : java.util.Optional.empty();
    }

    /** Separate current status deadline never changes the original immutable mutation. No automatic retry. */
    public ResolutionResult resolve(EncodedJournalIntent original, Instant statusDeadline, MetaCallDeadline workflow) {
        workflow.limit(statusDeadline);
        var response = MetaClient.unary(channel, RESOLVE, ResolveQueryJournalRequest.newBuilder()
                .setOriginal(request(original))
                .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build(), MAX_FRAME, workflow);
        return switch (response.getResultCase()) {
            case RECEIPT -> new Committed(receipt(original, response.getReceipt()));
            case UNAVAILABLE -> unavailable(response.getUnavailable());
            default -> throw invalid();
        };
    }

    /** Exact slot proof, not a generic object location or a new I/O token. */
    public static final class VerifiedTransfer implements TransferRead {
        private final Channel channel;
        private final ReadRoute route;
        private final QueryJournalTransferObservation observation;
        private final TransferTarget target;
        private final TransferObject original;
        private final MetaCallDeadline workflow;
        private final ReadObservationChecks.ProofExpiry expiry;

        private VerifiedTransfer(Channel channel, ReadRoute route, QueryJournalTransferObservation observation,
                TransferTarget target, TransferObject original, MetaCallDeadline workflow,
                ReadObservationChecks.ProofExpiry expiry) {
            this.channel = channel;
            this.route = route;
            this.observation = observation;
            this.target = target;
            this.original = original;
            this.workflow = workflow;
            this.expiry = expiry;
        }

        public QueryJournalTransferObservation observation() { return observation.toBuilder().build(); }
        public TransferTarget exactTarget() { return target; }
        public Optional<TransferObject> acknowledged() { return Optional.ofNullable(original); }

        public void requireLive(MetaCallDeadline originalWorkflow) {
            if (workflow != originalWorkflow || !expiry.live(Instant.now(), System.nanoTime())) throw invalid();
            workflow.requireLive();
        }

        /** Original selected transfer proof expiry bounds each actual physical SDK read. */
        public long remainingNanos(MetaCallDeadline originalWorkflow) {
            requireLive(originalWorkflow);
            long remaining = Math.min(workflow.remainingNanos(),
                    expiry.remainingNanos(Instant.now(), System.nanoTime()));
            if (remaining <= 0) throw invalid();
            return remaining;
        }

        private void requireStart(Channel expectedChannel, ReadRoute expectedRoute, Selector selector, boolean terminal,
                Instant originalDeadline, MetaCallDeadline originalWorkflow) {
            requireLive(originalWorkflow);
            if (channel != expectedChannel || !route.equals(expectedRoute)
                    || observation.getPurpose()
                        != QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER
                    || observation.getPhase() != QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_RESERVED
                    || observation.getTerminal() != terminal || !observation.getQueryId().equals(selector.queryId())
                    || !observation.getEventId().equals(event(selector.eventId()))
                    || !SourceAuthorityChecks.digestMatches(selector.draftSha256(),
                            observation.getOriginalDraftSha256())
                    || !observation.hasOriginalLiveValidThrough()
                    || originalDeadline.isAfter(MetaWireCodec.decodeInstant(
                            observation.getOriginalLiveValidThrough()))) {
                throw invalid();
            }
        }

        /** A live acknowledged transfer alone permits independent exact readback. */
        public void requirePhysicalVerification(MetaCallDeadline originalWorkflow) {
            requireLive(originalWorkflow);
            if (observation.getPurpose() != QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER
                    || observation.getPhase() != QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_ACKNOWLEDGED
                    || original == null) throw invalid();
        }
    }

    /** Read a selected original live or historical custody transfer. */
    public TransferRead readTransfer(Selector selector, boolean terminal, QueryJournalTransferPurpose purpose,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        if (purpose != QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER
                && purpose != QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_ORIGINAL_STARTED_CUSTODY) {
            throw new IllegalArgumentException("Unknown journal read purpose");
        }
        workflow.limit(deadline);
        long started = System.nanoTime();
        var response = MetaClient.unary(channel, TRANSFER, ReadQueryJournalTransferRequest.newBuilder()
                .setExecutionRoute(route)
                .setQueryId(selector.queryId()).setEventId(event(selector.eventId()))
                .setOriginalDraftSha256(digest(selector.draftSha256()))
                .setTerminal(terminal).setPurpose(purpose)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build(), MAX_FRAME, workflow);
        if (response.hasUnavailable()) return unavailable(response.getUnavailable());
        if (!response.hasObservation()) throw invalid();
        var value = response.getObservation();
        return verifyTransfer(selector, terminal, purpose, deadline, workflow, started, value);
    }

    private VerifiedTransfer verifyTransfer(Selector selector, boolean terminal, QueryJournalTransferPurpose purpose,
            Instant deadline, MetaCallDeadline workflow, long started, QueryJournalTransferObservation value)
            throws IOException {
        if (!value.hasExecutionRoute() || !value.hasApplied() || !value.hasObservedAt()
                || !value.hasObservationExpiresAt() || !value.hasTerminal() || value.getTerminal() != terminal
                || !value.getQueryId().equals(selector.queryId())
                || !value.getEventId().equals(event(selector.eventId()))
                || value.getPurpose() != purpose
                || !SourceAuthorityChecks.digestMatches(selector.draftSha256(), value.getOriginalDraftSha256())
                || !value.hasProviderPolicy()) throw invalid();
        Instant observed = ReadObservationChecks.requireCut(route, value.getExecutionRoute(), value.getApplied(),
                value.hasPrimaryRevision(), value.getPrimaryRevision(), value.getObservedAt(), deadline);
        Instant expiry = ReadObservationChecks.requireExpiry(observed, value.getObservationExpiresAt(), deadline,
                INVALID_OBSERVATION);
        boolean live = purpose == QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER;
        if (value.hasOriginalLiveValidThrough() != live
                || (live && expiry.isAfter(ReadObservationChecks.requireInstant(
                        value.getOriginalLiveValidThrough(), INVALID_OBSERVATION)))) {
            throw invalid();
        }
        int phase = switch (value.getPhase()) {
            case QUERY_JOURNAL_TRANSFER_RESERVED -> 1;
            case QUERY_JOURNAL_TRANSFER_STARTED -> 2;
            case QUERY_JOURNAL_TRANSFER_ACKNOWLEDGED -> 3;
            case QUERY_JOURNAL_TRANSFER_VERIFIED -> 4;
            case QUERY_JOURNAL_TRANSFER_PHASE_UNSPECIFIED, UNRECOGNIZED -> throw invalid();
        };
        if (!live && phase == 1) throw invalid();
        var policy = value.getProviderPolicy();
        requireProviderPolicy(policy);
        SourceAuthorityChecks.digest(value.getOriginalEventAcceptanceSha256());
        var target = TransferTarget.decode(value.getCanonicalImmutableTarget().toByteArray(),
                policy.getMaximumEventBytes());
        QueryJournalIntentCodec.requireSelectedReserve(selector, terminal, target,
                value.getCanonicalOriginalReserveBody());
        boolean startedPhase = phase >= 2;
        if (value.hasOriginalStartSha256() != startedPhase || value.hasOriginalStartCertificateSha256() != startedPhase
                || value.hasOriginalStartEnrollmentRevision() != startedPhase
                || value.hasOriginalStartDeadline() != startedPhase
                || value.hasCanonicalAcknowledgedRef() != (phase >= 3)) {
            throw invalid();
        }
        if (startedPhase) {
            var actor = new ProviderActor(SourceAuthorityChecks.digest(value.getOriginalStartCertificateSha256()),
                    value.getOriginalStartEnrollmentRevision());
            var originalDeadline = ReadObservationChecks.requireInstant(value.getOriginalStartDeadline(),
                    INVALID_OBSERVATION);
            if (!SourceAuthorityChecks.digestMatches(
                    QueryJournalIntentCodec.startCommitment(selector, actor, target, terminal, originalDeadline),
                    value.getOriginalStartSha256())) {
                throw invalid();
            }
        }
        TransferObject original = phase >= 3 ? TransferObject.decode(
                value.getCanonicalAcknowledgedRef().toByteArray(), policy.getMaximumEventBytes()) : null;
        try {
            if (original != null) target.requireMatches(original, policy.getMaximumEventBytes());
        } catch (IllegalArgumentException changed) {
            throw invalid();
        }
        var cap = ReadObservationChecks.ProofExpiry.from(started, observed, expiry, Instant.now(),
                workflow.remainingNanos());
        if (!cap.live(Instant.now(), System.nanoTime())) throw invalid();
        return new VerifiedTransfer(channel, route, value, target, original, workflow, cap);
    }

    public record RetainedCondition(QueryJournalRetainedCondition condition) implements AcceptanceRead {}

    /** Exact original role4 selected acceptance and narrow short-lived role8 read claim. */
    public static final class VerifiedAcceptance implements AcceptanceRead {
        private final QueryJournalAcceptedRecordCodec.AcceptedRecord record;
        private final QueryJournalAcceptanceObservation observation;
        private final Optional<QueryJournalWrite> write;
        private final MetaCallDeadline workflow;
        private final ReadObservationChecks.ProofExpiry expiry;

        private VerifiedAcceptance(QueryJournalAcceptedRecordCodec.AcceptedRecord record,
                QueryJournalAcceptanceObservation observation, MetaCallDeadline workflow,
                ReadObservationChecks.ProofExpiry expiry) {
            this.record = record;
            this.observation = observation;
            this.write = observation.hasWriteCommit()
                    ? Optional.of(new QueryJournalWrite(observation, record)) : Optional.empty();
            this.workflow = workflow;
            this.expiry = expiry;
        }

        public QueryJournalAcceptedRecordCodec.AcceptedRecord record() { return record; }

        /** A missing write is inconclusive and grants no replay or cleanup permission. */
        public Optional<QueryJournalWrite> committedWrite(MetaCallDeadline sameWorkflow) {
            requireLive(sameWorkflow);
            return write;
        }

        /** Original managed journal custody only; not evidence that another provider did or did not commit. */
        public Optional<org.pangrova.protocol.meta.v1.QueryJournalWriteProgress> originalWriteProgress(
                MetaCallDeadline sameWorkflow) {
            requireLive(sameWorkflow);
            if (!observation.hasOriginalWriteProgress()) return Optional.empty();
            var progress = observation.getOriginalWriteProgress();
            var phase = progress.getPhase();
            var fingerprint = progress.getOriginalCommitFingerprint();
            boolean absent = phase == org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.NO_MANAGED_INTENT;
            boolean committed = phase == org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.SOURCE_COMMITTED;
            if (phase == org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.PHASE_UNSPECIFIED
                    || phase == org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.UNRECOGNIZED
                    || (absent ? !fingerprint.isEmpty() : fingerprint.size() != 32
                            || fingerprint.equals(ByteString.copyFrom(new byte[32])))
                    || committed != observation.hasWriteCommit()
                    || committed && !fingerprint.equals(observation.getWriteCommit().getCommitFingerprint())) {
                throw invalid();
            }
            return Optional.of(progress);
        }

        public long appliedRevision(MetaCallDeadline sameWorkflow) {
            requireLive(sameWorkflow);
            return observation.getApplied().getIndex();
        }

        public int maximumEventBytes(MetaCallDeadline sameWorkflow) {
            requireLive(sameWorkflow);
            return Math.toIntExact(observation.getMaximumEventBytes());
        }

        /** Only an ID lookup can prove retirement. Missing evidence does not establish a drain. */
        public Optional<Boolean> executionRetired(MetaCallDeadline sameWorkflow) {
            requireLive(sameWorkflow);
            return observation.hasExecutionRetired() ? Optional.of(observation.getExecutionRetired())
                    : Optional.empty();
        }

        public void requireLive(MetaCallDeadline sameWorkflow) {
            if (workflow != sameWorkflow || !expiry.live(Instant.now(), System.nanoTime())) throw invalid();
            workflow.requireLive();
        }
    }

    /** Only private proof from real role4 and independently selected dedicated role8. */
    public AcceptanceRead readAcceptance(SourceIssuerAuthorityClient sourceIssuer,
            SourceIssuerIntentCodec.Owner subject,
            String originalKeySha256, String originalScopedRequestSha256,
            SourceAuthorityActorClient.VerifiedCurrentActor issuer,
            QueryJournalAuthorityClient dedicatedProvider,
            SourceAuthorityActorClient.VerifiedCurrentActor intendedProvider,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var selector = ReadQueryJournalAcceptanceRequest.newBuilder()
                .setOriginalIdempotencyKeySha256(digest(originalKeySha256))
                .setOriginalScopedRequestSha256(digest(originalScopedRequestSha256));
        return selectAcceptance(sourceIssuer, subject, selector, issuer, dedicatedProvider, intendedProvider,
                deadline, workflow);
    }

    /** Resolves one retained event pair by its exact ordinary query ID under the current tenant and principal. */
    public AcceptanceRead readQueryHistory(SourceIssuerAuthorityClient sourceIssuer,
            SourceIssuerIntentCodec.Owner subject,
            String queryId, SourceAuthorityActorClient.VerifiedCurrentActor issuer,
            QueryJournalAuthorityClient dedicatedProvider,
            SourceAuthorityActorClient.VerifiedCurrentActor intendedProvider,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        AnchorIdentity.requireOrdinaryExecution(queryId);
        var selector = ReadQueryJournalAcceptanceRequest.newBuilder().setQueryId(queryId);
        return selectAcceptance(sourceIssuer, subject, selector, issuer, dedicatedProvider, intendedProvider,
                deadline, workflow);
    }

    /** Current owner evidence only. This cannot return a retirement proof or extend receipt replay. */
    public AcceptanceRead readTerminalAudit(SourceIssuerAuthorityClient sourceIssuer,
            SourceIssuerIntentCodec.Owner subject,
            String queryId, SourceAuthorityActorClient.VerifiedCurrentActor issuer,
            QueryJournalAuthorityClient dedicatedProvider,
            SourceAuthorityActorClient.VerifiedCurrentActor intendedProvider,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        AnchorIdentity.requireOrdinaryExecution(queryId);
        var selector = ReadQueryJournalAcceptanceRequest.newBuilder().setAuditQueryId(queryId);
        return selectAcceptance(sourceIssuer, subject, selector, issuer, dedicatedProvider, intendedProvider,
                deadline, workflow);
    }

    /** Consumes one reauthorized audit under the caller's original workflow. */
    @FunctionalInterface
    public interface TerminalAuditConsumer {
        void accept(VerifiedAcceptance accepted) throws IOException;
    }

    /** List candidates by owner, then acquire each exact original frame claim independently. */
    public void forEachTerminalAudit(SourceIssuerAuthorityClient sourceIssuer,
            SourceCatalogAuthorityClient.ActiveTenantMembership subject,
            SourceAuthorityActorClient.VerifiedCurrentActor issuer,
            QueryJournalAuthorityClient provider,
            SourceAuthorityActorClient.VerifiedCurrentActor intendedProvider,
            MetaCallDeadline workflow, TerminalAuditConsumer consumer) throws IOException {
        var source = sourceIssuer.sourceRoute(channel);
        requireSameGroup(source);
        if (!route.equals(provider.route)) throw invalid();
        var owner = new SourceIssuerIntentCodec.Owner(subject.tenant(), subject.principal());
        org.pangrova.protocol.meta.v1.QueryTerminalAuditPage page = null;
        do {
            issuer.require(channel, source, ISSUER, workflow);
            provider.requireProviderActor(intendedProvider, workflow);
            page = QueryTerminalAuditPages.read(channel, source, route, subject, page, workflow);
            for (var candidate : page.getCandidatesList()) {
                var selected = readTerminalAudit(sourceIssuer, owner, candidate.getQueryId(), issuer,
                        provider, intendedProvider, subject.expiresAt(), workflow);
                if (!(selected instanceof VerifiedAcceptance accepted)
                        || !MetaWireCodec.covers(page.getApplied(), accepted.observation.getApplied())
                        || accepted.observation.getPrimaryRevision() != candidate.getPrimaryRevision()
                        || !accepted.observation.getOriginalIdempotencyKeySha256()
                                .equals(candidate.getOriginalIdempotencyKeySha256())
                        || !accepted.observation.getTerminal().getEventId().equals(candidate.getTerminalEventId())) {
                    throw invalid();
                }
                consumer.accept(accepted);
                accepted.requireLive(workflow);
            }
        } while (page.getHasMore());
        workflow.requireLive();
    }

    private AcceptanceRead selectAcceptance(SourceIssuerAuthorityClient sourceIssuer,
            SourceIssuerIntentCodec.Owner subject,
            ReadQueryJournalAcceptanceRequest.Builder selector,
            SourceAuthorityActorClient.VerifiedCurrentActor issuer,
            QueryJournalAuthorityClient dedicatedProvider,
            SourceAuthorityActorClient.VerifiedCurrentActor intendedProvider,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var source = sourceIssuer.sourceRoute(channel);
        requireSameGroup(source);
        issuer.require(channel, source, ISSUER, workflow);
        if (!route.equals(dedicatedProvider.route)) throw invalid();
        var provider = dedicatedProvider.requireProviderActor(intendedProvider, workflow);
        workflow.limit(deadline);
        long started = System.nanoTime();
        var request = selector.setSourceRoute(source).setExecutionRoute(route)
                .setTenant(subject.tenant()).setPrincipal(subject.principal())
                .setExpectedJournalProviderCertificateSha256(digest(provider.certificateSha256()))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var response = MetaClient.unary(channel, ACCEPTANCE, request, MAX_FRAME, workflow);
        return switch (response.getResultCase()) {
            case CONDITION -> {
                var condition = switch (response.getCondition()) {
                    case QUERY_JOURNAL_RETAINED_PENDING_HELD, QUERY_JOURNAL_RETAINED_CONFLICT,
                            QUERY_JOURNAL_RETAINED_NOT_ACCEPTED, QUERY_JOURNAL_RETAINED_RECEIPT_EXPIRED,
                            QUERY_JOURNAL_RETAINED_ABSENT ->
                        response.getCondition();
                    case QUERY_JOURNAL_RETAINED_CONDITION_UNSPECIFIED, UNRECOGNIZED -> throw invalid();
                };
                yield new RetainedCondition(condition);
            }
            case UNAVAILABLE -> unavailable(response.getUnavailable());
            case OBSERVATION -> verifyAcceptance(request, issuer, intendedProvider, deadline, workflow, started,
                    response.getObservation());
            default -> throw invalid();
        };
    }

    private static boolean matchesSelector(ReadQueryJournalAcceptanceRequest request,
            QueryJournalAcceptanceObservation value) {
        if (request.hasAuditQueryId() != value.getFrameClaim().getTerminalAudit()) return false;
        if (request.hasAuditQueryId()) {
            return value.hasTerminal() && request.getAuditQueryId().equals(value.getQueryId());
        }
        if (request.hasQueryId()) return request.getQueryId().equals(value.getQueryId());
        return value.getOriginalIdempotencyKeySha256().equals(request.getOriginalIdempotencyKeySha256())
                && value.getOriginalScopedRequestSha256().equals(request.getOriginalScopedRequestSha256());
    }

    private VerifiedAcceptance verifyAcceptance(ReadQueryJournalAcceptanceRequest request,
            SourceAuthorityActorClient.VerifiedCurrentActor issuer,
            SourceAuthorityActorClient.VerifiedCurrentActor intendedProvider,
            Instant deadline, MetaCallDeadline workflow, long started, QueryJournalAcceptanceObservation value)
            throws IOException {
        if (!value.hasSourceRoute() || !value.hasExecutionRoute() || !value.hasApplied() || !value.hasObservedAt()
                || !value.hasObservationExpiresAt() || !value.hasMaximumEventBytes() || !value.hasOriginalRetentionMs()
                || !value.hasExplicitKey() || !value.hasAccepted() || !value.hasFrameClaim()
                || !value.getSourceRoute().equals(request.getSourceRoute())
                || !value.getTenant().equals(request.getTenant())
                || !value.getPrincipal().equals(request.getPrincipal())
                || !matchesSelector(request, value)
                || ((value.hasExecutionRetired() || value.hasWriteCommit() || value.hasOriginalWriteProgress())
                        && !request.hasQueryId())
                || (value.getExecutionRetired() && !value.hasTerminal())) {
            throw invalid();
        }
        var cap = readExpiry(value.getExecutionRoute(), value.getApplied(), value.hasPrimaryRevision(),
                value.getPrimaryRevision(), value.getObservedAt(), value.getObservationExpiresAt(),
                deadline, workflow, started);
        var record = QueryJournalAcceptedRecordCodec.decode(value.getCanonicalOriginalAcceptedBody(),
                value.getMaximumEventBytes());
        if (!record.owner().queryId().equals(value.getQueryId()) || !record.subject().tenant().equals(value.getTenant())
                || !record.subject().principal().equals(value.getPrincipal())
                || !SourceAuthorityChecks.digestMatches(record.originalKeySha256(),
                        value.getOriginalIdempotencyKeySha256())
                || !SourceAuthorityChecks.digestMatches(record.originalScopedRequestSha256(),
                        value.getOriginalScopedRequestSha256())
                || record.retentionMillis() != value.getOriginalRetentionMs()
                || record.explicitKey() != value.getExplicitKey()) {
            throw invalid();
        }
        requireHorizon(record, value.hasOriginalReplayValidThrough(), value.getOriginalReplayValidThrough(), cap,
                request.hasAuditQueryId());
        Optional<QueryJournalTerminalEvent> terminal = value.hasTerminal()
                ? Optional.of(value.getTerminal()) : Optional.empty();
        QueryJournalAcceptedRecordCodec.requireEvents(record, value.getAccepted(), terminal,
                value.getMaximumEventBytes());
        requireClaim(value, issuer, intendedProvider);
        var selected = new VerifiedAcceptance(record, value, workflow, cap);
        selected.requireLive(workflow);
        return selected;
    }

    private static void requireClaim(QueryJournalAcceptanceObservation value,
            SourceAuthorityActorClient.VerifiedCurrentActor issuer,
            SourceAuthorityActorClient.VerifiedCurrentActor intendedProvider) {
        var claim = value.getFrameClaim();
        if (!claim.hasSourceRoute() || !claim.hasExecutionRoute() || !claim.hasApplied() || !claim.hasObservedAt()
                || !claim.hasExpiresAt() || !claim.hasOriginalIssuer() || !claim.hasIntendedProvider()
                || !claim.hasPrimaryRevision() || claim.getPrimaryRevision() != value.getPrimaryRevision()
                || !claim.getSourceRoute().equals(value.getSourceRoute())
                || !claim.getExecutionRoute().equals(value.getExecutionRoute())
                || !claim.getApplied().equals(value.getApplied())
                || !claim.getObservedAt().equals(value.getObservedAt())
                || !claim.getExpiresAt().equals(value.getObservationExpiresAt())
                || !claim.getTenant().equals(value.getTenant())
                || !claim.getPrincipal().equals(value.getPrincipal()) || !claim.getQueryId().equals(value.getQueryId())
                || !claim.getOriginalIdempotencyKeySha256().equals(value.getOriginalIdempotencyKeySha256())
                || !claim.getOriginalScopedRequestSha256().equals(value.getOriginalScopedRequestSha256())
                || !claim.getCanonicalAcceptedBodySha256().equals(sha(value.getCanonicalOriginalAcceptedBody()))
                || !claim.getAcceptedRefSha256().equals(sha(value.getAccepted().getCanonicalImmutableRef()))
                || claim.hasTerminalRefSha256() != value.hasTerminal()
                || (value.hasTerminal() && !claim.getTerminalRefSha256().equals(
                        sha(value.getTerminal().getCanonicalImmutableRef())))
                || claim.hasOriginalReplayValidThrough() != value.hasOriginalReplayValidThrough()
                || (value.hasOriginalReplayValidThrough()
                    && !claim.getOriginalReplayValidThrough().equals(value.getOriginalReplayValidThrough()))
                || claim.getSealedToken().isEmpty() || claim.getSealedToken().size() > MAX_FRAME) throw invalid();
        issuer.requireSameActor(claim.getOriginalIssuer());
        intendedProvider.requireSameActor(claim.getIntendedProvider());
    }

    /** Exact original immutable frame after fresh current role8 re-selection, never generic GET. */
    public static final class VerifiedAcceptedFrame implements AcceptedFrameRead {
        private final VerifiedAcceptance original;
        private final QueryJournalAcceptedFrameObservation observation;
        private final MetaCallDeadline workflow;
        private final ReadObservationChecks.ProofExpiry expiry;

        private VerifiedAcceptedFrame(VerifiedAcceptance original, QueryJournalAcceptedFrameObservation observation,
                MetaCallDeadline workflow, ReadObservationChecks.ProofExpiry expiry) {
            this.original = original;
            this.observation = observation;
            this.workflow = workflow;
            this.expiry = expiry;
        }

        public QueryJournalAcceptedRecordCodec.AcceptedRecord record() { return original.record(); }
        public QueryJournalAcceptedFrameObservation observation() { return observation.toBuilder().build(); }

        /** Only a query ID receipt coupled to a live same-revision provider selection yields write objects. */
        public Optional<QueryJournalWrite.Originals> committedWriteOriginals(MetaCallDeadline sameWorkflow)
                throws IOException {
            requireLive(sameWorkflow);
            var write = original.committedWrite(sameWorkflow);
            if (write.isEmpty()) return Optional.empty();
            if (!observation.hasWriteFrames()) throw invalid();
            return Optional.of(write.orElseThrow().originals(record(), observation.getWriteFrames(),
                    observation.getProviderPolicy().getMaximumEventBytes()));
        }

        /** Exact shorter of both selected proof budgets and the original workflow for provider I/O. */
        public long remainingNanos(MetaCallDeadline sameWorkflow) {
            requireLive(sameWorkflow);
            long workflowRemaining = workflow.remainingNanos();
            Instant wallNow = Instant.now();
            long now = System.nanoTime();
            long remaining = Math.min(workflowRemaining, Math.min(original.expiry.remainingNanos(wallNow, now),
                    expiry.remainingNanos(wallNow, now)));
            if (remaining <= 0) throw invalid();
            return remaining;
        }

        public void requireLive(MetaCallDeadline sameWorkflow) {
            original.requireLive(sameWorkflow);
            if (workflow != sameWorkflow || !expiry.live(Instant.now(), System.nanoTime())) throw invalid();
            workflow.requireLive();
        }
    }

    /** Redeem the exact short-lived original role4 claim through current role8. */
    public AcceptedFrameRead redeemAcceptedFrame(VerifiedAcceptance original,
            SourceAuthorityActorClient.VerifiedCurrentActor currentProvider, Instant deadline,
            MetaCallDeadline workflow) throws IOException {
        original.requireLive(workflow);
        currentProvider.require(channel, route, ROLE, workflow);
        var expected = original.observation;
        var claim = expected.getFrameClaim();
        currentProvider.requireSameActor(claim.getIntendedProvider());
        workflow.limit(deadline);
        long started = System.nanoTime();
        var response = MetaClient.unary(channel, FRAME, ReadQueryJournalAcceptedFrameRequest.newBuilder()
                .setOriginalClaim(claim)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build(), MAX_FRAME, workflow);
        if (response.hasUnavailable()) return unavailable(response.getUnavailable());
        if (!response.hasObservation()) throw invalid();
        var value = response.getObservation();
        if (!value.hasSourceRoute() || !value.hasExecutionRoute() || !value.hasApplied() || !value.hasObservedAt()
                || !value.hasObservationExpiresAt() || !value.hasAccepted() || !value.hasProviderPolicy()
                || !value.getSourceRoute().equals(expected.getSourceRoute())
                || !value.getCanonicalOriginalAcceptedBody().equals(expected.getCanonicalOriginalAcceptedBody())
                || value.getPrimaryRevision() != expected.getPrimaryRevision()
                || !MetaWireCodec.covers(expected.getApplied(), value.getApplied())
                || !value.getAccepted().equals(expected.getAccepted()) || value.hasTerminal() != expected.hasTerminal()
                || (expected.hasTerminal() && !value.getTerminal().equals(expected.getTerminal()))) throw invalid();
        var cap = readExpiry(value.getExecutionRoute(), value.getApplied(), value.hasPrimaryRevision(),
                value.getPrimaryRevision(), value.getObservedAt(), value.getObservationExpiresAt(),
                deadline, workflow, started);
        if (cap.wallExpiry().isAfter(original.expiry.wallExpiry())) throw invalid();
        requireHorizon(original.record(), value.hasOriginalReplayValidThrough(), value.getOriginalReplayValidThrough(),
                cap, claim.getTerminalAudit());
        var policy = value.getProviderPolicy();
        requireProviderPolicy(policy);
        if (policy.getMaximumEventBytes() != expected.getMaximumEventBytes()) throw invalid();
        var selected = new VerifiedAcceptedFrame(original, value, workflow, cap);
        selected.requireLive(workflow);
        return selected;
    }

    private ReadObservationChecks.ProofExpiry readExpiry(ReadRoute selectedRoute,
            RaftLogId applied, boolean hasRevision, long revision, AnchorInstant observedAt,
            AnchorInstant expiresAt, Instant deadline, MetaCallDeadline workflow, long started) {
        Instant observed = ReadObservationChecks.requireCut(route, selectedRoute, applied, hasRevision, revision,
                observedAt, deadline);
        Instant expiry = ReadObservationChecks.requireExpiry(observed, expiresAt, deadline,
                INVALID_OBSERVATION);
        var cap = ReadObservationChecks.ProofExpiry.from(started, observed, expiry, Instant.now(),
                workflow.remainingNanos());
        if (!cap.live(Instant.now(), System.nanoTime())) throw invalid();
        return cap;
    }

    private static void requireProviderPolicy(
            org.pangrova.protocol.meta.v1.QueryJournalProviderPolicyObservation policy) {
        switch (policy.getProvider()) {
            case S3, OSS -> { }
            case PROVIDER_UNSPECIFIED, UNRECOGNIZED -> throw invalid();
            default -> throw invalid();
        }
        if (!policy.hasMaximumEventBytes()
                || policy.getMaximumEventBytes() <= 0 || policy.getMaximumEventBytes() > Integer.MAX_VALUE
                || policy.getExactKeyPrefix().isBlank()) throw invalid();
        SourceAuthorityChecks.digest(policy.getProviderPolicySha256());
        SourceAuthorityChecks.digest(policy.getProviderAcceptanceSha256());
        SourceAuthorityChecks.digest(policy.getSignerSha256());
        SourceAuthorityChecks.digest(policy.getProviderScopeSha256());
    }

    private static void requireHorizon(QueryJournalAcceptedRecordCodec.AcceptedRecord record, boolean hasHorizon,
            AnchorInstant horizon, ReadObservationChecks.ProofExpiry cap, boolean terminalAudit) {
        var expected = record.replayValidThrough();
        if (hasHorizon != expected.isPresent() || (expected.isPresent()
                && (!ReadObservationChecks.requireInstant(horizon, INVALID_OBSERVATION).equals(expected.get())
                || (!terminalAudit && cap.wallExpiry().isAfter(expected.get()))))) {
            throw invalid();
        }
    }

    private void requireSameGroup(ReadRoute source) {
        if (!source.getScopeId().equals(SOURCE_SCOPE)
                || !source.getClusterIncarnation().equals(route.getClusterIncarnation())
                || !source.getGroupId().equals(route.getGroupId())) throw invalid();
    }

    private static ByteString digest(String value) {
        return ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(value));
    }

    private static ByteString sha(ByteString value) {
        return digest(org.pangrova.common.crypto.Sha256Digests.sha256Hex(value.toByteArray()));
    }

    private QueryJournalMutationRequest request(EncodedJournalIntent original) {
        var action = QueryJournalAction.forNumber(original.action());
        var envelope = original.envelope();
        var request = QueryJournalMutationRequest.newBuilder().setRoute(route).setOperationId(original.operationId())
                .setIntentSha256(original.intentSha256())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(original.originalDeadline()));
        return switch (action) {
            case QUERY_JOURNAL_ACTION_RESERVE -> request.setReserve(envelope).build();
            case QUERY_JOURNAL_ACTION_RESERVE_WRITE -> request.setReserveWrite(envelope).build();
            case QUERY_JOURNAL_ACTION_START -> request.setStart(envelope).build();
            case QUERY_JOURNAL_ACTION_ACK -> request.setAck(envelope).build();
            case QUERY_JOURNAL_ACTION_VERIFY -> request.setVerify(envelope).build();
            case QUERY_JOURNAL_ACTION_COMMIT -> request.setCommit(envelope).build();
            case QUERY_JOURNAL_ACTION_RESERVE_TERMINAL -> request.setReserveTerminal(envelope).build();
            case QUERY_JOURNAL_ACTION_START_TERMINAL -> request.setStartTerminal(envelope).build();
            case QUERY_JOURNAL_ACTION_ACK_TERMINAL -> request.setAckTerminal(envelope).build();
            case QUERY_JOURNAL_ACTION_VERIFY_TERMINAL -> request.setVerifyTerminal(envelope).build();
            case QUERY_JOURNAL_ACTION_COMMIT_TERMINAL -> request.setCommitTerminal(envelope).build();
            default -> throw new IllegalArgumentException("Unsupported original journal action");
        };
    }

    private static QueryJournalMutationReceipt receipt(EncodedJournalIntent original, QueryJournalMutationReceipt r) {
        if (!r.getOperationId().equals(original.operationId()) || !r.getIntentSha256().equals(original.intentSha256())
                || !r.hasOriginalDeadline()
                || !r.getOriginalDeadline().equals(MetaWireCodec.encodeInstant(original.originalDeadline()))
                || !r.hasAppliedRevision() || r.getAppliedRevision() == 0 || !r.hasProgress()
                || r.getProgress().getActionValue() != original.action()
                || !r.getProgress().getQueryId().equals(original.selector().queryId())
                || !r.getProgress().getEventId().equals(event(original.selector().eventId()))) throw invalid();
        SourceAuthorityChecks.digest(r.getProgress().getPrimarySha256());
        return r;
    }

    private static Unavailable unavailable(SourceAuthorityUnavailable value) {
        var reason = value.getReason();
        if (reason == SourceAuthorityUnavailable.Reason.REASON_UNSPECIFIED
                || reason == SourceAuthorityUnavailable.Reason.UNRECOGNIZED) throw invalid();
        return new Unavailable(reason);
    }

    private static ByteString event(UUID event) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(event.getMostSignificantBits())
                .putLong(event.getLeastSignificantBits()).array());
    }

    private static RuntimeException invalid() {
        return Status.DATA_LOSS.withDescription(INVALID_OBSERVATION).asRuntimeException();
    }
}
