package org.pangrova.metastore.client;

import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.GetWorkerResponse;
import org.pangrova.protocol.meta.v1.ListWorkersRequest;
import org.pangrova.protocol.meta.v1.ListWorkersResponse;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationRequest;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationResponse;
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryResponse;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryResponse;
import org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerRequest;
import org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerResponse;
import org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerRequest;
import org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerResponse;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.WatchWorkersRequest;
import org.pangrova.protocol.meta.v1.WatchWorkersResponse;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerMutationResponse;
import org.pangrova.protocol.meta.v1.WorkerReadCut;
import org.pangrova.protocol.meta.v1.WorkerRegistryServiceGrpc;
import org.pangrova.protocol.meta.v1.WorkerWatchCursor;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** The private direct Registry RPC client, composed only from the sole MetaClient-owned channel. */
final class RegistryClient {
    private static final String INVALID_RESPONSE = "Registry response differs from exact request";
    private static final Duration CALL_CAP = Duration.ofSeconds(5);
    private static final Duration WATCH_CALL_CAP = Duration.ofSeconds(30);
    private static final int MAX_REGISTRATION_REQUEST = 5 * 1024 * 1024;
    private static final int MAX_CONTROL_FRAME = 16_384;
    private static final int MAX_SOFT_TELEMETRY_FRAME = 128 * 1024;
    static final int MAX_CHANNEL_MESSAGE_BYTES = RegistryReplyCodec.MAX_PAGE_BYTES;

    private static final MethodDescriptor<WorkerMutationRequest, WorkerMutationResponse> MUTATE_REGISTRATION =
            MetaWireCodec.boundedResponse(WorkerRegistryServiceGrpc.getMutateWorkerRegistrationMethod(),
                    WorkerMutationResponse.parser(), MAX_CONTROL_FRAME);
    private static final MethodDescriptor<WorkerMutationRequest, WorkerMutationResponse> MUTATE =
            MetaWireCodec.boundedResponse(
            WorkerRegistryServiceGrpc.getMutateWorkerMethod(), WorkerMutationResponse.parser(), MAX_CONTROL_FRAME);
    private static final MethodDescriptor<ResolveWorkerOperationRequest, ResolveWorkerOperationResponse> RESOLVE =
            MetaWireCodec.boundedResponse(WorkerRegistryServiceGrpc.getResolveWorkerOperationMethod(),
                    ResolveWorkerOperationResponse.parser(), MAX_CONTROL_FRAME);
    private static final MethodDescriptor<VerifyWorkerTelemetryPeerRequest, VerifyWorkerTelemetryPeerResponse>
            TELEMETRY_PEER = MetaWireCodec.boundedResponse(
                    WorkerRegistryServiceGrpc.getVerifyWorkerTelemetryPeerMethod(),
                    VerifyWorkerTelemetryPeerResponse.parser(), MAX_CONTROL_FRAME);
    private static final MethodDescriptor<VerifyWorkerPrivatePeerRequest, VerifyWorkerPrivatePeerResponse>
            PRIVATE_PEER = MetaWireCodec.boundedResponse(WorkerRegistryServiceGrpc.getVerifyWorkerPrivatePeerMethod(),
                    VerifyWorkerPrivatePeerResponse.parser(), MAX_CONTROL_FRAME);
    private static final MethodDescriptor<GetWorkerRequest, GetWorkerResponse> GET = MetaWireCodec.boundedResponse(
            WorkerRegistryServiceGrpc.getGetWorkerMethod(), GetWorkerResponse.parser(), MAX_CHANNEL_MESSAGE_BYTES);
    private static final MethodDescriptor<ReportWorkerSoftTelemetryRequest, ReportWorkerSoftTelemetryResponse>
            REPORT_SOFT_TELEMETRY = MetaWireCodec.boundedResponse(
            WorkerRegistryServiceGrpc.getReportWorkerSoftTelemetryMethod(),
            ReportWorkerSoftTelemetryResponse.parser(), MAX_CONTROL_FRAME);
    private static final MethodDescriptor<ReadWorkerSoftTelemetryRequest, ReadWorkerSoftTelemetryResponse>
            READ_SOFT_TELEMETRY = MetaWireCodec.boundedResponse(
            WorkerRegistryServiceGrpc.getReadWorkerSoftTelemetryMethod(),
            ReadWorkerSoftTelemetryResponse.parser(), MAX_SOFT_TELEMETRY_FRAME);
    private static final MethodDescriptor<ListWorkersRequest, ListWorkersResponse> LIST = MetaWireCodec.boundedResponse(
            WorkerRegistryServiceGrpc.getListWorkersMethod(), ListWorkersResponse.parser(), MAX_CHANNEL_MESSAGE_BYTES);
    private static final MethodDescriptor<WatchWorkersRequest, WatchWorkersResponse> WATCH =
            MetaWireCodec.boundedResponse(
            WorkerRegistryServiceGrpc.getWatchWorkersMethod(), WatchWorkersResponse.parser(),
            MAX_CHANNEL_MESSAGE_BYTES);

    private final Channel channel;

    private final MetaClientChannel transport;

    RegistryClient(MetaClientChannel transport) {
        this.transport = Objects.requireNonNull(transport);
        channel = transport.channel();
    }

    WorkerMutationRequest prepareMutation(MetaRoute route, WorkerMutationRequest request) {
        RegistryReplyCodec.requireRoute(route, request.getRoute(), request.getAbsoluteDeadline());
        requireWire(request, registrationMutation(request) ? MAX_REGISTRATION_REQUEST : MAX_CONTROL_FRAME);
        return RegistryReplyCodec.prepare(request);
    }

    WorkerMutationResponse mutate(MetaRoute route, WorkerMutationRequest request, Runnable onDispatch) {
        var absolute = RegistryReplyCodec.requireRoute(route, request.getRoute(), request.getAbsoluteDeadline());
        var deadline = MetaCallDeadline.start(absolute, CALL_CAP);
        boolean registration = registrationMutation(request);
        requireWire(request, registration ? MAX_REGISTRATION_REQUEST : MAX_CONTROL_FRAME);
        RegistryReplyCodec.mutationRequest(request);
        // A lease can outlive a connection. Only the handoff below can create an unresolved mutation.
        if (request.hasRenew() || request.hasBeginDrain() || request.hasUnregister()) {
            transport.awaitReady(deadline);
        }
        var method = registration ? MUTATE_REGISTRATION : MUTATE;
        return MetaUnaryInvoker.invoke(channel, method, request, deadline, onDispatch, INVALID_RESPONSE,
                response -> RegistryReplyCodec.mutation(request, response));
    }

    private static boolean registrationMutation(WorkerMutationRequest request) {
        return switch (request.getActionCase()) {
            case REGISTER, REFRESH, REPLACE -> true;
            case RENEW, MARK_READY, BEGIN_DRAIN, UNREGISTER -> false;
            default -> throw Status.INVALID_ARGUMENT.withDescription("Missing Worker mutation action")
                    .asRuntimeException();
        };
    }

    ResolveWorkerOperationResponse resolve(MetaRoute route, ResolveWorkerOperationRequest request) {
        var absolute = RegistryReplyCodec.requireRoute(route, request.getRoute(), request.getAbsoluteDeadline());
        var deadline = MetaCallDeadline.start(absolute, CALL_CAP);
        requireWire(request, MAX_CONTROL_FRAME);
        WorkerRegistryIntentCodec.requireOpaque(request.getOperationId());
        WorkerRegistryIntentCodec.requireDigest(request.getIntentSha256());
        transport.awaitReady(deadline);
        return unary(RESOLVE, request, deadline, response -> RegistryReplyCodec.resolve(request, response));
    }

    WorkerTelemetryVerification verifyTelemetryPeer(MetaRoute route, VerifyWorkerTelemetryPeerRequest request) {
        var absolute = RegistryReplyCodec.requireRoute(route, request.getRoute(), request.getAbsoluteDeadline());
        var deadline = MetaCallDeadline.start(absolute, CALL_CAP);
        requireWire(request, MAX_CONTROL_FRAME);
        WorkerRegistryIntentCodec.requireDigest(request.getOriginalLeafSha256());
        WorkerRegistryIntentCodec.identity(request.getExpected());
        var verified = unary(TELEMETRY_PEER, request, deadline,
                response -> RegistryReplyCodec.telemetryPeer(request, response));
        if (verified.hasUnavailable()) return new WorkerTelemetryVerification.Unavailable(verified.getUnavailable());
        var grant = verified.getGrant();
        deadline.limit(MetaWireCodec.decodeInstant(grant.getCut().getExpiresAt()));
        deadline.limit(MetaWireCodec.decodeInstant(grant.getLease().getCommittedExpiresAt()));
        return new WorkerTelemetryVerification.Verified(grant, deadline);
    }

    WorkerPrivatePeerVerification verifyPrivatePeer(MetaRoute route, CoordinatorProcessFence expectedCoordinator,
            VerifyWorkerPrivatePeerRequest request) {
        var absolute = RegistryReplyCodec.requireRoute(route, request.getRoute(), request.getAbsoluteDeadline());
        var deadline = MetaCallDeadline.start(absolute, CALL_CAP);
        requireWire(request, MAX_CONTROL_FRAME);
        CoordinatorMembershipIntentCodec.requireFence(expectedCoordinator);
        CoordinatorMembershipIntentCodec.nonzeroDigest(request.getOriginalLeafSha256());
        if (request.hasExpected()) WorkerRegistryIntentCodec.identity(request.getExpected());
        switch (request.getPurpose()) {
            case WORKER_PRIVATE_PEER_PURPOSE_EXISTING_FILE_CUSTODY,
                    WORKER_PRIVATE_PEER_PURPOSE_EXISTING_NATIVE_STAGE -> { }
            case WORKER_PRIVATE_PEER_PURPOSE_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("invalid private Worker peer purpose");
            default -> throw new IllegalArgumentException("invalid private Worker peer purpose");
        }
        var response = unary(PRIVATE_PEER, request, deadline,
                result -> RegistryReplyCodec.privatePeer(expectedCoordinator, request, result));
        if (response.hasUnavailable()) {
            return new WorkerPrivatePeerVerification.Unavailable(response.getUnavailable());
        }
        var observation = response.getObservation();
        deadline.limit(MetaWireCodec.decodeInstant(observation.getCut().getExpiresAt()));
        deadline.limit(MetaWireCodec.decodeInstant(observation.getLease().getCommittedExpiresAt()));
        return new WorkerPrivatePeerVerification.Verified(observation, deadline);
    }

    ReportWorkerSoftTelemetryResponse reportSoftTelemetry(MetaRoute route, ReportWorkerSoftTelemetryRequest request) {
        var absolute = RegistryReplyCodec.requireRoute(route, request.getRoute(), request.getAbsoluteDeadline());
        var deadline = MetaCallDeadline.start(absolute, CALL_CAP);
        requireWire(request, MAX_SOFT_TELEMETRY_FRAME);
        require(request.hasExpected() && request.hasSample(),
                "Worker soft telemetry requires exact fence and sample");
        WorkerRegistryIntentCodec.requireFence(request.getExpected());
        WorkerSoftTelemetryCodec.requireSample(request.getSample());
        return unary(REPORT_SOFT_TELEMETRY, request, deadline,
                response -> RegistryReplyCodec.reportSoftTelemetry(request, response));
    }

    ReadWorkerSoftTelemetryResponse readSoftTelemetry(MetaRoute route, ReadWorkerSoftTelemetryRequest request) {
        var absolute = RegistryReplyCodec.requireRoute(route, request.getRoute(), request.getAbsoluteDeadline());
        var deadline = MetaCallDeadline.start(absolute, CALL_CAP);
        requireWire(request, MAX_CONTROL_FRAME);
        requireWorkerId(request.getWorkerId());
        return unary(READ_SOFT_TELEMETRY, request, deadline,
                response -> RegistryReplyCodec.readSoftTelemetry(request, response));
    }

    private static void requireWorkerId(String id) {
        require(!id.isBlank() && id.codePointCount(0, id.length()) <= 128 && id.indexOf(0) < 0
                && StandardCharsets.UTF_8.newEncoder().canEncode(id), "invalid Worker point identity");
    }

    GetWorkerResponse get(MetaRoute route, GetWorkerRequest request) {
        var absolute = RegistryReplyCodec.requireRoute(route, request.getRoute(), request.getAbsoluteDeadline());
        var deadline = MetaCallDeadline.start(absolute, CALL_CAP);
        requireWire(request, MAX_CONTROL_FRAME);
        String id = request.getWorkerId();
        requireWorkerId(id);
        if (request.hasExpected()) {
            WorkerRegistryIntentCodec.requireFence(request.getExpected());
            require(request.getExpected().getIdentity().getWorkerId().equals(id), "different expected Worker identity");
        }
        if (request.hasMinimumApplied()) MetaWireCodec.requireLog(request.getMinimumApplied());
        return unary(GET, request, deadline, response -> RegistryReplyCodec.point(request, response));
    }

    RegistryListSession list(MetaRoute route, ListWorkersRequest request, int maxRosterMembers) {
        var absolute = RegistryReplyCodec.requireRoute(route, request.getRoute(), request.getAbsoluteDeadline());
        var deadline = MetaCallDeadline.start(absolute, CALL_CAP);
        requireWire(request, MAX_CONTROL_FRAME);
        require(request.hasFresh() && request.hasMaxMembers() && request.hasMaxResponseBytes() && maxRosterMembers > 0,
                "List must begin with exact fresh bounded roster");
        RegistryReplyCodec.requirePageLimits(request.getMaxMembers(), request.getMaxResponseBytes());
        if (request.hasMinimumApplied()) MetaWireCodec.requireLog(request.getMinimumApplied());
        return new ListSession(request, deadline, maxRosterMembers);
    }

    RegistryWatchSession watch(MetaRoute route, WatchWorkersRequest request) {
        var absolute = RegistryReplyCodec.requireRoute(route, request.getRoute(), request.getAbsoluteDeadline());
        var deadline = MetaCallDeadline.start(absolute, WATCH_CALL_CAP);
        requireWire(request, MAX_CONTROL_FRAME);
        require(request.hasCursor() && request.hasMaxEvents() && request.hasMaxResponseBytes(),
                "invalid Watch request");
        RegistryReplyCodec.requirePageLimits(request.getMaxEvents(), request.getMaxResponseBytes());
        WorkerWatchCursor cursor = request.getCursor();
        require(cursor.hasRoute() && cursor.getRoute().equals(request.getRoute()) && cursor.hasGeneration()
                && cursor.getGeneration() != 0 && cursor.hasActivationVersion()
                && cursor.getActivationVersion() != 0 && cursor.hasApplied(), "invalid prior Watch cursor");
        MetaWireCodec.requireLog(cursor.getApplied());
        RegistryReplyCodec.requireToken(cursor.getSealedToken());
        if (cursor.hasAfter()) {
            RegistryReplyCodec.requirePosition(cursor.getAfter());
            require(MetaWireCodec.covers(cursor.getAfter().getProducingLog(), cursor.getApplied()),
                    "Watch cursor beyond prior applied cut");
        }
        var call = channel.newCall(WATCH, CallOptions.DEFAULT.withDeadlineAfter(deadline.remainingNanos(),
                TimeUnit.NANOSECONDS));
        try {
            var responses = ClientCalls.blockingServerStreamingCall(call, request);
            return new WatchSession(request, deadline, call, responses);
        } catch (RuntimeException failure) {
            call.cancel("Registry Watch could not start", failure);
            throw failure;
        }
    }

    private <Q extends Message, S extends Message> S unary(MethodDescriptor<Q, S> method, Q request,
            MetaCallDeadline deadline, Consumer<S> validate) {
        S result = MetaUnaryInvoker.invoke(channel, method, request, deadline, INVALID_RESPONSE, validate);
        try {
            if (result instanceof GetWorkerResponse point && point.hasObservation()) {
                RegistryReplyCodec.requireLiveCut(point.getObservation().getCut());
            }
            if (result instanceof ResolveWorkerOperationResponse receipt && receipt.hasAbsent()) {
                RegistryReplyCodec.requireLiveCut(receipt.getAbsent().getCut());
            }
            if (result instanceof VerifyWorkerTelemetryPeerResponse telemetry) {
                RegistryReplyCodec.requireLiveTelemetryPeer(telemetry);
            }
            if (result instanceof VerifyWorkerPrivatePeerResponse peer && peer.hasObservation()) {
                RegistryReplyCodec.requireLivePrivatePeer(peer.getObservation());
            }
            return result;
        } catch (IllegalArgumentException failure) {
            throw Status.DATA_LOSS.withDescription(INVALID_RESPONSE).withCause(failure).asRuntimeException();
        }
    }

    private static void requireWire(Message request, int maxBytes) {
        MetaWireCodec.requireKnown(request);
        require(request.getSerializedSize() <= maxBytes, "Registry request exceeds method frame bound");
    }

    /** One selected server List handle, same immutable cut and original monotonic budget on every page. */
    final class ListSession implements RegistryListSession {
        private ListWorkersRequest next;
        private final MetaCallDeadline deadline;
        private final int maxRosterMembers;
        private final Set<String> seen = new HashSet<>();
        private WorkerReadCut cut;
        private MetaCallDeadline cutDeadline;
        private boolean closed;

        private ListSession(ListWorkersRequest request, MetaCallDeadline deadline, int maxRosterMembers) {
            next = request;
            this.deadline = deadline;
            this.maxRosterMembers = maxRosterMembers;
        }

        private ClientCall<ListWorkersRequest, ListWorkersResponse> inFlight;
        private boolean reading;

        @Override
        public ListWorkersResponse nextPage() {
            ListWorkersRequest request;
            ClientCall<ListWorkersRequest, ListWorkersResponse> call;
            synchronized (this) {
                if (closed || reading) throw new IllegalStateException("Registry List closed or already reading");
                request = next;
                try {
                    call = channel.newCall(LIST, CallOptions.DEFAULT.withDeadlineAfter(deadline.remainingNanos(),
                            TimeUnit.NANOSECONDS));
                } catch (RuntimeException failure) {
                    close();
                    throw failure;
                }
                inFlight = call;
                reading = true;
            }
            try {
                ListWorkersResponse raw = ClientCalls.blockingUnaryCall(call, request);
                deadline.requireLive();
                ListWorkersResponse response = RegistryReplyCodec.list(request, raw);
                synchronized (this) {
                    if (closed) throw Status.CANCELLED.asRuntimeException();
                    inFlight = null;
                    if (response.hasPage()) {
                        var page = response.getPage();
                        require(response.getSerializedSize() <= request.getMaxResponseBytes(),
                                "List response exceeds byte bound");
                        require(cut == null || cut.equals(page.getCut()), "List continuation returned another cut");
                        if (cut == null) {
                            cut = page.getCut();
                            cutDeadline = MetaCallDeadline.start(
                                    MetaWireCodec.decodeInstant(cut.getExpiresAt()), CALL_CAP);
                        }
                        cutDeadline.requireLive();
                        for (var m : page.getMembersList()) {
                            require(seen.size() < maxRosterMembers
                                    && seen.add(m.getRegistration().getIdentity().getWorkerId()),
                                    "List roster exceeded budget or repeated identity");
                        }
                        if (page.hasNextPageToken()) {
                            require(!request.hasPageToken() || !request.getPageToken().equals(page.getNextPageToken()),
                                    "List continuation made no progress");
                            next = request.toBuilder().setPageToken(page.getNextPageToken())
                                    .clearMinimumApplied().build();
                        } else close();
                    } else close();
                    deadline.requireLive();
                    if (response.hasPage()) {
                        cutDeadline.requireLive();
                        RegistryReplyCodec.requireLiveCut(response.getPage().getCut());
                    }
                    reading = false;
                    return response;
                }
            } catch (IllegalArgumentException failure) {
                close();
                throw Status.DATA_LOSS.withDescription("Invalid fixed Registry List page").withCause(failure)
                        .asRuntimeException();
            } catch (RuntimeException failure) {
                close();
                throw failure;
            }
        }

        @Override
        public void close() {
            ClientCall<ListWorkersRequest, ListWorkersResponse> cancel;
            synchronized (this) {
                closed = true;
                seen.clear();
                cancel = inFlight;
                inFlight = null;
            }
            if (cancel != null) cancel.cancel("Registry List closed", null);
        }

    }

    /** Bounded gRPC stream; acknowledge only after the caller applied a complete page. */
    static final class WatchSession implements RegistryWatchSession {
        private final WatchWorkersRequest request;
        private final MetaCallDeadline deadline;
        private final ClientCall<WatchWorkersRequest, WatchWorkersResponse> call;
        private final Iterator<WatchWorkersResponse> responses;
        private WorkerWatchCursor accepted;
        private WorkerWatchCursor pending;
        private WorkerReadCut previousCut;
        private WorkerReadCut pendingCut;
        private MetaCallDeadline cutDeadline;
        private boolean closed;

        private WatchSession(WatchWorkersRequest request, MetaCallDeadline deadline,
                             ClientCall<WatchWorkersRequest, WatchWorkersResponse> call,
                             Iterator<WatchWorkersResponse> responses) {
            this.request = request;
            this.deadline = deadline;
            this.call = call;
            this.responses = responses;
            accepted = request.getCursor();
        }

        private boolean reading;

        @Override
        public WatchWorkersResponse nextPage() {
            synchronized (this) {
                if (closed || pending != null || reading) {
                    throw new IllegalStateException("Watch closed, busy or last page unacknowledged");
                }
                reading = true;
            }
            try {
                deadline.requireLive();
                if (!responses.hasNext()) {
                    throw Status.UNAVAILABLE.withDescription("Watch ended; resume only from last applied cursor")
                            .asRuntimeException();
                }
                WatchWorkersResponse raw = responses.next();
                synchronized (this) {
                    if (closed) throw Status.CANCELLED.asRuntimeException();
                    WatchWorkersResponse response = RegistryReplyCodec.watch(request, accepted, raw, previousCut);
                    deadline.requireLive();
                    if (response.hasPage()) {
                        require(response.getSerializedSize() <= request.getMaxResponseBytes(),
                                "Watch response exceeds bound");
                        pending = response.getPage().getNext();
                        pendingCut = response.getPage().getCut();
                        if (!pendingCut.equals(previousCut)) {
                            cutDeadline = MetaCallDeadline.start(
                                    MetaWireCodec.decodeInstant(pendingCut.getExpiresAt()), WATCH_CALL_CAP);
                        }
                        cutDeadline.requireLive();
                    } else close();
                    reading = false;
                    return response;
                }
            } catch (IllegalArgumentException failure) {
                close();
                throw Status.DATA_LOSS.withDescription("Invalid Registry Watch page").withCause(failure)
                        .asRuntimeException();
            } catch (RuntimeException failure) {
                close();
                throw failure;
            }
        }

        @Override
        public synchronized void acknowledge(WorkerWatchCursor cursor) {
            if (closed || reading || pending == null || !pending.equals(cursor)) {
                close();
                throw new IllegalArgumentException("Watch ack does not match last complete page");
            }
            try {
                deadline.requireLive();
                cutDeadline.requireLive();
                RegistryReplyCodec.requireLiveCut(pendingCut);
                accepted = pending;
                previousCut = pendingCut;
                pending = null;
                pendingCut = null;
            } catch (RuntimeException failure) {
                close();
                throw failure;
            }
        }

        @Override
        public synchronized WorkerWatchCursor lastApplied() { return accepted; }

        @Override
        public void close() {
            synchronized (this) {
                if (closed) return;
                closed = true;
                pending = null;
                pendingCut = null;
            }
            call.cancel("Registry Watch closed", null);
        }

    }
}
