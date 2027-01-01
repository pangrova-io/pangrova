package org.pangrova.server.coordinator.http.endpoint;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import java.io.IOException;
import java.io.InputStream;
import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

import com.google.protobuf.InvalidProtocolBufferException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;
import org.pangrova.coordinator.generation.GenerationMultipartEndpoint;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.protocol.rest.task.GenerationMultipartWire;
import org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange;
import org.pangrova.protocol.catalog.LanceOfficialIndexCommandProof;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexCommandProof;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.http.OrdinaryPublicationProofRequest;
import org.pangrova.protocol.http.OriginalOrdinaryPublicationProof;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.http.TaskStatusAck;
import org.pangrova.protocol.rest.task.TaskFileCustodyWire;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.TaskStatusWire;

/**
 * JAX-RS resource for task status reporting from Workers.
 * Delegates to {@link TaskStatusReceiver}.
 */
@Path("/v1/task")
@Produces(TaskStatusWire.MEDIA_TYPE)
@Consumes(TaskStatusWire.MEDIA_TYPE)
public final class CoordinatorTaskResource {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(CoordinatorTaskResource.class);

    private final TaskStatusReceiver receiver;

    private final Optional<FileCustody> custody;

    /** Only the live owner of the original entered task may attest a retained history read. */
    @FunctionalInterface
    public interface HistoryTaskProof {
        TaskFileCustodyReply prove(WorkerExecutionIdentity worker, TaskFileCustodyRequest proof);
    }

    @FunctionalInterface
    public interface HistoryObservation {
        void confirm(String workerId, WorkerExecutionIdentity peer, com.google.protobuf.ByteString commandSha256);
    }

    public record HistoryProof(HistoryTaskProof tasks, HistoryObservation observations) {
        public HistoryProof {
            Objects.requireNonNull(tasks);
            Objects.requireNonNull(observations);
        }
    }

    /**
     * An explicitly qualified ordinary-write deployment maps its authenticated TLS peer
     * to its registered execution identity. Shared tokens or request-supplied identities are insufficient.
     */
    public record FileCustody(Function<X509Certificate, Optional<WorkerExecutionIdentity>> verifiedPeers,
            Optional<OrdinaryFileCustodyExchange> files,
            Optional<HistoryProof> history,
            Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads,
            Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange> icebergReads,
            Optional<GenerationMultipartEndpoint> multipart) {
        public FileCustody(Function<X509Certificate, Optional<WorkerExecutionIdentity>> verifiedPeers,
                OrdinaryFileCustodyExchange exchange) {
            this(verifiedPeers, Optional.of(exchange), Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.empty());
        }

        public FileCustody(Function<X509Certificate, Optional<WorkerExecutionIdentity>> verifiedPeers,
                OrdinaryFileCustodyExchange exchange,
                Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads) {
            this(verifiedPeers, Optional.of(exchange), Optional.empty(), paimonReads,
                    Optional.empty(), Optional.empty());
        }

        public FileCustody {
            Objects.requireNonNull(verifiedPeers);
            Objects.requireNonNull(files);
            Objects.requireNonNull(history);
            Objects.requireNonNull(paimonReads);
            Objects.requireNonNull(icebergReads);
            Objects.requireNonNull(multipart);
        }

        /** Require both a trusted deployment certificate binding and the same live registered process. */
        public static FileCustody registered(java.util.Map<String,
                org.pangrova.coordination.api.membership.WorkerRegistrationIdentity> enrollment,
                org.pangrova.persistence.coordination.api.membership.WorkerRegistry registry,
                java.time.Duration maxHeartbeatAge, OrdinaryFileCustodyExchange exchange) {
            return registered(enrollment, registry, maxHeartbeatAge, exchange, Optional.empty());
        }

        public static FileCustody registered(java.util.Map<String,
                org.pangrova.coordination.api.membership.WorkerRegistrationIdentity> enrollment,
                org.pangrova.persistence.coordination.api.membership.WorkerRegistry registry,
                java.time.Duration maxHeartbeatAge, OrdinaryFileCustodyExchange exchange,
                Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads) {
            return registered(enrollment, registry, maxHeartbeatAge, exchange, paimonReads, Optional.empty(),
                    Optional.empty());
        }

        public static FileCustody registered(java.util.Map<String,
                org.pangrova.coordination.api.membership.WorkerRegistrationIdentity> enrollment,
                org.pangrova.persistence.coordination.api.membership.WorkerRegistry registry,
                java.time.Duration maxHeartbeatAge, OrdinaryFileCustodyExchange exchange,
                Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads,
                Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange> icebergReads,
                Optional<GenerationMultipartEndpoint> multipart) {
            return services(enrollment, registry, maxHeartbeatAge, Optional.of(exchange), Optional.empty(),
                    paimonReads, icebergReads, multipart);
        }

        public static FileCustody services(java.util.Map<String,
                org.pangrova.coordination.api.membership.WorkerRegistrationIdentity> enrollment,
                org.pangrova.persistence.coordination.api.membership.WorkerRegistry registry,
                java.time.Duration maxHeartbeatAge, Optional<OrdinaryFileCustodyExchange> exchange,
                Optional<HistoryProof> history,
                Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads,
                Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange> icebergReads,
                Optional<GenerationMultipartEndpoint> multipart) {
            return new FileCustody(new RegisteredWorkerCertificates(enrollment, registry, maxHeartbeatAge),
                    exchange, history, paimonReads, icebergReads, multipart);
        }

        private OrdinaryFileCustodyExchange requireFiles() {
            return files.orElseThrow(jakarta.ws.rs.ServiceUnavailableException::new);
        }

        /** Recheck live registration for each journal operation, including completion and readback. */
        public byte[] generationMultipart(X509Certificate peer, InputStream body) throws IOException {
            if (!(verifiedPeers instanceof RegisteredWorkerCertificates registered)) {
                throw new jakarta.ws.rs.ForbiddenException();
            }
            var identity = registered.registration(Objects.requireNonNull(peer))
                    .orElseThrow(jakarta.ws.rs.ForbiddenException::new);
            byte[] payload = body.readNBytes(GenerationMultipartWire.MAX_BYTES + 1);
            if (payload.length > GenerationMultipartWire.MAX_BYTES) {
                throw new jakarta.ws.rs.WebApplicationException(Response.Status.REQUEST_ENTITY_TOO_LARGE);
            }
            return multipart.orElseThrow(() -> new IllegalStateException("No generation control owner"))
                    .exchange(identity, payload);
        }

        /** Only the already authenticated registered Worker may reopen its original metadata member. */
        public org.pangrova.protocol.http.IcebergOriginalReadReply readIceberg(X509Certificate peer, InputStream body)
                throws IOException {
            if (!(verifiedPeers instanceof RegisteredWorkerCertificates registered)) {
                throw new jakarta.ws.rs.ForbiddenException();
            }
            var identity = registered.registration(Objects.requireNonNull(peer))
                    .orElseThrow(jakarta.ws.rs.ForbiddenException::new);
            var reads = icebergReads.orElseThrow(() -> new IllegalStateException("No original Iceberg read role"));
            int maximum = org.pangrova.protocol.rest.task.IcebergOriginalReadWire.MAX_REQUEST_BYTES;
            var payload = body.readNBytes(maximum + 1);
            if (payload.length > maximum) {
                throw new jakarta.ws.rs.WebApplicationException(Response.Status.REQUEST_ENTITY_TOO_LARGE);
            }
            var request = org.pangrova.protocol.http.IcebergOriginalReadRequest.parseFrom(payload);
            if (!java.security.MessageDigest.isEqual(payload, request.toByteArray())) {
                throw new IllegalArgumentException("Original Iceberg read requires canonical request bytes");
            }
            return reads.apply(identity, request);
        }

        /** No request field is used to choose the Worker registration or source authority. */
        public org.pangrova.protocol.http.PaimonOriginalReadReply readPaimon(X509Certificate peer, InputStream body)
                throws IOException {
            if (!(verifiedPeers instanceof RegisteredWorkerCertificates registered)) {
                throw new jakarta.ws.rs.ForbiddenException();
            }
            var identity = registered.registration(Objects.requireNonNull(peer))
                    .orElseThrow(jakarta.ws.rs.ForbiddenException::new);
            var reads = paimonReads.orElseThrow(() -> new IllegalStateException("No original Paimon read role"));
            int maximum = org.pangrova.protocol.rest.task.PaimonOriginalReadWire.MAX_REQUEST_BYTES;
            var payload = body.readNBytes(maximum + 1);
            if (payload.length > maximum) {
                throw new jakarta.ws.rs.WebApplicationException(Response.Status.REQUEST_ENTITY_TOO_LARGE);
            }
            var request = org.pangrova.protocol.http.PaimonOriginalReadRequest.parseFrom(payload);
            if (!java.security.MessageDigest.isEqual(payload, request.toByteArray())) {
                throw new IllegalArgumentException("Original Paimon read requires canonical request bytes");
            }
            return reads.apply(identity, request);
        }

        /** The caller supplies the actual leaf from its authenticated TLS connection. */
        public TaskFileCustodyReply receive(X509Certificate peer, InputStream body) throws IOException {
            if (files.isEmpty() && history.isEmpty()) throw new jakarta.ws.rs.ServiceUnavailableException();
            var worker = verifiedPeers.apply(Objects.requireNonNull(peer))
                    .orElseThrow(jakarta.ws.rs.ForbiddenException::new);
            var payload = body.readNBytes(TaskFileCustodyWire.MAX_BODY_BYTES + 1);
            if (payload.length > TaskFileCustodyWire.MAX_BODY_BYTES) {
                throw new jakarta.ws.rs.WebApplicationException(Response.Status.REQUEST_ENTITY_TOO_LARGE);
            }
            var request = TaskFileCustodyRequest.parseFrom(payload);
            if (request.getRole() == TaskFileCustodyRequest.Role.HISTORY_READ) {
                var reader = history.orElseThrow(jakarta.ws.rs.ServiceUnavailableException::new);
                var proof = org.pangrova.protocol.rest.task.RealtimeHistoryTaskProofWire.require(request);
                return reader.tasks().prove(worker, proof);
            }
            return requireFiles().apply(worker, request);
        }

        /** The same trusted private listener supplies the actual registered process identity. */
        public OriginalOrdinaryPublicationProof reopenPublication(X509Certificate peer, InputStream body)
                throws IOException {
            var exchange = requireFiles();
            var worker = verifiedPeers.apply(Objects.requireNonNull(peer))
                    .orElseThrow(jakarta.ws.rs.ForbiddenException::new);
            int maximum = OrdinaryPublicationWire.MAX_REQUEST_BYTES + 1024;
            var payload = body.readNBytes(maximum + 1);
            if (payload.length > maximum) {
                throw new jakarta.ws.rs.WebApplicationException(Response.Status.REQUEST_ENTITY_TOO_LARGE);
            }
            return exchange.reopenPublication(worker, OrdinaryPublicationProofRequest.parseFrom(payload));
        }

        /** Only the actual enrolled certificate may reopen an already issued scalar SDK command. */
        public byte[] proveScalarIndex(X509Certificate peer, InputStream body) throws IOException {
            var exchange = requireFiles();
            if (!(verifiedPeers instanceof RegisteredWorkerCertificates registered)) {
                throw new jakarta.ws.rs.ForbiddenException();
            }
            var identity = registered.registration(Objects.requireNonNull(peer))
                    .orElseThrow(jakarta.ws.rs.ForbiddenException::new);
            var payload = body.readNBytes(LanceScalarIndexCommandProof.MAX_BODY_BYTES + 1);
            if (payload.length > LanceScalarIndexCommandProof.MAX_BODY_BYTES) {
                throw new jakarta.ws.rs.WebApplicationException(Response.Status.REQUEST_ENTITY_TOO_LARGE);
            }
            var original = RuntimeCommand.parseFrom(payload);
            if (!java.security.MessageDigest.isEqual(payload, original.toByteArray())) {
                throw new IllegalArgumentException("Scalar index proof requires canonical command bytes");
            }
            var selected = new LanceScalarIndexEvidence.Worker(identity.workerId(),
                    identity.admissionDomainId(), identity.incarnationId());
            return exchange.proveScalarIndex(selected, original).toByteArray();
        }

        /** Only the actual enrolled certificate may reopen an already issued official index SDK command. */
        public byte[] proveOfficialIndex(X509Certificate peer, InputStream body) throws IOException {
            var exchange = requireFiles();
            if (!(verifiedPeers instanceof RegisteredWorkerCertificates registered)) {
                throw new jakarta.ws.rs.ForbiddenException();
            }
            var identity = registered.registration(Objects.requireNonNull(peer))
                    .orElseThrow(jakarta.ws.rs.ForbiddenException::new);
            var payload = body.readNBytes(LanceOfficialIndexCommandProof.MAX_BODY_BYTES + 1);
            if (payload.length > LanceOfficialIndexCommandProof.MAX_BODY_BYTES) {
                throw new jakarta.ws.rs.WebApplicationException(Response.Status.REQUEST_ENTITY_TOO_LARGE);
            }
            var original = RuntimeCommand.parseFrom(payload);
            if (!java.security.MessageDigest.isEqual(payload, original.toByteArray())) {
                throw new IllegalArgumentException("Official index proof requires canonical command bytes");
            }
            var selected = new LanceOfficialIndexEvidence.Worker(identity.workerId(),
                    identity.admissionDomainId(), identity.incarnationId());
            return exchange.proveOfficialIndex(selected, original).toByteArray();
        }

        /** The digest resolves the exact retained command in memory, without forwarding an object roster. */
        byte[] confirmHistory(X509Certificate peer, InputStream body) throws IOException {
            var proof = history.orElseThrow(jakarta.ws.rs.ServiceUnavailableException::new);
            if (!(verifiedPeers instanceof RegisteredWorkerCertificates registered)) {
                throw new jakarta.ws.rs.ForbiddenException();
            }
            var identity = registered.registration(Objects.requireNonNull(peer))
                    .orElseThrow(jakarta.ws.rs.ForbiddenException::new);
            var digest = body.readNBytes(33);
            if (digest.length != 32) throw new IllegalArgumentException("Expected one history command SHA-256");
            proof.observations().confirm(identity.workerId(),
                    new WorkerExecutionIdentity(identity.admissionDomainId(), identity.incarnationId()),
                    com.google.protobuf.ByteString.copyFrom(digest));
            return digest;
        }

        /** The same trusted registered private mTLS port confirms only original event control. */
        public byte[] proveRealtimeEvent(X509Certificate peer, InputStream body) throws IOException {
            var exchange = requireFiles();
            if (!(verifiedPeers instanceof RegisteredWorkerCertificates registered)) {
                throw new jakarta.ws.rs.ForbiddenException();
            }
            var identity = registered.registration(Objects.requireNonNull(peer))
                    .orElseThrow(jakarta.ws.rs.ForbiddenException::new);
            final int maximum = 64 * 1024;
            var payload = body.readNBytes(maximum + 1);
            if (payload.length > maximum) {
                throw new jakarta.ws.rs.WebApplicationException(Response.Status.REQUEST_ENTITY_TOO_LARGE);
            }
            var original = RuntimeCommand.parseFrom(payload);
            if (!java.security.MessageDigest.isEqual(payload, original.toByteArray())) {
                throw new IllegalArgumentException("Realtime event proof requires canonical command bytes");
            }
            var selected = new WorkerExecutionIdentity(identity.admissionDomainId(), identity.incarnationId());
            return exchange.proveRealtimeEvent(identity.workerId(), selected, original).toByteArray();
        }

        /** Only original authenticated Worker joined candidate bytes reach the real final owner. */
        public org.pangrova.protocol.v2.PrepareDistributedWriteResult completePublication(
                X509Certificate peer, InputStream body) throws IOException {
            var exchange = requireFiles();
            var worker = verifiedPeers.apply(Objects.requireNonNull(peer))
                    .orElseThrow(jakarta.ws.rs.ForbiddenException::new);
            var payload = body.readNBytes(OrdinaryPublicationWire.MAX_SUBMISSION_BYTES + 1);
            if (payload.length > OrdinaryPublicationWire.MAX_SUBMISSION_BYTES) {
                throw new jakarta.ws.rs.WebApplicationException(Response.Status.REQUEST_ENTITY_TOO_LARGE);
            }
            return exchange.completePublication(worker,
                    org.pangrova.protocol.http.OrdinaryPublicationCandidateSubmission.parseFrom(payload));
        }
    }

    public CoordinatorTaskResource(TaskStatusReceiver receiver) {
        this(receiver, Optional.empty());
    }

    /** Installs only the ordinary deployment peer map supplied by its authenticated transport owner. */
    public CoordinatorTaskResource(TaskStatusReceiver receiver, Optional<FileCustody> custody) {
        this.custody = Objects.requireNonNull(custody);
        this.receiver = checkNotNull(receiver, "receiver must not be null");
    }

    /** One bounded operation on the original durable generation lease. */
    @POST
    @Path("/generation-multipart")
    public Response generationMultipart(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (custody.flatMap(FileCustody::multipart).isEmpty()) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).build();
        }
        if (!transport.isSecure() || !(transport.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain) || chain.length == 0) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        try {
            byte[] reply = custody.orElseThrow().generationMultipart(chain[0], body);
            return Response.ok(reply, TaskStatusWire.MEDIA_TYPE).build();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return multipartRejected(Response.Status.BAD_REQUEST, malformed);
        } catch (IllegalStateException unavailable) {
            return multipartRejected(Response.Status.CONFLICT, unavailable);
        }
    }

    private static Response multipartRejected(Response.Status status, Exception failure) {
        // Exception text may contain a signed URI or a provider receipt. Retain only the rejection site.
        var trace = failure.getStackTrace();
        LOG.warn("event=generation_multipart_rejected status={} type={} site={}", status.getStatusCode(),
                failure.getClass().getSimpleName(), trace.length == 0 ? "unknown" : trace[0].toString());
        return Response.status(status).build();
    }

    /** No deployment is admitted by default. File custody is never a progress or terminal status. */
    @POST
    @Path("/file-custody")
    public Response fileCustody(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (custody.isEmpty()) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).build();
        }
        var deployment = custody.orElseThrow();
        if (!transport.isSecure() || !(transport.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain) || chain.length == 0) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        try {
            var reply = deployment.receive(chain[0], body);
            return Response.ok(reply.toByteArray(), TaskStatusWire.MEDIA_TYPE).build();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        } catch (IllegalStateException unavailable) {
            return Response.status(Response.Status.CONFLICT).build();
        }
    }

    /** Independent format role, same private mTLS endpoint and admitted original task ownership. */
    @POST
    @Path("/paimon-original-read")
    public Response originalPaimonRead(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (custody.isEmpty() || custody.orElseThrow().paimonReads().isEmpty()) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).build();
        }
        if (!transport.isSecure() || !(transport.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain) || chain.length == 0) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        try {
            var reply = custody.orElseThrow().readPaimon(chain[0], body);
            return Response.ok(reply.toByteArray(), TaskStatusWire.MEDIA_TYPE).build();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        } catch (IllegalStateException unavailable) {
            return Response.status(Response.Status.CONFLICT).build();
        }
    }

    /** Same private registered mTLS listener, independent original Iceberg format read owner. */
    @POST
    @Path("/iceberg-original-read")
    public Response originalIcebergRead(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (custody.isEmpty() || custody.orElseThrow().icebergReads().isEmpty()) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).build();
        }
        if (!transport.isSecure() || !(transport.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain) || chain.length == 0) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        try {
            var reply = custody.orElseThrow().readIceberg(chain[0], body);
            return Response.ok(reply.toByteArray(), TaskStatusWire.MEDIA_TYPE).build();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        } catch (IllegalStateException unavailable) {
            return Response.status(Response.Status.CONFLICT).build();
        }
    }

    /** Existing mTLS registration and durable original invocation both have to agree. */
    @POST
    @Path("/ordinary-publication/proof")
    public Response ordinaryPublicationProof(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (custody.flatMap(FileCustody::files).isEmpty()) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).build();
        }
        if (!transport.isSecure() || !(transport.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain) || chain.length == 0) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        try {
            var reply = custody.orElseThrow().reopenPublication(chain[0], body);
            return Response.ok(reply.toByteArray(), TaskStatusWire.MEDIA_TYPE).build();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        } catch (SecurityException denied) {
            return Response.status(Response.Status.FORBIDDEN).build();
        } catch (IllegalStateException unavailable) {
            return Response.status(Response.Status.CONFLICT).build();
        }
    }

    /** Read-only original scalar command proof on the existing private registered mTLS listener. */
    @POST
    @Path("/scalar-index/proof")
    public Response scalarIndexProof(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (custody.flatMap(FileCustody::files).isEmpty()) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).build();
        }
        if (!transport.isSecure() || !(transport.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain) || chain.length == 0) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        try {
            var reply = custody.orElseThrow().proveScalarIndex(chain[0], body);
            return Response.ok(reply, TaskStatusWire.MEDIA_TYPE).build();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        } catch (SecurityException denied) {
            return Response.status(Response.Status.FORBIDDEN).build();
        } catch (IllegalStateException unavailable) {
            return Response.status(Response.Status.CONFLICT).build();
        }
    }

    /** Read-only original official index command proof on the existing private task listener. */
    @POST
    @Path("/official-index/proof")
    public Response officialIndexProof(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (custody.flatMap(FileCustody::files).isEmpty()) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).build();
        }
        if (!transport.isSecure() || !(transport.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain) || chain.length == 0) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        try {
            var reply = custody.orElseThrow().proveOfficialIndex(chain[0], body);
            return Response.ok(reply, TaskStatusWire.MEDIA_TYPE).build();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        } catch (SecurityException denied) {
            return Response.status(Response.Status.FORBIDDEN).build();
        } catch (IllegalStateException unavailable) {
            return Response.status(Response.Status.CONFLICT).build();
        }
    }

    /** Confirmation for a single read-only observation, independent of EVENT_TABLE publishing. */
    @POST
    @Path("/realtime-history/proof")
    public Response realtimeHistoryProof(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        return originalEventProof(body, context, transport, true);
    }

    /** Independent original event proof on the existing registered private mTLS listener. */
    @POST
    @Path("/realtime-event/proof")
    public Response realtimeEventProof(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        return originalEventProof(body, context, transport, false);
    }

    private Response originalEventProof(InputStream body, ContainerRequestContext context,
            HttpServletRequest transport, boolean historyRead) throws IOException {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (historyRead ? custody.flatMap(FileCustody::history).isEmpty() : custody.flatMap(FileCustody::files).isEmpty()) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).build();
        }
        if (!transport.isSecure() || !(transport.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain) || chain.length == 0) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        try {
            var reply = historyRead ? custody.orElseThrow().confirmHistory(chain[0], body)
                    : custody.orElseThrow().proveRealtimeEvent(chain[0], body);
            return Response.ok(reply, TaskStatusWire.MEDIA_TYPE).build();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        } catch (SecurityException denied) {
            return Response.status(Response.Status.FORBIDDEN).build();
        } catch (IllegalStateException unavailable) {
            return Response.status(Response.Status.CONFLICT).build();
        }
    }

    /** Actual joined metadata on the same authenticated registered Worker connection. */
    @POST
    @Path("/ordinary-publication/complete")
    public Response ordinaryPublicationComplete(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (custody.flatMap(FileCustody::files).isEmpty()) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).build();
        }
        if (!transport.isSecure() || !(transport.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain) || chain.length == 0) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        try {
            var reply = custody.orElseThrow().completePublication(chain[0], body);
            return Response.ok(reply.toByteArray(), TaskStatusWire.MEDIA_TYPE).build();
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        } catch (SecurityException denied) {
            return Response.status(Response.Status.FORBIDDEN).build();
        } catch (IllegalStateException unavailable) {
            return Response.status(Response.Status.CONFLICT).build();
        }
    }

    /** Accepts a Worker task status report and returns whether the Worker should continue. */
    @POST
    @Path("/status-report")
    public Response taskStatusReport(byte[] body) {
        TaskStatusReport report;
        try {
            report = TaskStatusWire.decode(body);
        } catch (InvalidProtocolBufferException | IllegalArgumentException invalid) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        }
        boolean accepted = receiver.onTaskStatus(report);
        var directive = accepted ? TaskStatusAck.Directive.CONTINUE : TaskStatusAck.Directive.STALE_REJECTED;
        if (!accepted && receiver.supersedesResultNotice(report)) {
            directive = TaskStatusAck.Directive.RETIRED_RESULT_NOTICE;
        }
        byte[] ack = TaskStatusAck.newBuilder().setTaskId(report.taskId()).setSequence(report.reportSequence())
                .setDirective(directive).build().toByteArray();
        return Response.ok(ack, TaskStatusWire.MEDIA_TYPE).build();
    }
}
