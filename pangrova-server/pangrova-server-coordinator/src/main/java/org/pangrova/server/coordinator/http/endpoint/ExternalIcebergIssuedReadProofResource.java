package org.pangrova.server.coordinator.http.endpoint;

import com.google.protobuf.InvalidProtocolBufferException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/** Optional Worker-only preflight. Instantiating this component cannot install a listener or dispatch a task. */
@Path(ExternalIcebergIssuedReadProofResource.PATH)
@Consumes(TaskStatusWire.MEDIA_TYPE)
public final class ExternalIcebergIssuedReadProofResource {
    public static final String PATH = "/v1/task/external-iceberg-read/proof";
    private static final String TLS_CERTIFICATES = "jakarta.servlet.request.X509Certificate";
    private static final int MAX_SEAL_BYTES = 64 * 1024;
    private final int privatePort;
    private final RegisteredWorkerCertificates enrollment;
    private final OriginalRead verifier;

    /** Checks only the admitted original registered peer and seal, without returning task or storage state. */
    @FunctionalInterface
    public interface OriginalRead {
        void requireOriginal(WorkerRegistrationIdentity peer, TaskAdmissionSealRequest seal) throws IOException;
    }

    /** An explicit existing private listener, enrollment and verifier are mandatory. */
    public ExternalIcebergIssuedReadProofResource(int privatePort,
            Map<String, WorkerRegistrationIdentity> enrollment, WorkerRegistry workers, Duration maxHeartbeatAge,
            OriginalRead verifier) {
        org.pangrova.common.validation.Preconditions.checkPort(privatePort, "Invalid private proof port");
        this.privatePort = privatePort;
        this.enrollment = new RegisteredWorkerCertificates(enrollment, workers, maxHeartbeatAge);
        this.verifier = Objects.requireNonNull(verifier);
    }

    /** Produces no body and does not register, renew, claim, cancel or enqueue a task. */
    @POST
    public Response verify(InputStream body, @Context ContainerRequestContext context,
            @Context HttpServletRequest transport) throws IOException {
        if (transport == null || !transport.isSecure() || transport.getLocalPort() != privatePort
                || !PATH.equals(transport.getRequestURI()) || !"POST".equals(transport.getMethod())) {
            return Response.status(Response.Status.NOT_FOUND).build();
        }
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (!(transport.getAttribute(TLS_CERTIFICATES) instanceof X509Certificate[] chain)
                || chain.length == 0 || chain[0] == null) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        var peer = enrollment.registration(chain[0]);
        if (peer.isEmpty()) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        if (transport.getContentLengthLong() > MAX_SEAL_BYTES) {
            return Response.status(Response.Status.REQUEST_ENTITY_TOO_LARGE).build();
        }
        return verifyAuthenticated(body, peer.orElseThrow(), verifier);
    }

    static Response verifyAuthenticated(InputStream body, WorkerRegistrationIdentity peer, OriginalRead verifier)
            throws IOException {
        if (body == null) return Response.status(Response.Status.BAD_REQUEST).build();
        byte[] payload = body.readNBytes(MAX_SEAL_BYTES + 1);
        if (payload.length > MAX_SEAL_BYTES) {
            return Response.status(Response.Status.REQUEST_ENTITY_TOO_LARGE).build();
        }
        TaskAdmissionSealRequest seal;
        try {
            seal = TaskAdmissionSealRequest.parseFrom(payload);
            if (!MessageDigest.isEqual(payload, seal.toByteArray())) {
                return Response.status(Response.Status.BAD_REQUEST).build();
            }
            var attempt = seal.getAttempt();
            CanonicalTaskAdmissionSeals.validate(seal, attempt.getTaskId());
            var worker = attempt.getWorkerExecutionIdentity();
            if (!peer.admissionDomainId().equals(worker.getAdmissionDomainId())
                    || !peer.incarnationId().equals(worker.getIncarnationId())) {
                return Response.status(Response.Status.FORBIDDEN).build();
            }
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        }
        try {
            verifier.requireOriginal(peer, seal);
            return Response.noContent().build();
        } catch (SecurityException forbidden) {
            return Response.status(Response.Status.FORBIDDEN).build();
        } catch (IllegalStateException | IllegalArgumentException unavailable) {
            return Response.status(Response.Status.CONFLICT).build();
        }
    }
}
