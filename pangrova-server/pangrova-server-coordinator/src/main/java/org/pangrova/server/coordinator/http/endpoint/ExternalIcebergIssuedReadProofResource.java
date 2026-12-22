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
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.cert.X509Certificate;
import java.util.Objects;

/** Optional Worker-only preflight. Instantiating this component cannot install a listener or dispatch a task. */
@Path(ExternalIcebergIssuedReadProofResource.PATH)
@Consumes(TaskStatusWire.MEDIA_TYPE)
public final class ExternalIcebergIssuedReadProofResource {
    public static final String PATH =
            org.pangrova.protocol.catalog.IcebergMixedReadQualification.EXTERNAL_PROOF_PATH;
    private static final org.slf4j.Logger LOG =
            org.slf4j.LoggerFactory.getLogger(ExternalIcebergIssuedReadProofResource.class);
    private static final String TLS_CERTIFICATES = "jakarta.servlet.request.X509Certificate";
    private static final int MAX_SEAL_BYTES =
            org.pangrova.protocol.catalog.IcebergMixedReadQualification.MAXIMUM_SEAL_BYTES;
    private final int privatePort;
    private final RegisteredWorkerCertificates enrollment;
    private final OriginalRead verifier;

    /** Checks only the admitted original registered peer and seal, without returning task or storage state. */
    @FunctionalInterface
    public interface OriginalRead {
        void requireOriginal(WorkerRegistrationIdentity peer, TaskAdmissionSealRequest seal) throws IOException;
    }

    /** Borrows the one already installed live certificate verifier; never creates an alternate peer roster. */
    public ExternalIcebergIssuedReadProofResource(int privatePort, CoordinatorTaskResource.FileCustody custody,
            OriginalRead verifier) {
        this.privatePort = org.pangrova.common.validation.Preconditions.checkPort(privatePort,
                "Invalid private proof port");
        if (!(Objects.requireNonNull(custody).verifiedPeers() instanceof RegisteredWorkerCertificates registered)) {
            throw new IllegalArgumentException("External Iceberg proof requires the original registered Worker PKI");
        }
        this.enrollment = registered;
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
            logRejection(seal, forbidden);
            return Response.status(Response.Status.FORBIDDEN).build();
        } catch (IllegalStateException | IllegalArgumentException unavailable) {
            logRejection(seal, unavailable);
            return Response.status(Response.Status.CONFLICT).build();
        }
    }

    private static void logRejection(TaskAdmissionSealRequest seal, RuntimeException failure) {
        // Do not log the source URI, declaration, credentials or exception text.
        var at = java.util.Arrays.stream(failure.getStackTrace())
                .filter(site -> !"denied".equals(site.getMethodName())).findFirst().orElse(null);
        LOG.warn("event=external_iceberg_proof_rejected taskId={} error={} site={}",
                seal.getAttempt().getTaskId(), failure.getClass().getSimpleName(), at);
    }
}
