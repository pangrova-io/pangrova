package org.pangrova.server.coordinator.http.endpoint;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.rest.task.WorkerTelemetryWire;

import java.io.IOException;
import java.io.InputStream;
import java.security.cert.CertificateEncodingException;
import java.security.cert.X509Certificate;
import java.util.Objects;

/** Receives only a Worker sample on the private connector. No registration or task rights. */
@Path(WorkerTelemetryWire.PATH)
@Consumes(TaskStatusWire.MEDIA_TYPE)
public final class WorkerTelemetryResource {
    @FunctionalInterface
    public interface Receiver {
        boolean observe(byte[] peer, ReportWorkerSoftTelemetryRequest report);
    }

    private final int port;
    private final Receiver receiver;

    public WorkerTelemetryResource(int port, Receiver receiver) {
        this.port = port;
        this.receiver = Objects.requireNonNull(receiver);
    }

    /** Require the internal service token and the transport peer before publishing a sample. */
    @POST
    public Response observe(@Context HttpServletRequest transport,
            @Context jakarta.ws.rs.container.ContainerRequestContext context, InputStream body) throws IOException {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (!transport.isSecure() || transport.getLocalPort() != port
                || !(transport.getAttribute("jakarta.servlet.request.X509Certificate")
                instanceof X509Certificate[] chain) || chain.length == 0 || chain[0] == null) {
            return Response.status(Response.Status.FORBIDDEN).build();
        }
        byte[] frame = body.readNBytes(WorkerTelemetryWire.MAX_BYTES + 1);
        if (frame.length > WorkerTelemetryWire.MAX_BYTES) {
            return Response.status(Response.Status.REQUEST_ENTITY_TOO_LARGE).build();
        }
        try {
            var report = ReportWorkerSoftTelemetryRequest.parseFrom(frame);
            if (!report.hasRoute() || !report.hasSample() || !report.hasExpected() || !report.hasAbsoluteDeadline()) {
                return Response.status(Response.Status.BAD_REQUEST).build();
            }
            var leaf = Sha256Digests.sha256().digest(chain[0].getEncoded());
            return receiver.observe(leaf, report) ? Response.noContent().build()
                    : Response.status(Response.Status.FORBIDDEN).build();
        } catch (com.google.protobuf.InvalidProtocolBufferException | IllegalArgumentException invalid) {
            return Response.status(Response.Status.BAD_REQUEST).build();
        } catch (CertificateEncodingException invalid) {
            return Response.status(Response.Status.FORBIDDEN).build();
        } catch (io.grpc.StatusRuntimeException unavailable) {
            var code = unavailable.getStatus().getCode();
            return Response.status(code == io.grpc.Status.Code.PERMISSION_DENIED
                    || code == io.grpc.Status.Code.UNAUTHENTICATED
                    ? Response.Status.FORBIDDEN : Response.Status.SERVICE_UNAVAILABLE).build();
        } catch (IllegalStateException unavailable) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE).build();
        }
    }
}
