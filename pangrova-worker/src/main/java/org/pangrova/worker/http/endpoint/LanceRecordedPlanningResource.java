package org.pangrova.worker.http.endpoint;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceRecordedPlanObservation;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;

import java.io.IOException;
import java.io.InputStream;
import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.concurrent.Semaphore;

/** Private read-only Native metadata planning, installed independently of the finalization roles. */
@Internal
@Path(LanceRecordedPlanningCommand.PATH)
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class LanceRecordedPlanningResource {
    private static final int TOO_MANY_REQUESTS = 429;
    private static final String TLS_CERTIFICATES = "jakarta.servlet.request.X509Certificate";

    /** Must authenticate the Coordinator, resolve its original live run, and join all local Native reads. */
    @FunctionalInterface
    public interface Owner {
        LanceRecordedPlanObservation prepare(X509Certificate caller, LanceRecordedPlanningCommand command)
                throws IOException;
    }

    private final Owner owner;
    private final Semaphore admission;

    public LanceRecordedPlanningResource(Owner owner, int maxConcurrent) {
        this.owner = Objects.requireNonNull(owner);
        if (maxConcurrent <= 0) throw new IllegalArgumentException("Expected bounded Lance planning concurrency");
        this.admission = new Semaphore(maxConcurrent);
    }

    /** Guards and joins the small private response before returning the original admission. */
    @POST
    public void prepare(@Context HttpServletRequest request, @Context HttpServletResponse response, InputStream body)
            throws IOException {
        if (!request.isSecure()
                || !(request.getAttribute(TLS_CERTIFICATES) instanceof X509Certificate[] clients)
                || clients.length == 0 || clients[0] == null) {
            response.sendError(HttpServletResponse.SC_FORBIDDEN);
            return;
        }
        if (!admission.tryAcquire()) {
            response.sendError(TOO_MANY_REQUESTS);
            return;
        }
        try {
            var command = LanceRecordedPlanningCommand.decode(body);
            var planned = owner.prepare(clients[0], command);
            if (!Sha256Digests.equalSha256(planned.scopeSha256(), command.originalScopeSha256())) {
                throw new IllegalStateException("The planning response differs from the original source scope");
            }
            var encoded = CompactionStageFrames.encode(planned, CompactionStageFrames.MAX_COMMAND_BYTES);
            response.setContentType(MediaType.APPLICATION_JSON);
            response.setContentLength(encoded.size());
            encoded.writeTo(response.getOutputStream());
            response.flushBuffer();
        } finally {
            admission.release();
        }
    }
}
