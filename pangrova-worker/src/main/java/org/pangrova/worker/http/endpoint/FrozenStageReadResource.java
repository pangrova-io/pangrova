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
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.storage.FrozenStageReadCommand;
import org.pangrova.worker.copy.StageFrozenFileReadback.Readback;

import java.io.IOException;
import java.io.InputStream;
import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Semaphore;

/** Independently installed, private readback; neither consumes preparation tickets nor submits a write. */
@Internal
@Path(FrozenStageReadCommand.PATH)
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class FrozenStageReadResource {
    private static final int TOO_MANY_REQUESTS = 429;
    private static final String TLS_CERTIFICATES = "jakarta.servlet.request.X509Certificate";

    /** Authenticates this Coordinator and reconciles the original issued attempt before allowing physical reads. */
    @FunctionalInterface
    public interface Owner {
        /** Claims and joins one admitted read under the original authenticated caller. */
        JoinedRead read(X509Certificate coordinator, FrozenStageReadCommand command) throws IOException;
    }

    public record JoinedRead(UUID issuanceEventId, Readback evidence) {
        public JoinedRead {
            Objects.requireNonNull(issuanceEventId);
            Objects.requireNonNull(evidence);
        }
    }

    private final Owner owner;
    private final Semaphore admission;

    /** Sets the upper bound on concurrently entered private reads. */
    public FrozenStageReadResource(Owner owner, int maxConcurrent) {
        this.owner = Objects.requireNonNull(owner);
        if (maxConcurrent <= 0) throw new IllegalArgumentException("Expected bounded Stage read concurrency");
        this.admission = new Semaphore(maxConcurrent);
    }

    /** Admits only an authenticated bounded request and responds after its original read joins. */
    @POST
    public void read(@Context HttpServletRequest request, @Context HttpServletResponse response, InputStream body)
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
            var command = FrozenStageReadCommand.decode(body);
            var observed = owner.read(clients[0], command);
            var actual = FrozenStageReadCommand.from(observed.issuanceEventId(), observed.evidence().assignment());
            if (!command.equals(actual)) {
                throw new IllegalStateException("Stage FILE response differs from its original read issuance");
            }
            var result = new FrozenStageReadCommand.Observation(actual.issuanceEventId(), actual.admissionSha256(),
                    observed.evidence().verifiedBytes());
            var encoded = CompactionStageFrames.encode(result, FrozenStageReadCommand.MAX_BYTES);
            response.setContentType(MediaType.APPLICATION_JSON);
            response.setContentLength(encoded.size());
            encoded.writeTo(response.getOutputStream());
            response.flushBuffer();
        } finally {
            admission.release();
        }
    }
}
