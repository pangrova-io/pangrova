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
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalReply;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.worker.catalog.LanceFinalizationHandler;

import java.io.IOException;
import java.io.InputStream;
import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Semaphore;

/** Optional private endpoint. The installed maintenance owner authenticates and resolves the original issuance. */
@Internal
@Path(LanceCompactionFinalCommand.PATH)
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class LanceFinalizationResource {
    private static final int TOO_MANY_REQUESTS = 429;
    private static final String TLS_CERTIFICATES = "jakarta.servlet.request.X509Certificate";

    @FunctionalInterface
    private interface Action {
        Optional<LanceCompactionFinalJoin> read(X509Certificate caller, LanceCompactionFinalCommand command)
                throws IOException;
    }

    private final LanceFinalizationHandler owner;
    private final Semaphore admission;

    public LanceFinalizationResource(LanceFinalizationHandler owner, int maxConcurrent) {
        this.owner = Objects.requireNonNull(owner);
        if (maxConcurrent <= 0) throw new IllegalArgumentException("Expected a bounded Lance maintenance host");
        this.admission = new Semaphore(maxConcurrent);
    }

    /** Receives a bounded locator only on the installed mutual-TLS lane. */
    @POST
    public void execute(@Context HttpServletRequest request, @Context HttpServletResponse response, InputStream body)
            throws IOException {
        serve(request, response, body, (caller, command) -> Optional.of(owner.execute(caller, command)));
    }

    /** Separate read-only action: absent evidence cannot start or reassign the original observer. */
    @POST
    @Path(LanceCompactionFinalCommand.REPLY_SUFFIX)
    public void readReply(@Context HttpServletRequest request, @Context HttpServletResponse response, InputStream body)
            throws IOException {
        serve(request, response, body, (caller, command) -> command.role() == LanceFinalizationRole.OBSERVER
                ? owner.reopenReply(caller, command) : Optional.empty());
    }

    private void serve(HttpServletRequest request, HttpServletResponse response, InputStream body, Action action)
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
            var command = LanceCompactionFinalCommand.decode(body);
            var result = action.read(clients[0], command);
            if (result.isEmpty()) {
                response.sendError(HttpServletResponse.SC_NOT_FOUND);
                return;
            }
            var joined = result.orElseThrow();
            if (joined.outcome().role() != command.role()
                    || !joined.invocationId().equals(command.invocationId())
                    || !joined.requestSha256().equals(command.requestSha256())) {
                throw new IllegalStateException("The joined result differs from its original issued Lance role");
            }
            var reply = LanceCompactionFinalReply.encode(joined);
            response.setContentType(MediaType.APPLICATION_JSON);
            response.setContentLength(reply.size());
            reply.writeTo(response.getOutputStream());
            response.flushBuffer();
        } catch (IOException | RuntimeException failure) {
            // Provider messages can include object locations or credentials. Record only the code location.
            Throwable cause = failure;
            for (int i = 0; i < 8 && cause.getCause() != null; i++) cause = cause.getCause();
            var trace = cause.getStackTrace();
            org.slf4j.LoggerFactory.getLogger(LanceFinalizationResource.class).warn(
                    "event=lance_finalization_rejected failure={} origin={}", cause.getClass().getName(),
                    trace.length == 0 ? "unknown" : trace[0].toString());
            throw failure;
        } finally {
            admission.release();
        }
    }
}
