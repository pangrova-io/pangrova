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
import org.pangrova.protocol.stage.RetainedStageFileWindow;
import org.pangrova.worker.copy.WorkerRetainedStageFileReader;

import java.io.IOException;
import java.io.InputStream;
import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.concurrent.Semaphore;

/** Private, explicitly enrolled FILE query route; a Stage publication ticket cannot open it. */
@Internal
@Path(RetainedStageFileWindow.PATH)
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class RetainedStageFileReadResource {
    private static final int TOO_MANY_REQUESTS = 429;
    private static final String TLS_CERTIFICATES = "jakarta.servlet.request.X509Certificate";
    private final WorkerRetainedStageFileReader reader;
    private final Semaphore slots;

    /** Sets the bounded number of simultaneous private FILE windows. */
    public RetainedStageFileReadResource(WorkerRetainedStageFileReader reader, int concurrentWindows) {
        this(reader, new Semaphore(concurrentWindows));
    }

    /** Share the signed deployment capacity with the same Worker's retained FILE input transfers. */
    public RetainedStageFileReadResource(WorkerRetainedStageFileReader reader, Semaphore shared) {
        this.reader = Objects.requireNonNull(reader);
        if (shared.availablePermits() <= 0 || shared.availablePermits() > 8) {
            throw new IllegalArgumentException("Retained FILE requires bounded concurrent windows");
        }
        slots = shared;
    }

    /** Accepts only a mutually authenticated request and returns the joined window. */
    @POST
    public void read(@Context HttpServletRequest request, @Context HttpServletResponse response, InputStream body)
            throws IOException {
        if (!request.isSecure()
                || !(request.getAttribute(TLS_CERTIFICATES) instanceof X509Certificate[] peers)
                || peers.length == 0 || peers[0] == null) {
            response.sendError(HttpServletResponse.SC_FORBIDDEN);
            return;
        }
        if (!slots.tryAcquire()) {
            response.sendError(TOO_MANY_REQUESTS);
            return;
        }
        try {
            var original = RetainedStageFileWindow.decode(body);
            var observed = reader.read(peers[0], original);
            observed.require(original);
            var frame = CompactionStageFrames.encode(observed, RetainedStageFileWindow.MAX_REPLY_BYTES);
            response.setContentType(MediaType.APPLICATION_JSON);
            response.setContentLength(frame.size());
            frame.writeTo(response.getOutputStream());
            response.flushBuffer();
        } finally {
            slots.release();
        }
    }
}
