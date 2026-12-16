package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.NotThreadSafe;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.function.Supplier;

/** Local evidence for one synchronous exact read; it never authorizes object retirement. */
@Internal
@NotThreadSafe
public final class ExactReadDrain {
    private int unresolved;

    /** Record a synchronous metadata request only after the provider returns normally. */
    public <T> T metadata(Supplier<T> request) {
        Objects.requireNonNull(request);
        begin();
        T result = request.get();
        unresolved--;
        return result;
    }

    /** Open counts as outstanding until its exact response has actually closed. */
    public InputStream body(BodyOpen request) throws IOException {
        Objects.requireNonNull(request);
        begin();
        var raw = Objects.requireNonNull(request.open());
        return new FilterInputStream(raw) {
            private boolean closeAttempted;
            private boolean joined;

            @Override
            public void close() throws IOException {
                if (joined) return;
                if (closeAttempted) throw new IOException("Original exact response did not confirm close");
                closeAttempted = true;
                in.close();
                joined = true;
                unresolved--;
            }
        };
    }

    private void begin() {
        unresolved = Math.incrementExact(unresolved);
    }

    /** An exception opening, obtaining metadata, or closing can leave an unproved provider operation. */
    public boolean allOperationsJoined() {
        return unresolved == 0;
    }

    @FunctionalInterface
    public interface BodyOpen {
        InputStream open() throws IOException;
    }
}
