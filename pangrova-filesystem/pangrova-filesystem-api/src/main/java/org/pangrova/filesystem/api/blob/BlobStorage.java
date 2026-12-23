package org.pangrova.filesystem.api.blob;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.function.Consumer;

import org.pangrova.common.api.annotation.Stable;

/** Content-addressed publication port; authorization and caller staging remain with the caller. */
@Stable(since = "0.1")
public interface BlobStorage extends AutoCloseable {
    /**
     * Publishes the exact immutable content without replacing an existing object. The provider
     * must not retain a mutable alias of the caller's fully written staging file.
     *
     * @throws IOException when publication or integrity verification fails
     */
    void publish(BlobObjectId object, Path stagedContent) throws IOException;

    /** Opens the exact object without enumerating its tenant namespace; the caller owns the stream. */
    InputStream open(BlobObjectId object) throws IOException;

    /**
     * Opens the same exact object and allows providers to publish the in-progress request's
     * abort action before handing back the response stream. Providers without this
     * capability must reject this call before performing I/O, rather than silently
     * falling back to an ordinary open without a deadline. A configuration or SDK
     * prerequisite that has not yet created an abortable handle is not interruptible
     * through this contract. Providers still transfer verified stream ownership to the caller.
     *
     * @param object exact content identity
     * @param openingAbort binder for one nonblocking, idempotent cancellation signal
     * @return the caller-owned response stream
     * @throws IOException when the object cannot be opened
     */
    default InputStream openCancellable(BlobObjectId object, Consumer<Runnable> openingAbort) throws IOException {
        throw new IOException("Blob provider does not support cancellable reads");
    }

    /** Resource-free providers require no cleanup; others release only resources they own. */
    @Override
    default void close() throws IOException {}
}
