package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.protocol.stage.RetainedStageFileExchange;
import org.pangrova.protocol.stage.RetainedStageFileWindow;
import org.pangrova.worker.copy.WorkerRetainedStageFileReader;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.function.Predicate;

/** Binds the original private Coordinator TLS identity to the registered Worker reverse control channel. */
@Internal
public final class WorkerRetainedStageFileSource implements WorkerRetainedStageFileReader.OriginalResolver {
    private final CompactionStageChannel control;
    private final Predicate<X509Certificate> coordinator;

    public WorkerRetainedStageFileSource(CompactionStageChannel control, Predicate<X509Certificate> coordinator) {
        this.control = Objects.requireNonNull(control);
        this.coordinator = Objects.requireNonNull(coordinator);
    }

    @Override
    public WorkerRetainedStageFileReader.Claim claim(X509Certificate peer, RetainedStageFileWindow command)
            throws IOException {
        if (!coordinator.test(peer)) throw new IOException("Retained FILE Coordinator identity is not qualified");
        var opened = control.exchange(RetainedStageFileExchange.CLAIM, command, RetainedStageFileExchange.Opened.class,
                RetainedStageFileExchange.MAX_BYTES);
        return bindOpenedClaim(opened, command, this::acknowledge);
    }

    @FunctionalInterface
    interface ClaimAcknowledgement {
        void send(String path, RetainedStageFileWindow original) throws IOException;
    }

    static WorkerRetainedStageFileReader.Claim bindOpenedClaim(RetainedStageFileExchange.Opened opened,
            RetainedStageFileWindow command, ClaimAcknowledgement acknowledgements) throws IOException {
        if (!opened.window().equals(command)) {
            // No proof that this request's claim was opened. Do not close a substitute invocation.
            throw new IOException("Retained FILE reply differs from its original window");
        }
        final WorkerRetainedStageFileReader.Grant grant;
        try {
            var admission = opened.require(command);
            var identity = admission.identity();
            var reference = ExactManagedFileReference.parse(opened.locator(), opened.mimeType(),
                    identity.revision().sizeBytes(), identity.contentSha256());
            var revision = new ManagedFileRevision(identity.filePublication(), reference.object(), opened.mimeType(),
                    identity.revision());
            grant = new WorkerRetainedStageFileReader.Grant(command, admission, reference, revision);
        } catch (IOException | RuntimeException | Error failure) {
            // CLAIM was acknowledged for this exact original request. A local bind failure
            // must close that claim even though the reader has not acquired a local task.
            ResourceCloser.closeOnFailure(failure,
                    () -> acknowledgements.send(RetainedStageFileExchange.CLOSE, command));
            throw failure;
        }
        return new WorkerRetainedStageFileReader.Claim() {
            @Override public WorkerRetainedStageFileReader.Grant current() {
                try {
                    acknowledgements.send(RetainedStageFileExchange.CHECK, command);
                    return grant;
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            }

            @Override public void close() throws IOException {
                acknowledgements.send(RetainedStageFileExchange.CLOSE, command);
            }
        };
    }

    private void acknowledge(String path, RetainedStageFileWindow command) throws IOException {
        control.exchange(path, command, RetainedStageFileExchange.Acknowledged.class,
                RetainedStageFileWindow.MAX_REQUEST_BYTES).require(command);
    }
}
