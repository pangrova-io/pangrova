package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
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
        var admission = opened.require(command);
        var identity = admission.identity();
        var reference = ExactManagedFileReference.parse(opened.locator(), opened.mimeType(),
                identity.revision().sizeBytes(), identity.contentSha256());
        var revision = new ManagedFileRevision(identity.filePublication(), reference.object(), opened.mimeType(),
                identity.revision());
        var grant = new WorkerRetainedStageFileReader.Grant(command, admission, reference, revision);
        return new WorkerRetainedStageFileReader.Claim() {
            @Override public WorkerRetainedStageFileReader.Grant current() {
                try {
                    acknowledge(RetainedStageFileExchange.CHECK, command);
                    return grant;
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            }

            @Override public void close() throws IOException {
                acknowledge(RetainedStageFileExchange.CLOSE, command);
            }
        };
    }

    private void acknowledge(String path, RetainedStageFileWindow command) throws IOException {
        control.exchange(path, command, RetainedStageFileExchange.Acknowledged.class,
                RetainedStageFileWindow.MAX_REQUEST_BYTES).require(command);
    }
}
