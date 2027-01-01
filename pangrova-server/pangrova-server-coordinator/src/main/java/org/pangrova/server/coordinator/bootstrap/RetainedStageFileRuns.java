package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.file.importing.RetainedStageFileIssuer;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.stage.RetainedStageFileExchange;
import org.pangrova.protocol.stage.RetainedStageFileWindow;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** Bounded reverse lookup of the original committed FILE read; does not confer publication or recovery rights. */
final class RetainedStageFileRuns {
    private record Run(RetainedStageFileIssuer.Issued issued, RetainedStageFileWindow window,
            ExactManagedFileReference reference, Runnable requireCurrent, AtomicInteger state) {}

    private final ConcurrentHashMap<UUID, Run> active = new ConcurrentHashMap<>();
    private final Semaphore slots;

    interface Journal {
        void claim(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window);
        void stopBeforeGrant(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window);
        void close(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window);
    }

    private final Journal journal;

    RetainedStageFileRuns(int maximum, Journal journal) {
        this.journal = java.util.Objects.requireNonNull(journal);
        if (maximum <= 0 || maximum > 1024) throw new IllegalArgumentException("Invalid FILE read capacity");
        slots = new Semaphore(maximum);
    }

    RetainedStageFileWindow.Joined dispatch(Supplier<RetainedStageFileIssuer.Issued> issue,
            ExactManagedFileReference reference, Consumer<RetainedStageFileIssuer.Issued> requireCurrent,
            Function<RetainedStageFileIssuer.Issued, RetainedStageFileWindow.Joined> transport) {
        // Issuance pins the snapshot and journals a physical read root that only the original Worker can drain.
        if (!slots.tryAcquire()) throw new IllegalStateException("Retained FILE reverse control capacity reached");
        try {
            var issued = issue.get();
            Runnable check = () -> requireCurrent.accept(issued);
            var joined = dispatchIssued(issued, reference, check, () -> transport.apply(issued));
            check.run();
            return joined;
        } finally {
            slots.release();
        }
    }

    private RetainedStageFileWindow.Joined dispatchIssued(RetainedStageFileIssuer.Issued issued,
            ExactManagedFileReference reference, Runnable requireCurrent,
            Supplier<RetainedStageFileWindow.Joined> transport) {
        var window = issued.assignment().window(issued.event().context().eventId());
        var identity = issued.assignment().identity();
        if (!reference.publicationId().equals(identity.filePublication())
                || !Sha256Digests.sha256Hex(reference.uri()).equals(identity.locatorSha256())
                || !reference.object().checksum().equals(identity.contentSha256())
                || reference.object().size() != identity.revision().sizeBytes()) {
            throw new IllegalArgumentException("Retained FILE receiver differs from its committed selection");
        }
        var run = new Run(issued, window, reference, requireCurrent, new AtomicInteger());
        try {
            if (active.putIfAbsent(window.issuance(), run) != null) {
                throw new IllegalStateException("The retained FILE task is already dispatched");
            }
            var joined = transport.get();
            joined.require(window);
            if (run.state().get() != 2) throw new IllegalStateException("No original FILE claim close was observed");
            requireCurrent.run();
            return joined;
        } finally {
            synchronized (run) {
                active.remove(window.issuance(), run);
            }
        }
    }

    List<CompactionStageControlTransport.Endpoint<?>> endpoints() {
        return List.of(
                new CompactionStageControlTransport.Endpoint<>(RetainedStageFileExchange.CLAIM,
                        RetainedStageFileWindow.class, (peer, window) -> CompactionStageFrames.encode(
                                claim(peer, window), RetainedStageFileExchange.MAX_BYTES),
                        RetainedStageFileWindow.MAX_REQUEST_BYTES),
                new CompactionStageControlTransport.Endpoint<>(RetainedStageFileExchange.CHECK,
                        RetainedStageFileWindow.class, (peer, window) -> CompactionStageFrames.encode(
                                check(peer, window), RetainedStageFileExchange.MAX_BYTES),
                        RetainedStageFileWindow.MAX_REQUEST_BYTES),
                new CompactionStageControlTransport.Endpoint<>(RetainedStageFileExchange.CLOSE,
                        RetainedStageFileWindow.class, (peer, window) -> CompactionStageFrames.encode(
                                close(peer, window), RetainedStageFileExchange.MAX_BYTES),
                        RetainedStageFileWindow.MAX_REQUEST_BYTES));
    }

    private RetainedStageFileExchange.Opened claim(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
        var run = requireOriginal(peer, window);
        run.requireCurrent().run();
        if (!run.state().compareAndSet(0, -1) || active.get(window.issuance()) != run) {
            throw new IllegalStateException("Retained FILE original claim is no longer available");
        }
        // Only this invocation won the local claim. Even a lost Meta reply precedes the first
        // possible grant to the Worker. A transport failure after return has no such guarantee.
        try {
            journal.claim(peer, window);
            run.requireCurrent().run();
            var assignment = run.issued().assignment();
            var grant = new RetainedStageFileExchange.Opened(window, assignment.seal().toByteArray(),
                    assignment.identity(), run.reference().uri(), run.reference().mimeType());
            synchronized (run) {
                if (active.get(window.issuance()) != run) {
                    throw new IllegalStateException("Retained FILE dispatch exited before claim");
                }
                run.state().set(1);
                return grant;
            }
        } catch (RuntimeException | Error failure) {
            if (run.state().get() == -1) {
                try {
                    journal.stopBeforeGrant(peer, window);
                } catch (RuntimeException | Error pending) {
                    if (pending != failure) failure.addSuppressed(pending);
                }
            }
            throw failure;
        }
    }

    private RetainedStageFileExchange.Acknowledged check(
            IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
        var run = requireOriginal(peer, window);
        run.requireCurrent().run();
        if (run.state().get() != 1 || active.get(window.issuance()) != run) {
            throw new IllegalStateException("Retained FILE original claim has exited");
        }
        return new RetainedStageFileExchange.Acknowledged(window);
    }

    private RetainedStageFileExchange.Acknowledged close(
            IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
        // After timeout or restart the active map may be empty. Only an exact durable claim
        // and the original mTLS peer can close it. This operation never reopens the read.
        var run = active.get(window.issuance());
        if (run != null) {
            requireOriginal(run, peer, window);
            if (run.state().get() < 1) throw new IllegalStateException("No original retained FILE claim to close");
        }
        journal.close(peer, window);
        if (run != null) run.state().set(2);
        return new RetainedStageFileExchange.Acknowledged(window);
    }

    private Run requireOriginal(IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
        return requireOriginal(active.get(window.issuance()), peer, window);
    }

    private static Run requireOriginal(Run run, IssuedCompactionStages.Peer peer, RetainedStageFileWindow window) {
        if (run == null || !run.window().equals(window) || !run.issued().event().workerId().equals(peer.id())
                || !run.issued().assignment().seal().getAttempt().getWorkerExecutionIdentity()
                        .equals(peer.identity().toProto())) {
            throw new IllegalArgumentException("Retained FILE request differs from its originally assigned Worker");
        }
        return run;
    }
}
