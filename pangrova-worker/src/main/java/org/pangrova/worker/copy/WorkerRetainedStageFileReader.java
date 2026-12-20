package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.blob.ExactManagedFileReader;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.filesystem.api.object.ExactReadDrain;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.RetainedStageFileAdmission;
import org.pangrova.protocol.stage.RetainedStageFileWindow;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.util.Objects;
import java.util.function.Supplier;

/** Bounded provider transfer for an independently enrolled, authenticated retained FILE query task. */
@Internal
public final class WorkerRetainedStageFileReader {
    @FunctionalInterface
    public interface OriginalResolver {
        /** Authenticates the peer and atomically claims the original durable issuance; no substitute or retry. */
        Claim claim(X509Certificate coordinator, RetainedStageFileWindow original) throws IOException;
    }

    public interface Claim extends AutoCloseable {
        /** Checks live query/read authorization and restores the same exact held row on every call. */
        Grant current();
        /** Closes the exact claim; an uncertain close never yields a joined response. */
        @Override void close() throws IOException;
    }

    @FunctionalInterface
    public interface LocalTasks {
        /** Places the exact seal in the actual Worker task registry before the provider can open. */
        LocalTask begin(RetainedStageFileAdmission original);
    }

    public interface LocalTask {
        void requireCurrent();
        void joined();
        void failedAndJoined();
    }

    /** Owned by the private resolver, never deserialized from the peer's window request. */
    public record Grant(RetainedStageFileWindow original, RetainedStageFileAdmission admission,
            ExactManagedFileReference reference, ManagedFileRevision revision) {
        public Grant {
            Objects.requireNonNull(original);
            Objects.requireNonNull(admission);
            Objects.requireNonNull(reference);
            Objects.requireNonNull(revision);
            var selected = admission.identity();
            if (!admission.window(original.issuance()).equals(original)
                    || !reference.publicationId().equals(revision.publicationId())
                    || !reference.publicationId().equals(selected.filePublication())
                    || !reference.object().equals(revision.object())
                    || !reference.object().checksum().equals(selected.contentSha256())
                    || !Sha256Digests.sha256Hex(reference.uri()).equals(selected.locatorSha256())
                    || !revision.revision().equals(selected.revision())) {
                throw new IllegalArgumentException("Retained FILE grant differs from its admitted object");
            }
        }

        WorkerExecutionIdentity worker() {
            return WorkerExecutionIdentity.from(admission.seal().getAttempt().getWorkerExecutionIdentity());
        }
    }

    private final WorkerExecutionIdentity worker;
    private final ObjectLocation target;
    private final ManagedFileCapabilityKeyring keys;
    private final Supplier<ObjectStoreAccessorProvider> providers;
    private final OriginalResolver original;
    private final LocalTasks localTasks;
    private final Clock clock;

    /** Creates one private reader over the configured provider scope and actual Worker task owner. */
    public WorkerRetainedStageFileReader(WorkerExecutionIdentity worker, ObjectLocation target,
            ManagedFileCapabilityKeyring keys, Supplier<ObjectStoreAccessorProvider> providers,
            OriginalResolver original, LocalTasks localTasks, Clock clock) {
        this.worker = Objects.requireNonNull(worker);
        this.target = Objects.requireNonNull(target);
        this.keys = Objects.requireNonNull(keys);
        this.providers = Objects.requireNonNull(providers);
        this.original = Objects.requireNonNull(original);
        this.localTasks = Objects.requireNonNull(localTasks);
        this.clock = Objects.requireNonNull(clock);
    }

    /** Uses the installed exact backend and capability keyring for sealed original write tasks. */
    public WorkerRetainedFileInput originalFileInput(java.util.concurrent.Semaphore slots,
            java.util.function.Consumer<org.pangrova.protocol.v2.TaskAdmissionSealRequest> current) {
        return new WorkerRetainedFileInput(worker, target, keys, providers, clock, slots, current);
    }

    /** Claims, verifies and joins one exact historical range before returning any bytes. */
    public RetainedStageFileWindow.Joined read(X509Certificate coordinator, RetainedStageFileWindow request)
            throws IOException {
        byte[] bytes;
        LocalTask task = null;
        var drain = new ExactReadDrain();
        var exit = new ReadExit();
        var claim = original.claim(Objects.requireNonNull(coordinator), request);
        try (java.io.Closeable closeClaim = () -> {
            claim.close();
            exit.claimJoined = true;
        }) {
            var grant = require(request, claim.current());
            // A borrowed locator alone cannot open a provider, even when its object is still present.
            keys.requireExactReference(grant.reference(), grant.revision());
            task = Objects.requireNonNull(localTasks.begin(grant.admission()));
            var admittedTask = task;
            bytes = new byte[request.bytes()];
            var destination = ByteBuffer.wrap(bytes);
            Runnable checkpoint = () -> {
                requireTime(grant);
                admittedTask.requireCurrent();
            };
            checkpoint.run();
            exit.providerJoined = false;
            var provider = Objects.requireNonNull(providers.get(), "Retained FILE provider");
            try (java.io.Closeable closeProvider = () -> {
                provider.close();
                exit.providerJoined = true;
            }) {
                if (provider.storageType() != target.profile().type()) {
                    throw new IllegalStateException("Retained FILE provider differs from its Worker installation");
                }
                var reader = ExactManagedFileReader.open(grant.reference(), keys, () -> {
                    var live = require(request, claim.current());
                    if (!grant.equals(live)) throw new IllegalStateException("Original retained FILE claim changed");
                    return live.revision();
                }, target, provider.accessor(target.profile()), new CopyTaskReadBudget(request.bytes())::reserve,
                        checkpoint, drain);
                reader.readAt(request.offset(), request.bytes(), destination);
                if (destination.hasRemaining()) throw new IOException("Original retained FILE window is incomplete");
            }
            checkpoint.run();
        } catch (IOException | RuntimeException failure) {
            if (task != null && exit.claimJoined && exit.providerJoined && drain.allOperationsJoined()) {
                ResourceCloser.closeAll(failure, task::failedAndJoined);
            }
            throw failure;
        }
        task.joined();
        return new RetainedStageFileWindow.Joined(request, bytes);
    }

    private static final class ReadExit {
        private boolean claimJoined;
        private boolean providerJoined = true;
    }

    private Grant require(RetainedStageFileWindow request, Grant grant) {
        if (!request.equals(grant.original()) || !worker.equals(grant.worker())) {
            throw new IllegalStateException("Retained FILE window differs from its assigned Worker");
        }
        target.requireRevisionPath(target.profile().type(), grant.revision().revision());
        requireTime(grant);
        return grant;
    }

    private void requireTime(Grant grant) {
        if (clock.millis() >= grant.admission().seal().getDeadlineEpochMs()) {
            throw new IllegalStateException("Original retained FILE deadline expired");
        }
    }
}
