package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.ExactManagedFileReader;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.filesystem.api.object.ExactReadDrain;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.OriginalRetainedFile;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.task.ValidatedTaskSubmission;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.WorkerLocalRetainedFile;

import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** One signed retained FILE becomes a single in-band Arrow value on its issued Native write task. */
@Internal
public final class WorkerRetainedFileInput {
    private static final int WINDOW_BYTES = 64 * 1024;
    private final WorkerExecutionIdentity worker;
    private final ObjectLocation target;
    private final ManagedFileCapabilityKeyring keys;
    private final Supplier<ObjectStoreAccessorProvider> providers;
    private final Clock clock;
    private final Semaphore slots;
    private final Consumer<TaskAdmissionSealRequest> current;

    WorkerRetainedFileInput(WorkerExecutionIdentity worker, ObjectLocation target, ManagedFileCapabilityKeyring keys,
            Supplier<ObjectStoreAccessorProvider> providers, Clock clock, Semaphore slots,
            Consumer<TaskAdmissionSealRequest> current) {
        this.worker = worker;
        this.target = target;
        this.keys = keys;
        this.providers = providers;
        this.clock = clock;
        this.slots = Objects.requireNonNull(slots);
        this.current = Objects.requireNonNull(current);
    }

    /** Enroll local custody before any I/O. Only the owning executor can retire it after JNI has exited. */
    public WorkerLocalRetainedFile prepare(ValidatedTaskSubmission admission, CopyTaskReadBudget budget,
            Consumer<AutoCloseable> enroll) throws IOException {
        var request = admission.submission().taskRequest();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        var wire = request.getExecutionOptions().getWrite().getOutputBinding().getLance()
                .getOriginalInputAllocation().getRetainedFile();
        var selected = OriginalRetainedFile.require(wire, request.getAttempt().getQueryOrJobId(),
                request.getSecurity().getTenantId());
        long bytes = selected.revision().sizeBytes();
        if (!worker.equals(WorkerExecutionIdentity.from(seal.getAttempt().getWorkerExecutionIdentity()))
                || budget.requestedBytes() != 0 || budget.remainingBytes() < bytes
                || admission.submission().copySourceRead() != null) {
            throw new IllegalArgumentException("Retained FILE differs from its original Worker or read grant");
        }
        var reference = ExactManagedFileReference.parse(wire.getExactLocator(), selected.mimeType(),
                bytes, selected.contentSha256());
        var revision = new ManagedFileRevision(selected.publicationId(), reference.object(),
                selected.mimeType(), selected.revision());
        target.requireRevisionPath(target.profile().type(), revision.revision());
        keys.requireExactReference(reference, revision);
        Runnable checkpoint = () -> {
            if (clock.millis() >= seal.getDeadlineEpochMs() || Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException("Retained FILE task stopped");
            }
            current.accept(seal);
        };
        checkpoint.run();
        var input = new LocalInput();
        enroll.accept(input);
        if (!slots.tryAcquire()) throw new IllegalStateException("Retained FILE transfer capacity exhausted");
        try {
            transfer(reference, revision, input, checkpoint, budget, wire.getContentSha256().getDigest().toByteArray());
            checkpoint.run();
            if (!input.joined() || budget.requestedBytes() != bytes) {
                throw new IOException("Retained FILE did not join under its original grant");
            }
            return WorkerLocalRetainedFile.newBuilder().setLocalFilePath(input.file.toString())
                    .setInputSha256(ProtocolChecksums.sha256(wire.toByteString()))
                    .setPreNativeReadBytes(budget.requestedBytes()).build();
        } finally {
            // An unjoined provider must neither issue a drain receipt nor return its slot for reuse.
            if (input.joined()) slots.release();
        }
    }

    private void transfer(ExactManagedFileReference reference, ManagedFileRevision revision, LocalInput input,
            Runnable checkpoint, CopyTaskReadBudget budget, byte[] expected) throws IOException {
        var digest = Sha256Digests.sha256();
        input.directory = Files.createTempDirectory("retained-file-",
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        var path = input.directory.toRealPath().resolve("source.blob");
        try (var channel = FileChannel.open(path, Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))) {
            input.file = path;
            checkpoint.run();
            var provider = Objects.requireNonNull(providers.get(), "Retained FILE provider");
            input.providerJoined = false;
            try (java.io.Closeable closeProvider = () -> {
                provider.close();
                input.providerJoined = true;
            }; var sink = new DigestOutputStream(Channels.newOutputStream(channel), digest)) {
                if (provider.storageType() != target.profile().type()) {
                    throw new IllegalStateException("Retained FILE provider differs from its Worker installation");
                }
                var reader = ExactManagedFileReader.open(reference, keys, () -> {
                    checkpoint.run();
                    return revision;
                }, target, provider.accessor(target.profile()), budget::reserve, checkpoint, input.drain);
                long bytes = revision.revision().sizeBytes();
                long copied = reader.copyRangeTo(0, bytes, WINDOW_BYTES, sink);
                sink.flush();
                channel.force(true);
                if (copied != bytes || channel.size() != bytes || !MessageDigest.isEqual(expected, digest.digest())) {
                    throw new IOException("Retained FILE payload differs from its exact original receipt");
                }
            }
        }
    }

    private static final class LocalInput implements AutoCloseable {
        private final ExactReadDrain drain = new ExactReadDrain();
        private boolean providerJoined = true;
        private Path directory;
        private Path file;

        private boolean joined() {
            return providerJoined && drain.allOperationsJoined();
        }

        @Override public void close() throws IOException {
            if (file != null) Files.deleteIfExists(file);
            if (directory != null) Files.deleteIfExists(directory);
            if (!joined()) throw new IOException("Retained FILE transfer has not joined");
        }
    }
}
