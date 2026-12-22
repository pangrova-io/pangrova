package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.object.ExactReadDrain;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.FrozenStageReadAssignment;
import org.pangrova.protocol.stage.FrozenStageReadCommand;

import java.io.IOException;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.util.List;
import java.util.Objects;

/** Joins one admitted frozen read and its dedicated provider before returning any observation. */
@Internal
public final class WorkerFrozenStageReadOwner implements FrozenStageReadHandler {
    private static final int MAX_WINDOW_BYTES = 1024 * 1024;

    /** Authenticates the caller and resolves only the exact recorded issuance in the private control plane. */
    @FunctionalInterface
    public interface OriginalResolver {
        Issued requireOriginal(X509Certificate caller, FrozenStageReadCommand command) throws IOException;
    }

    /** A specific original read. Claim performs its durable one-attempt compare-and-set before any provider I/O. */
    public interface Issued {
        /** The durable original control locator. */
        FrozenStageReadCommand command();
        /** The exact original physical Worker assignment. */
        FrozenStageReadAssignment assignment();
        /** Acquires the durable read exactly once. */
        Claim claim() throws IOException;
        /** Records the verified byte count only after both the claim and its provider have joined. */
        void recordJoined(long verifiedBytes) throws IOException;

        /** A claimed attempt that stopped and closed its claim before opening a storage owner. */
        default void recordStoppedBeforeStorage() throws IOException {
            throw new IOException("Original frozen FILE stop acknowledgement is unavailable");
        }

        /** A failed read whose exact responses, provider and claim have all joined. */
        default void recordStoppedAfterStorageJoined() throws IOException {
            throw new IOException("Original frozen FILE storage exit acknowledgement is unavailable");
        }
    }

    /** Resource lifetime and current authority for the same authenticated attempt; not a write capability. */
    public interface Claim extends AutoCloseable {
        /** Refreshes the current claim at the original Worker and fence. */
        FrozenStageReadAssignment currentAssignment();
        /** Returns the entire current immutable roster. */
        List<FrozenStageFile> currentRoster();
        /** Resolves one selected member against current authority before and after I/O. */
        FrozenStageFile currentFile(FrozenStageFile expected);
        @Override void close() throws IOException;
    }

    @FunctionalInterface
    public interface Provider {
        /** Opens one dedicated provider whose lifetime the read owns. */
        ObjectStoreAccessorProvider open() throws IOException;
    }

    private final WorkerExecutionIdentity worker;
    private final Clock clock;
    private final ObjectLocation destination;
    private final ManagedFileCapabilityKeyring keys;
    private final Provider provider;
    private final OriginalResolver original;
    private final int windowBytes;

    /** Constructs one owner with a locally configured backend and independently authenticated resolver. */
    public WorkerFrozenStageReadOwner(WorkerExecutionIdentity worker, Clock clock, ObjectLocation destination,
            ManagedFileCapabilityKeyring keys, Provider provider, OriginalResolver original, int windowBytes) {
        this.worker = Objects.requireNonNull(worker);
        this.clock = Objects.requireNonNull(clock);
        this.destination = Objects.requireNonNull(destination);
        this.keys = Objects.requireNonNull(keys);
        this.provider = Objects.requireNonNull(provider);
        this.original = Objects.requireNonNull(original);
        if (windowBytes <= 0 || windowBytes > MAX_WINDOW_BYTES) {
            throw new IllegalArgumentException("Stage FILE read requires a bounded range window");
        }
        this.windowBytes = windowBytes;
    }

    /** Verifies the actual local owner before exposing the private listener. */
    public void requireInstallation(WorkerExecutionIdentity expectedWorker, String expectedBackend) {
        if (!worker.equals(expectedWorker)
                || !Sha256Digests.equalSha256(destination.revisionScopeSha256(), expectedBackend)) {
            throw new IllegalArgumentException("Frozen FILE read owner differs from the accepted Worker installation");
        }
    }

    @Override
    public FrozenStageReadHandler.JoinedRead read(X509Certificate coordinator, FrozenStageReadCommand command)
            throws IOException {
        var issued = original.requireOriginal(coordinator, command);
        var assignment = issued.assignment();
        if (!command.equals(issued.command())
                || !command.equals(FrozenStageReadCommand.from(command.issuanceEventId(), assignment))
                || !assignment.seal().getAttempt().getWorkerExecutionIdentity().equals(worker.toProto())
                || !Sha256Digests.equalSha256(assignment.backendSha256(), destination.revisionScopeSha256())
                || clock.millis() >= assignment.seal().getDeadlineEpochMs()) {
            throw new IllegalStateException("Stage FILE read differs from the original admitted Worker assignment");
        }
        RuntimeException beforeStorage = null;
        StorageRead storage = null;
        try (var claim = issued.claim()) {
            try {
                if (!assignment.equals(claim.currentAssignment())) {
                    throw new IllegalStateException("Stage FILE claim differs from the original admitted assignment");
                }
            } catch (RuntimeException stopped) {
                beforeStorage = stopped;
            }
            if (beforeStorage == null) storage = readStorage(assignment, claim);
        } catch (IOException | RuntimeException | Error cleanupOrReadFailure) {
            if (beforeStorage != null && beforeStorage != cleanupOrReadFailure) {
                cleanupOrReadFailure.addSuppressed(beforeStorage);
            }
            throw cleanupOrReadFailure;
        }
        if (beforeStorage != null) {
            // Neither provider.open nor any object operation was called; Claim.close succeeded.
            try {
                issued.recordStoppedBeforeStorage();
            } catch (IOException | RuntimeException acknowledgementFailure) {
                if (beforeStorage != acknowledgementFailure) beforeStorage.addSuppressed(acknowledgementFailure);
            }
            throw beforeStorage;
        }
        var outcome = Objects.requireNonNull(storage);
        if (outcome.stopped() != null) {
            var stopped = outcome.stopped();
            // The provider and original claim both returned from close, and no request remains unproved.
            try {
                issued.recordStoppedAfterStorageJoined();
            } catch (IOException | RuntimeException acknowledgementFailure) {
                if (stopped != acknowledgementFailure) stopped.addSuppressed(acknowledgementFailure);
            }
            if (stopped instanceof IOException io) throw io;
            throw (RuntimeException) stopped;
        }
        var result = Objects.requireNonNull(outcome.readback());
        issued.recordJoined(result.verifiedBytes());
        return new FrozenStageReadHandler.JoinedRead(command.issuanceEventId(), result);
    }

    private record StorageRead(StageFrozenFileReadback.Readback readback, Exception stopped) {}

    private StorageRead readStorage(FrozenStageReadAssignment assignment, Claim claim) throws IOException {
        var budget = new CopyTaskReadBudget(assignment.maxReadBytes());
        var drain = new ExactReadDrain();
        Exception stopped = null;
        try (var owner = provider.open()) {
            if (owner.storageType() != destination.profile().type()) {
                throw new IllegalStateException("Stage FILE read provider differs from the admitted destination");
            }
            var accessor = owner.accessor(destination.profile());
            try {
                var readback = StageFrozenFileReadback.verifyIssued(assignment, worker, clock, claim::currentAssignment,
                        claim::currentRoster, claim::currentFile, keys, destination, accessor,
                        budget::reserve, windowBytes, drain);
                return new StorageRead(readback, null);
            } catch (IOException | RuntimeException failure) {
                if (!drain.allOperationsJoined()) throw failure;
                stopped = failure;
            }
        } catch (IOException | RuntimeException | Error notJoined) {
            if (stopped != null && stopped != notJoined) notJoined.addSuppressed(stopped);
            throw notJoined;
        }
        return new StorageRead(null, Objects.requireNonNull(stopped));
    }
}
