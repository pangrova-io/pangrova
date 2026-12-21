package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.FrozenStageFile;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.ExactManagedFileReader;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.object.ExactReadDrain;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.FrozenStageReadAssignment;

import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.time.Clock;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

/** Exact physical source read under an already-admitted private Worker operation. */
@Internal
public final class StageFrozenFileReadback {
    private StageFrozenFileReadback() {}

    /** Successful joined read evidence only; never a child write, admission, or publication receipt. */
    public record Readback(FrozenStageReadAssignment assignment, long verifiedBytes) {
        public Readback {
            Objects.requireNonNull(assignment);
            if (verifiedBytes < 0 || verifiedBytes > assignment.maxReadBytes()) {
                throw new IllegalArgumentException("Stage FILE readback exceeded its original grant");
            }
        }

        @Override public String toString() { return "Stage FILE readback[bytes=" + verifiedBytes + "]"; }
    }

    /** Re-observes the separately admitted exact read; this grants no write or publication authority. */
    public static Readback verifyIssued(FrozenStageReadAssignment original, WorkerExecutionIdentity local, Clock clock,
            Supplier<FrozenStageReadAssignment> current, Supplier<List<FrozenStageFile>> currentRoster,
            Function<FrozenStageFile, FrozenStageFile> currentFile, ManagedFileCapabilityKeyring keys,
            ObjectLocation location, ObjectStoreAccessor accessor, LongConsumer reserveRead, int windowBytes)
            throws IOException {
        return verifyIssued(original, local, clock, current, currentRoster, currentFile, keys, location, accessor,
                reserveRead, windowBytes, null);
    }

    static Readback verifyIssued(FrozenStageReadAssignment original, WorkerExecutionIdentity local, Clock clock,
            Supplier<FrozenStageReadAssignment> current, Supplier<List<FrozenStageFile>> currentRoster,
            Function<FrozenStageFile, FrozenStageFile> currentFile, ManagedFileCapabilityKeyring keys,
            ObjectLocation location, ObjectStoreAccessor accessor, LongConsumer reserveRead, int windowBytes,
            ExactReadDrain drain) throws IOException {
        Objects.requireNonNull(original);
        Objects.requireNonNull(local);
        Objects.requireNonNull(clock);
        Objects.requireNonNull(current);
        if (!original.seal().getAttempt().getWorkerExecutionIdentity().equals(local.toProto())
                || !Sha256Digests.equalSha256(original.backendSha256(), location.revisionScopeSha256())) {
            throw new IllegalStateException("Issued Stage FILE read belongs to another Worker or storage scope");
        }
        Runnable checkpoint = () -> {
            if (clock.millis() >= original.seal().getDeadlineEpochMs() || !original.equals(current.get())
                    || clock.millis() >= original.seal().getDeadlineEpochMs()) {
                throw new IllegalStateException("Issued Stage FILE read is not current");
            }
        };
        checkpoint.run();
        var roster = List.copyOf(currentRoster.get());
        if (roster.size() != original.expectedFiles() || roster.stream().anyMatch(row ->
                !original.importId().equals(row.importId())
                        || !original.manifestSha256().equals(row.manifestSha256())
                        || !original.rowManifestSha256().equals(row.rowManifestSha256())
                        || !StageImportRows.childExecutionId(original.importId()).equals(row.childExecutionId()))) {
            throw new IllegalStateException("Frozen Stage FILE roster does not belong to the issued read");
        }
        long verified = verifyRoster(roster, original.maxReadBytes(), currentRoster, currentFile, keys, location,
                accessor, reserveRead, checkpoint, windowBytes, drain);
        return new Readback(original, verified);
    }

    /**
     * Verify one admitted row roster, without allowing a partial receipt. The amount authorized
     * comes from the already validated task, never from request metadata or the observed object.
     */
    public static long verifyRoster(List<FrozenStageFile> expected, long admittedBytes,
            Supplier<List<FrozenStageFile>> currentRoster, Function<FrozenStageFile, FrozenStageFile> current,
            ManagedFileCapabilityKeyring keys, ObjectLocation location, ObjectStoreAccessor accessor,
            LongConsumer reserveRead, Runnable checkpoint, int windowBytes) throws IOException {
        return verifyRoster(expected, admittedBytes, currentRoster, current, keys, location, accessor,
                reserveRead, checkpoint, windowBytes, null);
    }

    private static long verifyRoster(List<FrozenStageFile> expected, long admittedBytes,
            Supplier<List<FrozenStageFile>> currentRoster, Function<FrozenStageFile, FrozenStageFile> current,
            ManagedFileCapabilityKeyring keys, ObjectLocation location, ObjectStoreAccessor accessor,
            LongConsumer reserveRead, Runnable checkpoint, int windowBytes, ExactReadDrain drain) throws IOException {
        Objects.requireNonNull(expected);
        if (expected.isEmpty() || expected.size() > StageImportManifest.MAX_SOURCES || admittedBytes < 0) {
            throw new IllegalArgumentException("No bounded Stage FILE roster was admitted");
        }
        var rows = List.copyOf(expected);
        Objects.requireNonNull(current);
        Objects.requireNonNull(currentRoster);
        Objects.requireNonNull(reserveRead);
        Objects.requireNonNull(checkpoint);
        var head = rows.get(0);
        var sources = new HashSet<String>();
        long expectedBytes = 0;
        // Reject mixed or duplicate roster subjects before performing any provider I/O.
        for (var row : rows) {
            if (!head.importId().equals(row.importId()) || !head.manifestSha256().equals(row.manifestSha256())
                    || !head.rowManifestSha256().equals(row.rowManifestSha256())
                    || !head.childExecutionId().equals(row.childExecutionId()) || !sources.add(row.sourceSha256())
                    || row.revision().object().size() > admittedBytes - expectedBytes) {
                throw new IllegalArgumentException("Stage FILE roster differs from the admitted write");
            }
            expectedBytes += row.revision().object().size();
        }
        checkpoint.run();
        requireCurrentRoster(rows, currentRoster);
        long copied = 0;
        try (var sink = OutputStream.nullOutputStream()) {
            for (var row : rows) {
                checkpoint.run();
                copied = Math.addExact(copied, verify(row, () -> current.apply(row), keys,
                        location, accessor, reserveRead, checkpoint, windowBytes, sink, drain));
            }
        }
        // A cancellation after the final range still prevents the enclosing task from reporting success.
        checkpoint.run();
        if (copied != expectedBytes) throw new IOException("Stage FILE roster readback is incomplete");
        requireCurrentRoster(rows, currentRoster);
        checkpoint.run();
        return copied;
    }

    private static void requireCurrentRoster(List<FrozenStageFile> rows, Supplier<List<FrozenStageFile>> current) {
        if (!rows.equals(current.get())) {
            throw new IllegalStateException("Stage FILE roster differs from the complete current frozen selection");
        }
    }

    /**
     * Read and hash the complete reserved version. The caller must discard the sink if verification
     * fails; successful physical readback is not authority to admit a child write or publish a snapshot.
     */
    public static long verify(FrozenStageFile expected, Supplier<FrozenStageFile> current,
            ManagedFileCapabilityKeyring keys, ObjectLocation location, ObjectStoreAccessor accessor,
            LongConsumer reserveRead, Runnable checkpoint, int windowBytes, OutputStream sink) throws IOException {
        return verify(expected, current, keys, location, accessor, reserveRead, checkpoint, windowBytes, sink, null);
    }

    private static long verify(FrozenStageFile expected, Supplier<FrozenStageFile> current,
            ManagedFileCapabilityKeyring keys, ObjectLocation location, ObjectStoreAccessor accessor,
            LongConsumer reserveRead, Runnable checkpoint, int windowBytes, OutputStream sink, ExactReadDrain drain)
            throws IOException {
        Objects.requireNonNull(expected);
        Objects.requireNonNull(current);
        Objects.requireNonNull(sink);
        var reader = ExactManagedFileReader.open(expected.locator(), keys, () -> {
            var live = current.get();
            if (!expected.equals(live)) throw new IllegalStateException("Original Stage FILE selection retired");
            return live.revision();
        }, location, accessor, reserveRead, checkpoint, drain);
        var sha256 = Sha256Digests.sha256();
        long copied = reader.copyRangeTo(0, reader.sizeBytes(), windowBytes, new DigestOutputStream(sink, sha256));
        String observed = HexFormat.of().formatHex(sha256.digest());
        if (copied != expected.revision().object().size()
                || !Sha256Digests.equalSha256(expected.revision().object().checksum(), observed)) {
            throw new IOException("Frozen Stage FILE readback differs from its original length or digest");
        }
        return copied;
    }
}
