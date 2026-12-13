package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.io.IOException;
import java.net.URI;
import java.nio.channels.SeekableByteChannel;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

/** The original COMPACT owner transfers two frozen SDK objects without granting catalog publication. */
@Internal
public final class LanceCompactionFinalTransfer {
    private static final int MANIFEST = 0;
    private static final int TRANSACTION = 1;
    private static final String CONTENT_TYPE = "application/octet-stream";

    private LanceCompactionFinalTransfer() {}

    /** One scoped SDK owner; frozen descriptors and byte ranges cannot change until both transfers join. */
    public interface FrozenMetadata {
        MaintenanceStageObjectAuthority.Output output(int ordinal);
        SeekableByteChannel open(int ordinal) throws IOException;
    }

    /** Charges and finishes the one exact response in the original Native Worker budget. */
    public interface ReadAccounting {
        void begin(long bytes);
        void finish(long verifiedBytes);
        void abort();
    }

    /** Original task slots only; this has no source table row or catalog publication authority. */
    record OriginalSlots(LanceCompactionAuthority.FinalIdentity identity,
            MaintenanceStageObjectAuthority.Session objects,
            Supplier<List<MaintenanceStageObjectAuthority.Recorded>> inventory) {
        OriginalSlots {
            Objects.requireNonNull(identity);
            Objects.requireNonNull(objects);
            Objects.requireNonNull(inventory);
        }

        static OriginalSlots from(LanceCompactionAuthority.FinalPublication publication) {
            return new OriginalSlots(publication.identity(), publication.objects(), publication.originalInventory());
        }

        List<MaintenanceStageObjectAuthority.Recorded> reopenOriginalOutputs() {
            return LanceCompactionAuthority.reopenFinalOutputs(objects, inventory);
        }
    }

    /** Verified uploads for independent native observation; not a catalog publication or terminal proof. */
    public record Uploaded(ExactReceipt manifest, ExactReceipt transaction) {}

    /**
     * Keep the original two-object reservation and exact retained bytes on replay.
     * A known acknowledgement can be recovered without reading the candidate's local spool.
     */
    static Uploaded transfer(OriginalSlots publication,
            ObjectStoreAccessor accessor, ObjectLocation location, FrozenMetadata metadata, Runnable checkpoint,
            ReadAccounting accounting) throws IOException {
        var recovered = recover(publication, accessor, location, checkpoint, accounting);
        if (recovered.isPresent()) return recovered.orElseThrow();
        var original = publication.identity();
        var manifest = metadata.output(MANIFEST);
        var transaction = metadata.output(TRANSACTION);
        requireOutput(original.manifestUri(), manifest);
        requireOutput(original.transactionUri(), transaction);
        checkpoint.run();
        var session = publication.objects();
        session.requireActive();
        var rows = session.reserveAll(List.of(transaction, manifest));
        if (rows.size() != 2) throw new IllegalStateException("Incomplete original final metadata slots");
        var txn = requireSlot(rows, location, original.root(), transaction);
        var man = requireSlot(rows, location, original.root(), manifest);
        // Refuse before preparing either slot if the other original PUT has unknown outcome.
        requireRetryable(txn);
        requireRetryable(man);
        preflight(accessor, location, original.root(), txn);
        preflight(accessor, location, original.root(), man);
        var transactionReceipt = transferOne(session, txn, TRANSACTION, original.root(), accessor, location,
                metadata, checkpoint, accounting);
        var manifestReceipt = transferOne(session, man, MANIFEST, original.root(), accessor, location,
                metadata, checkpoint, accounting);
        session.requireActive();
        checkpoint.run();
        return new Uploaded(manifestReceipt, transactionReceipt);
    }

    /**
     * Reopen a fully acknowledged pair without constructing or reading a private SDK candidate.
     * A missing or RESERVED member still needs its original, reproducible candidate bytes.
     */
    static Optional<Uploaded> recover(OriginalSlots publication,
            ObjectStoreAccessor accessor, ObjectLocation location, Runnable checkpoint, ReadAccounting accounting)
            throws IOException {
        Objects.requireNonNull(accounting, "original cumulative readback budget");
        var original = publication.identity();
        requireRoute(location, original, accessor);
        checkpoint.run();
        var rows = publication.reopenOriginalOutputs();
        if (rows.isEmpty()) return Optional.empty();
        if (rows.size() != 2) throw new IllegalStateException("Incomplete original final metadata slots");
        var txn = recorded(rows, original.transactionUri(), location, original.root());
        var man = recorded(rows, original.manifestUri(), location, original.root());
        requireRetryable(txn);
        requireRetryable(man);
        if (txn.revision().isEmpty() || man.revision().isEmpty()) return Optional.empty();
        var session = publication.objects();
        var transaction = recoverOne(session, txn, original.root(), accessor, location, checkpoint, accounting);
        var manifest = recoverOne(session, man, original.root(), accessor, location, checkpoint, accounting);
        session.requireActive();
        checkpoint.run();
        return Optional.of(new Uploaded(manifest, transaction));
    }

    private static void requireRoute(ObjectLocation location, LanceCompactionAuthority.FinalIdentity original,
            ObjectStoreAccessor accessor) {
        var root = URI.create(original.root());
        if (!original.scopeSha256().equals(location.revisionScopeSha256())
                || !location.profile().matchesScheme(root.getScheme())
                || !location.profile().bucket().equals(root.getRawAuthority())
                || !("/" + location.baseKey()).equals(root.getRawPath())
                || !accessor.supportsExactVersionReads() || accessor.storageType() != location.profile().type()) {
            throw new IllegalArgumentException("Final COMPACT storage differs from its original route");
        }
    }

    private static MaintenanceStageObjectAuthority.Recorded recorded(
            List<MaintenanceStageObjectAuthority.Recorded> rows, String uri, ObjectLocation location, String root) {
        var output = rows.stream().map(row -> row.slot().output()).filter(member -> member.uri().equals(uri))
                .findFirst().orElseThrow(() -> new IllegalStateException("Original final metadata slot is missing"));
        requireOutput(uri, output);
        return requireSlot(rows, location, root, output);
    }

    private static ExactReceipt recoverOne(MaintenanceStageObjectAuthority.Session session,
            MaintenanceStageObjectAuthority.Recorded row, String root, ObjectStoreAccessor accessor,
            ObjectLocation location, Runnable checkpoint, ReadAccounting accounting) throws IOException {
        var slot = row.slot();
        var verified = verifyRange(slot.output().bytes(), accounting,
                reserve -> ReservedObjectTransfer.recoverAcknowledged(accessor, location, relative(root, slot.output()),
                        new OriginalSlot(session, slot, checkpoint), reserve));
        return new ExactReceipt(slot.output().uri(), verified.revision(), verified.sha256());
    }

    private static void requireOutput(String uri, MaintenanceStageObjectAuthority.Output output) {
        if (!uri.equals(output.uri()) || output.bytes() <= 0
                || output.bytes() > LanceCompactionAuthority.MAX_FINAL_METADATA_BYTES) {
            throw new IllegalArgumentException("Frozen final object differs from its original role or budget");
        }
    }

    private static MaintenanceStageObjectAuthority.Recorded requireSlot(
            List<MaintenanceStageObjectAuthority.Recorded> rows, ObjectLocation location, String root,
            MaintenanceStageObjectAuthority.Output output) {
        var row = rows.stream().filter(candidate -> candidate.slot().output().equals(output)).findFirst()
                .orElseThrow(() -> new IllegalStateException("Original final metadata slot was not retained"));
        if (!location.exactTarget(relative(root, output), output.bytes()).equals(row.slot().target())) {
            throw new IllegalStateException("Original final metadata slot target differs");
        }
        return row;
    }

    private static String relative(String root, MaintenanceStageObjectAuthority.Output output) {
        return output.uri().substring(root.length() + 1);
    }

    private static void requireRetryable(MaintenanceStageObjectAuthority.Recorded row) {
        if (row.state() == CatalogWriteObjectState.STARTED) {
            throw new IllegalStateException("Final COMPACT PUT outcome is unknown; refusing to resubmit");
        }
    }

    private static void preflight(ObjectStoreAccessor accessor, ObjectLocation location, String root,
            MaintenanceStageObjectAuthority.Recorded row) {
        var output = row.slot().output();
        if (row.state() == CatalogWriteObjectState.RESERVED
                && !ReservedObjectTransfer.preflight(accessor, location, relative(root, output),
                        output.bytes(), output.sha256()).target().equals(row.slot().target())) {
            throw new IllegalStateException("Final COMPACT PUT route changed before submission");
        }
    }

    private static ExactReceipt transferOne(MaintenanceStageObjectAuthority.Session session,
            MaintenanceStageObjectAuthority.Recorded row, int ordinal, String root, ObjectStoreAccessor accessor,
            ObjectLocation location, FrozenMetadata metadata, Runnable checkpoint, ReadAccounting accounting)
            throws IOException {
        var slot = row.slot();
        var reservation = new OriginalSlot(session, slot, checkpoint);
        var path = relative(root, slot.output());
        checkpoint.run();
        session.requireActive();
        var verified = verifyRange(slot.output().bytes(), accounting, reserve -> switch (row.state()) {
            case RESERVED -> {
                try (var bytes = metadata.open(ordinal)) {
                    yield ReservedObjectTransfer.submitPrepared(accessor, location, path, reservation, bytes,
                            CONTENT_TYPE, reserve);
                }
            }
            case ACKNOWLEDGED, VERIFIED ->
                ReservedObjectTransfer.recoverAcknowledged(accessor, location, path, reservation, reserve);
            case STARTED -> throw new IllegalStateException("Final COMPACT PUT outcome is unknown");
        });
        return new ExactReceipt(slot.output().uri(), verified.revision(), verified.sha256());
    }

    @FunctionalInterface
    private interface Verify {
        ReservedObjectTransfer.Verified read(LongConsumer reserve) throws IOException;
    }

    private static ReservedObjectTransfer.Verified verifyRange(long bytes, ReadAccounting accounting, Verify verify)
            throws IOException {
        boolean[] started = {false};
        try {
            var verified = verify.read(requested -> {
                // Each final metadata slot fits in the exact reader's one 8 MiB window.
                if (started[0] || requested != bytes) {
                    throw new IllegalStateException("Unexpected original Lance metadata verification range");
                }
                accounting.begin(requested);
                started[0] = true;
            });
            if (!started[0]) throw new IllegalStateException("Original Lance metadata readback did not run");
            accounting.finish(bytes);
            return verified;
        } catch (IOException | RuntimeException | Error failure) {
            if (started[0]) {
                try {
                    accounting.abort();
                } catch (RuntimeException | Error abortFailure) {
                    if (abortFailure != failure) failure.addSuppressed(abortFailure);
                }
            }
            throw failure;
        }
    }

    private record OriginalSlot(MaintenanceStageObjectAuthority.Session session,
            MaintenanceStageObjectAuthority.Slot slot, Runnable checkpoint)
            implements ReservedObjectTransfer.OriginalReservation {
        @Override public ReservedObjectTransfer.Intent intent() {
            return new ReservedObjectTransfer.Intent(slot.target(), slot.output().sha256());
        }
        @Override public void requireCurrent() { checkpoint.run(); }
        @Override public void start() { session.start(slot); }
        @Override public void acknowledge(ExactObjectRevision original) { session.acknowledge(slot, original); }
        @Override public ExactObjectRevision acknowledged() { return session.acknowledged(slot); }
        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision original, String observedSha256) {
            var confirmed = session.confirm(slot, original, observedSha256);
            return new ReservedObjectTransfer.Verified(confirmed.revision(), confirmed.sha256());
        }
    }
}
