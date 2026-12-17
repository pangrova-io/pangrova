package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.IndexedFinalObjects;
import org.pangrova.protocol.catalog.LanceCompactionIndexCandidate;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.io.IOException;
import java.net.URI;
import java.nio.channels.SeekableByteChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

/** Original versioned object transfer for frozen SDK output, never a catalog grant. */
@Internal
public final class LanceCompactionFinalTransfer {
    private static final int MANIFEST = 0;
    private static final int TRANSACTION = 1;
    private static final String CONTENT_TYPE = "application/octet-stream";

    private LanceCompactionFinalTransfer() {}

    /** One scoped SDK owner; frozen descriptors and byte ranges remain fixed until every transfer joins. */
    public interface FrozenMetadata {
        MaintenanceStageObjectAuthority.Output output(int ordinal);
        SeekableByteChannel open(int ordinal) throws IOException;
    }

    /** Charges and joins exact provider ranges against the original Native Worker's cumulative budget. */
    public interface ReadAccounting {
        default void prepareRecovery(long[] exactExtents) {
            throw new IllegalStateException("Original indexed recovery budget is unavailable");
        }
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
        Objects.requireNonNull(accounting, "original cumulative readback budget");
        var original = publication.identity();
        requireRoute(location, original, accessor);
        var manifest = metadata.output(MANIFEST);
        var transaction = metadata.output(TRANSACTION);
        requireOutput(original.manifestUri(), manifest);
        requireOutput(original.transactionUri(), transaction);
        checkpoint.run();
        var session = publication.objects();
        session.requireActive();
        var existing = publication.reopenOriginalOutputs();
        MaintenanceStageObjectAuthority.Recorded txn = null;
        MaintenanceStageObjectAuthority.Recorded man = null;
        if (!existing.isEmpty()) {
            if (existing.size() != 2) throw new IllegalStateException("Incomplete original final metadata slots");
            // Compare both frozen descriptors before reopening either version. The catalog checks them again at join.
            txn = requireSlot(existing, location, original.root(), transaction);
            man = requireSlot(existing, location, original.root(), manifest);
            requireRetryable(txn);
            requireRetryable(man);
        }
        if (txn == null || man == null || txn.revision().isEmpty() || man.revision().isEmpty()) {
            var rows = session.reserveAll(List.of(transaction, manifest));
            if (rows.size() != 2) throw new IllegalStateException("Incomplete original final metadata slots");
            txn = requireSlot(rows, location, original.root(), transaction);
            man = requireSlot(rows, location, original.root(), manifest);
        }
        // Refuse before preparing either slot if the other original PUT has unknown outcome.
        requireRetryable(txn);
        requireRetryable(man);
        preflight(accessor, location, original.root(), txn);
        preflight(accessor, location, original.root(), man);
        var transactionReceipt = transferOne(session, txn, TRANSACTION, original.root(), accessor, location,
                metadata::open, checkpoint, accounting);
        var manifestReceipt = transferOne(session, man, MANIFEST, original.root(), accessor, location,
                metadata::open, checkpoint, accounting);
        session.requireActive();
        checkpoint.run();
        return new Uploaded(manifestReceipt, transactionReceipt);
    }

    /** Transfer the already qualified complete indexed roster under its one original slot owner. */
    static List<ExactReceipt> transferIndexed(IndexedFinalObjects session,
            LanceCompactionIndexCandidate.CompleteInventory proposal, ObjectStoreAccessor accessor,
            ObjectLocation location, FrozenMetadata frozen, Runnable checkpoint, ReadAccounting accounting)
            throws IOException {
        Objects.requireNonNull(accounting, "original cumulative readback budget");
        var identity = proposal.index().finalIdentity();
        requireRoute(location, identity, accessor);
        var outputs = proposal.outputs();
        for (int i = 0; i < outputs.size(); i++) {
            if (!outputs.get(i).equals(frozen.output(i))) {
                throw new IllegalStateException("Original indexed SDK output differs from its frozen roster");
            }
        }
        checkpoint.run();
        session.requireActive();
        var retained = session.reopenIndexedFinalOutputs();
        var reserved = retained.isEmpty() ? session.reserveIndexedAll(proposal) : retained;
        return transferIndexedReserved(session, proposal, accessor, location, reserved, frozen::open,
                checkpoint, accounting);
    }

    record ResumedIndexed(LanceCompactionIndexCandidate.CompleteInventory inventory, List<ExactReceipt> receipts) {
        ResumedIndexed {
            receipts = List.copyOf(receipts);
        }
    }

    /** Recheck existing immutable versions after restart, before considering a new SDK remap. */
    static Optional<ResumedIndexed> resumeIndexed(IndexedFinalObjects session,
            LanceCompactionAuthority.StageSource source, LanceCompactionAuthority.FinalIdentity identity,
            ObjectStoreAccessor accessor, ObjectLocation location, Runnable checkpoint, ReadAccounting accounting)
            throws IOException {
        Objects.requireNonNull(accounting, "original cumulative readback budget");
        requireRoute(location, identity, accessor);
        checkpoint.run();
        session.requireActive();
        var retained = session.reopenIndexedFinalOutputs();
        if (retained.isEmpty()) return Optional.empty();
        // The SDK allocates a new successor on every remap. Never replace even one recorded member.
        var inventory = LanceCompactionIndexCandidate.reopen(source, identity,
                retained.stream().map(row -> row.slot().output()).toList());
        for (var row : retained) {
            requireRetryable(row);
            if (row.state() == CatalogWriteObjectState.RESERVED) {
                throw new IllegalStateException("Original indexed output still requires its frozen SDK spool");
            }
        }
        var originalSlots = LanceFinalizationObjectClient.requireIndexedReservations(
                identity, inventory.outputs(), retained);
        var extents = orderIndexedOutputs(identity, inventory.outputs(), originalSlots, location).stream()
                .mapToLong(item -> item.row().slot().output().bytes()).toArray();
        accounting.prepareRecovery(extents);
        var receipts = transferIndexedReserved(session, inventory, accessor, location, retained, ordinal -> {
            throw new IllegalStateException("Indexed recovery cannot open unacknowledged bytes");
        }, checkpoint, accounting);
        return Optional.of(new ResumedIndexed(inventory, receipts));
    }

    private static List<ExactReceipt> transferIndexedReserved(IndexedFinalObjects session,
            LanceCompactionIndexCandidate.CompleteInventory proposal, ObjectStoreAccessor accessor,
            ObjectLocation location, List<Recorded> reserved, FrozenOpener opener, Runnable checkpoint,
            ReadAccounting accounting) throws IOException {
        var identity = proposal.index().finalIdentity();
        var outputs = proposal.outputs();
        var exact = LanceFinalizationObjectClient.requireIndexedReservations(identity, outputs, reserved);
        var ordered = orderIndexedOutputs(identity, outputs, exact, location);
        for (var item : ordered) requireRetryable(item.row());
        for (var item : ordered) preflight(accessor, location, identity.root(), item.row());
        var receipts = new ArrayList<ExactReceipt>(ordered.size());
        for (var item : ordered) {
            receipts.add(transferOne(session, item.row(), item.ordinal(), identity.root(), accessor, location,
                    opener, checkpoint, accounting));
        }
        session.requireActive();
        proposal.verifyJoined(receipts, session.verifiedOutputs());
        checkpoint.run();
        return List.copyOf(receipts);
    }

    private record IndexedOutput(Recorded row, int ordinal) {}

    private static List<IndexedOutput> orderIndexedOutputs(LanceCompactionAuthority.FinalIdentity identity,
            List<MaintenanceStageObjectAuthority.Output> outputs, List<Recorded> rows, ObjectLocation location) {
        var ordered = new ArrayList<IndexedOutput>(rows.size());
        IndexedOutput manifest = null;
        IndexedOutput transaction = null;
        for (int i = 0; i < outputs.size(); i++) {
            var output = outputs.get(i);
            var item = new IndexedOutput(requireSlot(rows, location, identity.root(), output), i);
            if (output.uri().equals(identity.manifestUri())) {
                manifest = item;
            } else if (output.uri().equals(identity.transactionUri())) {
                transaction = item;
            } else {
                ordered.add(item);
            }
        }
        ordered.add(Objects.requireNonNull(transaction, "original transaction"));
        ordered.add(Objects.requireNonNull(manifest, "original manifest"));
        return ordered;
    }

    private static void requireRoute(ObjectLocation location, LanceCompactionAuthority.FinalIdentity original,
            ObjectStoreAccessor accessor) {
        var root = URI.create(original.root());
        if (!Sha256Digests.equalSha256(original.scopeSha256(), location.revisionScopeSha256())
                || !location.profile().matchesScheme(root.getScheme())
                || !location.profile().bucket().equals(root.getRawAuthority())
                || !("/" + location.baseKey()).equals(root.getRawPath())
                || !accessor.supportsExactVersionReads() || accessor.storageType() != location.profile().type()) {
            throw new IllegalArgumentException("Final COMPACT storage differs from its original route");
        }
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

    @FunctionalInterface
    private interface FrozenOpener {
        SeekableByteChannel open(int ordinal) throws IOException;
    }

    private static ExactReceipt transferOne(MaintenanceStageObjectAuthority.Session session,
            MaintenanceStageObjectAuthority.Recorded row, int ordinal, String root, ObjectStoreAccessor accessor,
            ObjectLocation location, FrozenOpener opener, Runnable checkpoint, ReadAccounting accounting)
            throws IOException {
        var slot = row.slot();
        var reservation = new OriginalSlot(session, slot, checkpoint);
        var path = relative(root, slot.output());
        checkpoint.run();
        session.requireActive();
        var verified = verifyRange(slot.output().bytes(), accounting, reserve -> switch (row.state()) {
            case RESERVED -> {
                try (var bytes = opener.open(ordinal)) {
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
        var original = new LanceFinalizationRangeJoin(bytes, accounting);
        try {
            var verified = verify.read(original::reserve);
            original.complete();
            return verified;
        } catch (IOException | RuntimeException | Error failure) {
            try {
                original.abort();
            } catch (RuntimeException | Error abortFailure) {
                if (abortFailure != failure) failure.addSuppressed(abortFailure);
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
