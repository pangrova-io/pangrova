package org.pangrova.worker.maintenance;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.SeekableByteChannel;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.HashSet;
import java.util.Objects;

/** Closed ordinary Native output transferred via the same original V306 physical journal. */
final class WorkerLanceRewriteTransfer {
    private WorkerLanceRewriteTransfer() {}

    /** Borrowed original SDK output carrier; the original task keeps its owner until all transfers join. */
    interface ClosedOutput {
        int count();
        Member member(int index);
        SeekableByteChannel open(int index, long expectedBytes, Runnable checkpoint) throws IOException;
    }

    record Member(String relativePath, long bytes, String sha256) {
        Member {
            AcceptedSourceSnapshot.requireRelativePath(relativePath);
            if (bytes <= 0 || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid closed original SDK output member");
            }
        }
    }

    private record IndexedMember(int index, Member member) {}

    static CompactionStage.Receipt transfer(CompactionStage.Attempt attempt,
            MaintenanceStageObjectAuthority.Session session, String root, ObjectLocation location,
            ObjectStoreAccessor accessor, ClosedOutput closed, Runnable checkpoint) {
        var bounds = attempt.plan().budget();
        String resultUri = LanceCompactionAuthority.stageResultUri(root, attempt.attemptId());
        int count = closed.count();
        if (count < 2 || count > bounds.maxOutputFilesPerGroup()) {
            throw new IllegalStateException("Original SDK output count differs from its grant");
        }
        var inventory = new LinkedHashMap<MaintenanceStageObjectAuthority.Output, IndexedMember>();
        var paths = new HashSet<String>();
        long bytes = 0;
        for (int i = 0; i < count; i++) {
            checkpoint.run();
            var member = closed.member(i);
            String uri = root + "/" + member.relativePath();
            if ((i == 0 && !uri.equals(resultUri)) || (i != 0 && !member.relativePath().startsWith("data/"))) {
                throw new IllegalStateException("Original SDK output has the wrong physical role");
            }
            bytes = Math.addExact(bytes, member.bytes());
            var output = new MaintenanceStageObjectAuthority.Output(uri, member.bytes(), member.sha256());
            if (bytes > bounds.maxOutputBytesPerGroup() || !paths.add(uri)
                    || inventory.putIfAbsent(output, new IndexedMember(i, member)) != null) {
                throw new IllegalStateException("Original SDK output inventory exceeds its grant");
            }
            ReservedObjectTransfer.preflight(accessor, location, member.relativePath(),
                    member.bytes(), member.sha256());
        }
        // One conservative output-readback reserve was carved from the original grant before the Native source opened.
        var slots = session.reserveAll(new ArrayList<>(inventory.keySet()));
        if (slots.size() != inventory.size()) {
            throw new IllegalStateException("Incomplete original physical reservation");
        }
        for (var row : slots) {
            checkpoint.run();
            session.requireActive();
            var selected = Objects.requireNonNull(inventory.get(row.slot().output()));
            transferMember(session, accessor, location, closed, checkpoint, row, selected);
        }
        var verified = session.verifiedOutputs();
        if (verified.size() != count || verified.stream().mapToLong(v -> v.revision().sizeBytes()).sum() != bytes) {
            throw new IllegalStateException("Original SDK verified output differs from its closed inventory");
        }
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), root);
        var membership = CatalogObjectMembership.verifyExact(scope, verified.stream()
                .map(v -> new CatalogObjectMembership.Required(v.uri(), v.revision().sizeBytes())).iterator(),
                verified.iterator());
        var result = verified.stream().filter(value -> value.uri().equals(resultUri)).findFirst().orElseThrow();
        return new CompactionStage.Receipt(attempt.identity(), membership.digest(scope),
                MaintenanceStageObjectAuthority.resultReference(result), count, bytes);
    }

    private static void transferMember(MaintenanceStageObjectAuthority.Session session, ObjectStoreAccessor accessor,
            ObjectLocation location, ClosedOutput closed, Runnable checkpoint,
            MaintenanceStageObjectAuthority.Recorded row, IndexedMember selected) {
        var member = selected.member();
        var reservation = new OriginalSlot(session, row.slot(), checkpoint);
        try {
            switch (row.state()) {
                case RESERVED -> {
                    try (var source = closed.open(selected.index(), member.bytes(), checkpoint)) {
                        ReservedObjectTransfer.submitPrepared(accessor, location, member.relativePath(), reservation,
                                source, "application/octet-stream");
                    }
                }
                case ACKNOWLEDGED, VERIFIED -> ReservedObjectTransfer.recoverAcknowledged(accessor, location,
                        member.relativePath(), reservation);
                case STARTED -> throw new IllegalStateException("Original maintenance PUT outcome is unresolved");
                default -> throw new IllegalStateException("Unknown original maintenance physical state");
            }
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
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
            var verified = session.confirm(slot, original, observedSha256);
            return new ReservedObjectTransfer.Verified(verified.revision(), verified.sha256());
        }
    }

}
