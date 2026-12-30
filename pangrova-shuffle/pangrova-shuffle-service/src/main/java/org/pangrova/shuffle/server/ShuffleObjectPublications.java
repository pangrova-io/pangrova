package org.pangrova.shuffle.server;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.shuffle.server.MetaShuffleLedger.Snapshot;
import org.pangrova.shuffle.server.ShuffleSubmissions.Entry;
import org.pangrova.shuffle.server.ShuffleSubmissions.Phase;
import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.shuffle.server.MetaShuffleBatches.inventory;

/** MetaServer records one irreversible submission per slot, including unresolved provider effects. */
final class ShuffleObjectPublications {
    record Admission(UUID allocation, String query, String writer, String incarnation, long fence) {}

    record Slot(UUID id, UUID reservation, Admission admission, String shuffle, String logical, StorageType provider,
            String scope, String physicalKey, long size, String sha256) {
        Slot {
            if (size < 0 || !Sha256Digests.isSha256Hex(sha256) || !Sha256Digests.isSha256Hex(scope)
                    || !logical.startsWith(shuffle + "/") || admission.fence() <= 0
                    || !physicalKey.endsWith(path(admission.allocation(), reservation, id))) {
                throw new IllegalArgumentException("Invalid reserved shuffle slot");
            }
        }

        String path() {
            return path(admission.allocation(), reservation, id);
        }

        private static String path(UUID allocation, UUID reservation, UUID id) {
            return "@submissions/tracked/" + allocation + "/" + reservation + "/" + id;
        }

        @Override
        public String toString() {
            return "Slot[provider=" + provider + ", size=" + size + ", identity=REDACTED]";
        }

        void require(ExactObjectRevision receipt) {
            if (provider != receipt.provider() || !Sha256Digests.equalSha256(scope, receipt.scopeSha256())
                    || !physicalKey.equals(receipt.objectKey()) || size != receipt.sizeBytes()) {
                throw new IllegalArgumentException("Physical revision differs from exact submission authority");
            }
        }
    }

    record Winner(Slot slot, ExactObjectRevision revision) {
        Winner { slot.require(revision); }
    }

    private final MetaShuffleLedger ledger;

    ShuffleObjectPublications(MetaShuffleLedger ledger) {
        this.ledger = Objects.requireNonNull(ledger);
    }

    Slot reserve(UUID owner, String shuffle, String logical, ObjectLocation location, long size, String sha,
            ObjectStoreAccessor.TargetPreflight preflight) {
        if (size < 0 || !Sha256Digests.isSha256Hex(sha) || shuffle == null
                || !ShuffleAccessControl.validShuffleId(shuffle) || logical == null
                || !logical.startsWith(shuffle + "/")) {
            throw new IllegalArgumentException("Invalid reserved shuffle submission");
        }
        location.key(logical);
        var id = UUID.randomUUID();
        var selected = ledger.read(shuffle);
        var data = inventory(selected);
        var allocation = selected.allocation();
        var writer = allocation.owner();
        var admission = new Admission(data.submissions.allocation, allocation.identity().queryId(),
                writer.getOwnerId(), writer.getOwnerIncarnation(), writer.getFencingToken());
        String path = Slot.path(admission.allocation(), owner, id);
        var target = location.exactTarget(path, size);
        if (!target.equals(preflight.require(path, size))) {
            throw new IllegalArgumentException("Shuffle reservation differs from the validated provider target");
        }
        var slot = new Slot(id, owner, admission, shuffle, logical, location.profile().type(),
                location.revisionScopeSha256(), target.objectKey(), size, sha);
        long until = authority(selected, data, slot, true);
        data.submissions.insert(new Entry(slot));
        ledger.commit(selected, ShuffleInventoryCodec.encode(data), false, false, until);
        return slot;
    }

    private static long authority(Snapshot selected, ShuffleBatchInventory data, Slot slot, boolean submitting) {
        var window = data.windows.get(slot.reservation());
        var allocation = selected.allocation();
        var admission = slot.admission();
        if (!admission.allocation().equals(data.submissions.allocation)) {
            throw new SecurityException("Submission belongs to a different allocation");
        }
        if (window == null || !admission.query().equals(allocation.identity().queryId())
                || !admission.writer().equals(allocation.owner().getOwnerId())
                || !admission.incarnation().equals(allocation.owner().getOwnerIncarnation())
                || admission.fence() != allocation.owner().getFencingToken()
                || allocation.state() == ShuffleAllocationState.CLEANING) {
            throw new SecurityException("Lost shuffle submission authority");
        }
        boolean valid = window.key().endsWith("/")
                ? allocation.state() == ShuffleAllocationState.REGISTERED && slot.logical().startsWith(window.key())
                : slot.logical().equals(window.key());
        long bound = submitting ? window.admitUntil() : window.recoveryAfter();
        long until = Math.min(bound, selected.ownerExpiresMs());
        if (!valid || until <= selected.nowMs()) throw new SecurityException("Invalid or expired submission grant");
        return until;
    }

    void start(Slot slot) {
        var selected = ledger.read(slot.shuffle());
        var data = inventory(selected);
        long until = authority(selected, data, slot, true);
        var held = data.submissions.require(slot);
        if (held.phase != Phase.RESERVED) throw new IllegalStateException("PUT already issued or unknown");
        held.phase = Phase.SUBMITTED;
        ledger.commit(selected, ShuffleInventoryCodec.encode(data), false, false, until);
    }

    private Snapshot retained(String shuffle) {
        var selected = ledger.readRetiring(shuffle);
        if (selected == null) throw new SecurityException("Submission belongs to a missing allocation");
        return selected;
    }

    void acknowledge(Slot slot, ExactObjectRevision receipt) {
        slot.require(receipt);
        var selected = retained(slot.shuffle());
        var data = inventory(selected);
        var held = data.submissions.require(slot);
        if (receipt.equals(held.receipt)) return;
        if (held.phase != Phase.SUBMITTED) throw new IllegalStateException("Conflicting or unissued receipt");
        held.receipt = receipt;
        held.phase = Phase.ACKNOWLEDGED;
        ledger.settle(selected, ShuffleInventoryCodec.encode(data));
    }

    Slot recover(String shuffle, UUID reservation, UUID submission) {
        var row = inventory(retained(shuffle)).submissions.rows.get(submission);
        if (row == null || !row.slot.reservation().equals(reservation)) {
            throw new SecurityException("Unknown reservation and submission");
        }
        return row.slot;
    }

    Optional<ExactObjectRevision> acknowledged(Slot expected) {
        return Optional.ofNullable(inventory(retained(expected.shuffle())).submissions.require(expected).receipt);
    }

    record Verification(UUID id, ExactObjectRevision receipt, Runnable release) implements AutoCloseable {
        @Override
        public void close() { release.run(); }
    }

    Verification beginVerification(Slot slot) {
        synchronized (ledger) {
            var selected = ledger.read(slot.shuffle());
            var data = inventory(selected);
            long until = authority(selected, data, slot, false);
            var held = data.submissions.require(slot);
            if (held.receipt == null || held.reclaimToken != null) {
                throw new IllegalStateException("Provider did not acknowledge this exact submission");
            }
            var id = UUID.randomUUID();
            if (!held.verifiers.add(id)) throw new IllegalStateException("Duplicate verification token");
            ledger.commit(selected, ShuffleInventoryCodec.encode(data), false, false, until);
            return new Verification(id, held.receipt, () -> release(slot, id));
        }
    }

    private void release(Slot slot, UUID id) {
        synchronized (ledger) {
            var selected = retained(slot.shuffle());
            var data = inventory(selected);
            if (data.submissions.require(slot).verifiers.remove(id)) {
                ledger.settle(selected, ShuffleInventoryCodec.encode(data));
            }
        }
    }

    Winner publishVerified(Slot slot, Verification verification, String observedSha) {
        if (!Sha256Digests.equalSha256(slot.sha256(), observedSha)) {
            throw new IllegalArgumentException("Physical content differs from admitted digest");
        }
        synchronized (ledger) {
            var selected = ledger.read(slot.shuffle());
            var data = inventory(selected);
            long until = authority(selected, data, slot, false);
            var held = data.submissions.require(slot);
            if (!held.verifiers.contains(verification.id()) || !verification.receipt().equals(held.receipt)) {
                throw new SecurityException("Missing original revision or verifier");
            }
            var winner = data.submissions.published.getOrDefault(slot.logical(), new Winner(slot, held.receipt));
            if (winner.slot().provider() != slot.provider()
                    || !Sha256Digests.equalSha256(winner.slot().scope(), slot.scope())
                    || winner.slot().size() != slot.size()
                    || !Sha256Digests.equalSha256(winner.slot().sha256(), slot.sha256())) {
                throw new IllegalStateException("Logical shuffle object has a conflicting publication");
            }
            held.phase = winner.slot().id().equals(slot.id()) ? Phase.PUBLISHED : Phase.SUPERSEDED;
            held.verifiers.remove(verification.id());
            ledger.commit(selected, ShuffleInventoryCodec.encode(data), false, false, until);
            return winner;
        }
    }

    Optional<Winner> find(String shuffle, String logical) {
        var selected = ledger.readRetiring(shuffle);
        if (selected == null || selected.allocation().state() == ShuffleAllocationState.CLEANING
                || ledger.readRetired(shuffle) != null) return Optional.empty();
        return Optional.ofNullable(inventory(selected).submissions.published.get(logical));
    }
}
