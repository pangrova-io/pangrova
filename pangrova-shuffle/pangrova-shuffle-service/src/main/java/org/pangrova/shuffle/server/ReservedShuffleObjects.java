package org.pangrova.shuffle.server;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.UUID;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.shuffle.server.ShuffleObjectPublications.Slot;
import org.pangrova.shuffle.server.ShuffleObjectPublications.Winner;

/**
 * Backend version map for reservation-addressed Shuffle objects. Never grants a logical read:
 * batch/manifest publication, capability and read pins remain the Shuffle service's responsibility.
 * Not enabled as a storage mode until its terminal recovery and cloud gates are qualified.
 */
final class ReservedShuffleObjects {
    private final ShuffleObjectPublications ledger;
    private final ObjectStoreAccessor storage;
    private final ObjectLocation location;

    ReservedShuffleObjects(ShuffleObjectPublications ledger, ObjectStoreAccessor storage, ObjectLocation location) {
        this.ledger = Objects.requireNonNull(ledger);
        this.storage = Objects.requireNonNull(storage);
        this.location = Objects.requireNonNull(location);
        if (storage.storageType() != location.profile().type() || !storage.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Storage cannot serve exact object receipts on this route");
        }
    }

    Slot reserve(UUID intent, String shuffle, String logical, long size, String digest) {
        return ledger.reserve(intent, shuffle, logical, location, size, digest, this::requireWritableTarget);
    }

    /** The caller owns the input. Failure after start is ambiguous: never retransmit on this slot. */
    void submit(Slot slot, InputStream input) throws IOException {
        Objects.requireNonNull(input);
        requireRoute(slot);
        requireWritableTarget(slot.path(), slot.size());
        ledger.start(slot);
        ExactObjectRevision receipt = storage.putReservedRevision(location, slot.path(), input,
                slot.size(), "application/octet-stream");
        ledger.acknowledge(slot, receipt);
    }

    /** Safe to repeat after restart: reads only the persisted originating PUT's exact version. */
    Winner verifyAndPublish(Slot slot) throws IOException {
        requireRoute(slot);
        try (var verification = ledger.beginVerification(slot)) {
            return verify(slot, verification.receipt());
        }
    }

    private Winner verify(Slot slot, ExactObjectRevision receipt) throws IOException {
        String digest = ExactObjectRangeTransfer.digestReservedRevision(storage, location, receipt, slot.path(),
                slot.size());
        return ledger.publishVerified(slot, receipt, digest);
    }

    private ExactObjectRevision.Target requireWritableTarget(String path, long size) {
        var target = location.exactTarget(path, size);
        if (!target.equals(storage.requireReservedPutTarget(location, path, size))) {
            throw new IllegalArgumentException("Shuffle reserved target differs from the validated provider route");
        }
        return target;
    }

    private void requireRoute(Slot slot) {
        if (slot.provider() != storage.storageType() || !slot.physicalKey().equals(location.key(slot.path()))
                || !Sha256Digests.equalSha256(slot.scope(), location.revisionScopeSha256())) {
            throw new SecurityException("Physical submission belongs to another object route");
        }
    }
}
