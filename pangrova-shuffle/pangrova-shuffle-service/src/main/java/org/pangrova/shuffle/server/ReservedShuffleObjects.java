package org.pangrova.shuffle.server;

import java.io.IOException;
import java.io.InputStream;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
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
    private static final int RANGE_BYTES = 8 * 1024 * 1024;
    private static final int BUFFER_BYTES = 64 * 1024;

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
        var stat = storage.statReservedRevision(location, receipt);
        if (!slot.path().equals(stat.path()) || stat.size() != slot.size()
                || !receipt.versionId().equals(stat.immutableVersionId())) {
            throw new IOException("Provider did not verify exact submission identity");
        }
        var digest = Sha256Digests.sha256();
        byte[] buffer = new byte[BUFFER_BYTES];
        for (long offset = 0; offset < slot.size();) {
            long range = Math.min(RANGE_BYTES, slot.size() - offset);
            try (var input = storage.openRevisionRange(location, receipt, offset, range)) {
                long remaining = range;
                while (remaining > 0) {
                    int n = input.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                    if (n <= 0) {
                        throw new IOException("Incomplete historical shuffle object range");
                    }
                    digest.update(buffer, 0, n);
                    remaining -= n;
                }
                if (input.read() != -1) {
                    throw new IOException("Historical shuffle object exceeded its admitted range");
                }
            }
            offset += range;
        }
        return ledger.publishVerified(slot, receipt, HexFormat.of().formatHex(digest.digest()));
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
