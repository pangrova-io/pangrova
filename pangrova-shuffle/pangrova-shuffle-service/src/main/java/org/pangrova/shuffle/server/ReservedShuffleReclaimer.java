package org.pangrova.shuffle.server;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import static org.pangrova.shuffle.server.MetaShuffleBatches.inventory;

/** Reclaim only an exact acknowledged version after terminal handoff and every verifier's positive exit. */
final class ReservedShuffleReclaimer {
    private static final long LEASE_MILLIS = Duration.ofMinutes(5).toMillis();

    private final MetaShuffleLedger ledger;
    private final ObjectStoreAccessor storage;
    private final ObjectLocation location;

    ReservedShuffleReclaimer(MetaShuffleLedger ledger, ObjectStoreAccessor storage, ObjectLocation location) {
        this.ledger = Objects.requireNonNull(ledger);
        this.storage = Objects.requireNonNull(storage);
        this.location = Objects.requireNonNull(location);
        if (storage.storageType() != location.profile().type()) throw new IllegalArgumentException("Wrong provider");
    }

    boolean reclaimOne(String shuffle) throws IOException {
        var selected = ledger.readRetired(shuffle);
        if (selected == null) return false;
        var data = inventory(selected);
        for (var entry : data.submissions.rows.values()) {
            var slot = entry.slot;
            if (entry.reclaimed || entry.receipt == null || !entry.verifiers.isEmpty()
                    || entry.reclaimAfter > selected.nowMs() || data.windows.containsKey(slot.reservation())
                    || slot.provider() != storage.storageType() || !slot.scope().equals(location.revisionScopeSha256())) {
                continue;
            }
            slot.require(entry.receipt);
            if (!slot.path().equals(location.requireRevisionPath(storage.storageType(), entry.receipt))) {
                throw new SecurityException("Retired object differs from the tracked submission");
            }
            var token = UUID.randomUUID();
            entry.reclaimToken = token;
            entry.reclaimAfter = Math.addExact(selected.nowMs(), LEASE_MILLIS);
            ledger.settle(selected, ShuffleInventoryCodec.encode(data));
            storage.reclaimRevision(location, entry.receipt, slot.sha256());
            var current = ledger.readRetired(shuffle);
            if (current == null) throw new IllegalStateException("Lost terminal shuffle handoff");
            var retained = inventory(current);
            var held = retained.submissions.require(slot);
            if (!token.equals(held.reclaimToken) || held.reclaimAfter <= current.nowMs()
                    || !held.receipt.equals(entry.receipt)) {
                throw new IllegalStateException("Exact reclaim lease was lost");
            }
            held.reclaimed = true;
            ledger.settle(current, ShuffleInventoryCodec.encode(retained));
            return true;
        }
        return false;
    }
}
