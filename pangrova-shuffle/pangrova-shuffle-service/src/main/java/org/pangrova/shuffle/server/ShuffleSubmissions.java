package org.pangrova.shuffle.server;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.shuffle.server.ShuffleObjectPublications.Admission;
import org.pangrova.shuffle.server.ShuffleObjectPublications.Slot;
import org.pangrova.shuffle.server.ShuffleObjectPublications.Winner;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

import static org.pangrova.shuffle.server.ShuffleInventoryCodec.count;
import static org.pangrova.shuffle.server.ShuffleInventoryCodec.text;
import static org.pangrova.shuffle.server.ShuffleInventoryCodec.uuid;

/** One physical submission is immutable from reservation through precise version retirement. */
final class ShuffleSubmissions {
    final UUID allocation;
    final Map<UUID, Entry> rows = new TreeMap<>();
    final Map<String, Winner> published = new HashMap<>();

    ShuffleSubmissions(UUID allocation) {
        this.allocation = allocation;
    }

    enum Phase { RESERVED, SUBMITTED, ACKNOWLEDGED, PUBLISHED, SUPERSEDED }

    static final class Entry {
        final Slot slot;
        final Set<UUID> verifiers = new TreeSet<>();
        Phase phase = Phase.RESERVED;
        ExactObjectRevision receipt;
        UUID reclaimToken;
        long reclaimAfter;
        boolean reclaimed;

        Entry(Slot slot) {
            this.slot = slot;
        }

        void write(DataOutputStream out) throws IOException {
            uuid(out, slot.id());
            uuid(out, slot.reservation());
            var admission = slot.admission();
            text(out, admission.query());
            text(out, admission.writer());
            text(out, admission.incarnation());
            out.writeLong(admission.fence());
            text(out, slot.logical());
            text(out, slot.provider().name());
            text(out, slot.scope());
            text(out, slot.physicalKey());
            out.writeLong(slot.size());
            text(out, slot.sha256());
            text(out, phase.name());
            if (receipt != null) text(out, receipt.versionId());
            out.writeInt(verifiers.size());
            for (var token : verifiers) uuid(out, token);
            out.writeBoolean(reclaimToken != null);
            if (reclaimToken != null) {
                uuid(out, reclaimToken);
                out.writeLong(reclaimAfter);
                out.writeBoolean(reclaimed);
            }
        }
    }

    Entry require(Slot slot) {
        Entry entry = rows.get(slot.id());
        if (entry == null || !entry.slot.equals(slot)) {
            throw new SecurityException("Submission belongs to a different allocation or reservation");
        }
        return entry;
    }

    void insert(Entry entry) {
        var slot = entry.slot;
        if (!rows.isEmpty()) {
            var original = rows.values().iterator().next().slot;
            if (!slot.scope().equals(original.scope()) || slot.provider() != original.provider()) {
                throw new SecurityException("Shuffle namespace changed");
            }
        }
        if (!allocation.equals(slot.admission().allocation()) || rows.put(slot.id(), entry) != null) {
            throw new IllegalStateException("Duplicate or misplaced shuffle submission");
        }
        if (entry.phase == Phase.PUBLISHED
                && published.put(slot.logical(), new Winner(slot, entry.receipt)) != null) {
            throw new IllegalStateException("Conflicting published shuffle revisions");
        }
    }

    /** Preserve capacity for the exact ACK and eventual reclaim token for every in-flight PUT. */
    long reservedBytes() {
        long result = 0;
        for (var entry : rows.values()) {
            if (entry.receipt == null) result += 1_032;
            if (entry.reclaimToken == null) result += 2 * Long.BYTES + Long.BYTES + 1;
        }
        return result;
    }

    void applySettlement(ShuffleSubmissions next, boolean retiring, long now, Set<UUID> reservations) {
        for (var held : rows.values()) {
            var incoming = next.require(held.slot);
            boolean reclaimable = retiring && !held.reclaimed && held.receipt != null
                    && held.verifiers.isEmpty() && !reservations.contains(held.slot.reservation());
            if (held.phase == Phase.SUBMITTED && incoming.phase == Phase.ACKNOWLEDGED) {
                held.slot.require(incoming.receipt);
                held.receipt = incoming.receipt;
                held.phase = Phase.ACKNOWLEDGED;
            }
            held.verifiers.retainAll(incoming.verifiers);
            if (!reclaimable) continue;
            if (held.reclaimAfter <= now && incoming.reclaimAfter > now && incoming.reclaimToken != null
                    && !incoming.reclaimed) {
                held.reclaimAfter = incoming.reclaimAfter;
                held.reclaimToken = incoming.reclaimToken;
            }
            if (held.reclaimToken != null && held.reclaimAfter > now
                    && held.reclaimToken.equals(incoming.reclaimToken)) held.reclaimed = incoming.reclaimed;
        }
    }

    void write(DataOutputStream out) throws IOException {
        out.writeInt(rows.size());
        for (var entry : rows.values()) entry.write(out);
    }

    void read(DataInputStream in, String shuffle) throws IOException {
        for (int n = count(in); n > 0; n--) {
            var id = uuid(in);
            var reservation = uuid(in);
            var admission = new Admission(allocation, text(in), text(in), text(in), in.readLong());
            var slot = new Slot(id, reservation, admission, shuffle, text(in), StorageType.valueOf(text(in)),
                    text(in), text(in), in.readLong(), text(in));
            var entry = new Entry(slot);
            entry.phase = Phase.valueOf(text(in));
            if (entry.phase != Phase.RESERVED && entry.phase != Phase.SUBMITTED) {
                entry.receipt = new ExactObjectRevision(slot.provider(), slot.scope(), slot.physicalKey(),
                        text(in), slot.size());
            }
            for (int i = count(in); i > 0; i--) {
                if (entry.receipt == null || !entry.verifiers.add(uuid(in))) {
                    throw new IllegalStateException("Invalid exact verification token");
                }
            }
            if (in.readBoolean()) {
                entry.reclaimToken = uuid(in);
                entry.reclaimAfter = in.readLong();
                entry.reclaimed = in.readBoolean();
                if (entry.receipt == null || !entry.verifiers.isEmpty() || entry.reclaimAfter <= 0) {
                    throw new IllegalStateException("Invalid exact retirement state");
                }
            }
            insert(entry);
        }
    }
}
