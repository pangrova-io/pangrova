package org.pangrova.shuffle.server;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.ShuffleCustodyScope;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.checksum.ShuffleChecksums;
import org.pangrova.shuffle.security.enums.CapabilityOperation;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.TreeMap;
import java.util.UUID;

/** All mutable rows for a query are selected and published at one exact revision. */
final class ShuffleCustodyState {
    private static final int VERSION = 1;
    private static final int MAX_INVENTORY = 8 * 1024 * 1024;
    private static final ByteString EMPTY = ByteString.copyFrom(new byte[32]);
    final ShuffleCustodyScope scope;
    final String query;
    final long now;
    final ExecutionOwnerIdentity owner;
    final TreeMap<String, Entry> items = new TreeMap<>();
    final TreeMap<UUID, Pin> pins = new TreeMap<>();
    private final ShuffleLedgerPages pages;
    long expires;
    String lease = "";
    long leaseUntil;
    long retiredAt;
    long generation;
    boolean uncertain;

    static final class Entry {
        long version = 1;
        boolean finalized;
        long expires;
        long sweepDue;
        boolean terminalSweep;
        String sweepOwner = "";
        byte[] inventory = new byte[0];
        final TreeMap<String, Long> grants = new TreeMap<>();
    }

    record Pin(String shuffle, String grant, long until, long drain) {}

    ShuffleCustodyState(MetaShuffleClient client, ShuffleCustodyScope scope, long now) {
        this.scope = scope;
        this.now = now;
        query = scope.getOwner().getQueryId();
        owner = ExecutionOwnerIdentity.newBuilder().setOwnerId(scope.getOwner().getOwnerId())
                .setOwnerIncarnation(scope.getOwner().getOwnerIncarnation())
                .setFencingToken(scope.getOwner().getFencingToken()).build();
        expires = scope.getExpiresMs();
        pages = new ShuffleLedgerPages(client, query);
        if (!scope.getRootSha256().equals(EMPTY)) {
            decode(pages.read(scope.getRootSha256()));
        }
        for (String id : scope.getAllocationIdList()) {
            items.computeIfAbsent(id, key -> new Entry());
        }
        if (items.size() != scope.getAllocationIdCount() || expires <= 0 || scope.getRevision() <= 0) {
            throw new IllegalStateException("inconsistent shuffle scope inventory");
        }
    }

    static String grant(CapabilityOperation op, TaskAttemptId task) {
        return op.name() + "." + HexFormat.of().formatHex(ShuffleChecksums.sha256(task.toByteArray()));
    }

    long requireGrant(String id, CapabilityOperation operation, TaskAttemptId attempt) {
        long until = items.get(id).grants.getOrDefault(grant(operation, attempt), 0L);
        if (!owner.equals(attempt.getExecutionOwner()) || !query.equals(attempt.getQueryOrJobId()) || until <= now) {
            throw new SecurityException("shuffle task has no current exact grant");
        }
        return until;
    }

    void publish(MetaShuffleClient client, int mode, ExecutionOwnerIdentity caller, long validUntil) {
        publish(client, mode, caller, validUntil, 0);
    }

    void publish(MetaShuffleClient client, int mode, ExecutionOwnerIdentity caller, long validUntil, long proofRevision) {
        if ((mode == 10) != (proofRevision > 0)) {
            throw new IllegalArgumentException("Missing or unexpected Shuffle read proof");
        }
        if (validUntil <= now) {
            throw new SecurityException("shuffle custody transition expired");
        }
        dropExpired();
        ByteString digest = pages.stage(MetaShuffleClient.bytes(this::write));
        client.apply(out -> {
            out.writeByte(4);
            MetaShuffleClient.text(out, query);
            out.writeLong(scope.getRevision());
            out.writeLong(validUntil);
            out.writeLong(expires);
            out.writeByte(mode);
            if (caller != null) {
                MetaShuffleClient.owner(out, query, caller);
            }
            if (mode == 10) out.writeLong(proofRevision);
            digest.writeTo(out);
        });
    }

    void dropExpired() {
        pins.values().removeIf(pin -> Math.addExact(pin.until(), pin.drain()) <= now);
        items.values().forEach(entry -> entry.grants.values().removeIf(until -> until <= now));
    }

    private void write(DataOutputStream out) throws IOException {
        out.writeInt(VERSION);
        out.writeUTF(query);
        out.writeUTF(lease);
        out.writeLong(leaseUntil);
        out.writeLong(retiredAt);
        out.writeLong(generation);
        out.writeBoolean(uncertain);
        out.writeInt(items.size());
        for (var row : items.entrySet()) {
            Entry value = row.getValue();
            out.writeUTF(row.getKey());
            out.writeLong(value.version);
            out.writeBoolean(value.finalized);
            out.writeLong(value.expires);
            out.writeLong(value.sweepDue);
            out.writeBoolean(value.terminalSweep);
            out.writeUTF(value.sweepOwner);
            if (value.inventory.length > MAX_INVENTORY) {
                throw new IllegalArgumentException("shuffle batch budget exceeded");
            }
            out.writeInt(value.inventory.length);
            out.write(value.inventory);
            out.writeInt(value.grants.size());
            for (var grant : value.grants.entrySet()) {
                out.writeUTF(grant.getKey());
                out.writeLong(grant.getValue());
            }
        }
        out.writeInt(pins.size());
        for (var row : pins.entrySet()) {
            out.writeLong(row.getKey().getMostSignificantBits());
            out.writeLong(row.getKey().getLeastSignificantBits());
            out.writeUTF(row.getValue().shuffle());
            out.writeUTF(row.getValue().grant());
            out.writeLong(row.getValue().until());
            out.writeLong(row.getValue().drain());
        }
    }

    private void decode(byte[] payload) {
        try (var in = new DataInputStream(new ByteArrayInputStream(payload))) {
            if (in.readInt() != VERSION || !in.readUTF().equals(query)) {
                throw new IOException("wrong shuffle inventory owner or version");
            }
            lease = in.readUTF();
            leaseUntil = in.readLong();
            retiredAt = in.readLong();
            generation = in.readLong();
            uncertain = in.readBoolean();
            int allocations = in.readInt();
            if (allocations <= 0 || allocations > scope.getAllocationIdCount()) {
                throw new IOException("invalid allocation count");
            }
            for (int i = 0; i < allocations; i++) {
                String id = in.readUTF();
                Entry entry = new Entry();
                entry.version = in.readLong();
                entry.finalized = in.readBoolean();
                entry.expires = in.readLong();
                entry.sweepDue = in.readLong();
                entry.terminalSweep = in.readBoolean();
                entry.sweepOwner = in.readUTF();
                int length = in.readInt();
                if (length < 0 || length > MAX_INVENTORY || entry.version <= 0) {
                    throw new IOException("invalid inventory bounds");
                }
                entry.inventory = in.readNBytes(length);
                int grants = in.readInt();
                for (int index = 0; index < grants; index++) {
                    entry.grants.put(in.readUTF(), in.readLong());
                }
                items.put(id, entry);
            }
            int count = in.readInt();
            for (int index = 0; index < count; index++) {
                UUID id = new UUID(in.readLong(), in.readLong());
                Pin pin = new Pin(in.readUTF(), in.readUTF(), in.readLong(), in.readLong());
                if (!items.containsKey(pin.shuffle()) || pin.until() <= 0 || pin.drain() <= 0) {
                    throw new IOException("invalid shuffle pin");
                }
                pins.put(id, pin);
            }
            if (in.read() != -1 || !Arrays.equals(payload, MetaShuffleClient.bytes(this::write))) {
                throw new IOException("noncanonical shuffle inventory");
            }
        } catch (IOException invalid) {
            throw new IllegalStateException("corrupt shuffle inventory", invalid);
        }
    }
}
