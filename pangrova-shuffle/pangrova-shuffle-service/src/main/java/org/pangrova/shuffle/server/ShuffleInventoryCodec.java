package org.pangrova.shuffle.server;

import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.server.ShuffleBatchInventory.Producer;
import org.pangrova.shuffle.server.ShuffleBatchInventory.Window;
import org.pangrova.shuffle.server.ShuffleServiceModel.BatchIdentity;
import org.pangrova.shuffle.server.ShuffleServiceModel.StoredBatch;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.UUID;

/** Bounded shuffle inventory. The attempt, output and ordinal uniquely derive each immutable key. */
final class ShuffleInventoryCodec {
    private static final int VERSION = 2;
    private static final int MAX_BYTES = 8 * 1024 * 1024;
    private static final int MAX_FIELD = 8192;
    private static final int DIGEST_BYTES = 32;
    private static final int ROW_BYTES = DIGEST_BYTES + Long.BYTES * 2;

    private ShuffleInventoryCodec() {}

    static byte[] encode(ShuffleBatchInventory data) {
        try (var buffer = new ByteArrayOutputStream(); var out = new DataOutputStream(buffer)) {
            out.writeByte(VERSION);
            text(out, data.shuffle);
            uuid(out, data.submissions.allocation);
            data.submissions.write(out);
            out.writeInt(data.attempts.size());
            for (var producer : data.attempts.values()) {
                var attempt = producer.attempt;
                frame(out, attempt.toByteArray());
                out.writeBoolean(data.winners.get(attempt.getPartitionId()) == producer);
                out.writeInt(producer.outputs.size());
                for (var output : producer.outputs.entrySet()) {
                    out.writeInt(output.getKey());
                    out.writeInt(output.getValue().size());
                    for (var batch : output.getValue()) {
                        out.writeLong(batch.sizeBytes());
                        out.writeLong(batch.rowCount());
                        out.write(batch.checksum());
                    }
                }
            }
            out.writeInt(data.windows.size());
            for (var entry : data.windows.entrySet()) {
                out.writeLong(entry.getKey().getMostSignificantBits());
                out.writeLong(entry.getKey().getLeastSignificantBits());
                text(out, entry.getValue().key());
                out.writeLong(entry.getValue().admitUntil());
                out.writeLong(entry.getValue().recoveryAfter());
            }
            out.writeInt(data.nodes.size());
            for (var entry : data.nodes.entrySet()) {
                out.writeInt(entry.getKey());
                out.writeInt(entry.getValue().size());
                for (var node : entry.getValue()) {
                    out.writeLong(node.getMostSignificantBits());
                    out.writeLong(node.getLeastSignificantBits());
                }
            }
            out.writeInt(data.rangeTargets.size());
            for (var entry : data.rangeTargets.entrySet()) {
                out.writeInt(entry.getKey());
                out.writeLong(entry.getValue());
            }
            out.writeInt(data.manifests.size());
            for (String node : data.manifests) text(out, node);
            if (out.size() + data.submissions.reservedBytes() > MAX_BYTES) {
                throw new IllegalStateException("Shuffle inventory capacity reached");
            }
            return buffer.toByteArray();
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    static ShuffleBatchInventory decode(byte[] bytes) {
        require(bytes.length <= MAX_BYTES);
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            require(in.readUnsignedByte() == VERSION);
            var inventory = new ShuffleBatchInventory(text(in), uuid(in));
            inventory.submissions.read(in, inventory.shuffle);
            for (int n = count(in); n > 0; n--) {
                var attempt = TaskAttemptId.parseFrom(frame(in));
                var producer = new Producer(attempt);
                require(inventory.attempts.put(ShuffleBatchInventory.key(attempt), producer) == null);
                if (in.readBoolean()) require(inventory.winners.put(attempt.getPartitionId(), producer) == null);
                readOutputs(in, inventory.shuffle, producer);
            }
            for (int n = count(in); n > 0; n--) {
                var id = new UUID(in.readLong(), in.readLong());
                require(inventory.windows.put(id, new Window(text(in), in.readLong(), in.readLong())) == null);
            }
            for (int n = count(in); n > 0; n--) {
                int output = in.readInt();
                int size = count(in);
                require(output >= 0 && size > 0 && size <= in.available() / (2 * Long.BYTES));
                var nodes = new ArrayList<UUID>(size);
                for (int i = 0; i < size; i++) nodes.add(new UUID(in.readLong(), in.readLong()));
                require(inventory.nodes.put(output, nodes) == null);
            }
            for (int n = count(in); n > 0; n--) {
                int output = in.readInt();
                long target = in.readLong();
                require(output >= 0 && target > 0 && target != ShuffleReadRanges.TARGET_BYTES
                        && inventory.rangeTargets.put(output, target) == null);
            }
            for (int n = count(in); n > 0; n--) {
                var node = text(in);
                require(node.startsWith(ShufflePartitionManifest.nodePrefix(inventory.shuffle))
                        && inventory.manifests.add(node));
            }
            require(in.available() == 0 && Arrays.equals(encode(inventory), bytes));
            return inventory;
        } catch (IOException malformed) {
            throw new IllegalStateException("Truncated shuffle inventory", malformed);
        }
    }

    private static void readOutputs(DataInputStream in, String shuffleId, Producer producer) throws IOException {
        var attempt = producer.attempt;
        for (int outputs = count(in); outputs > 0; outputs--) {
            int output = in.readInt();
            int count = count(in);
            require(output >= 0 && count > 0 && count <= in.available() / ROW_BYTES);
            var batches = new ArrayList<StoredBatch>(count);
            require(producer.outputs.put(output, batches) == null);
            for (int i = 0; i < count; i++) {
                long size = in.readLong();
                long rows = in.readLong();
                require(size > 0 && rows > 0);
                var id = new BatchIdentity(shuffleId, attempt.getPartitionId(), attempt.getAttemptId(), output, i);
                batches.add(new StoredBatch(id, attempt, id.objectKey(), size, rows, in.readNBytes(DIGEST_BYTES)));
            }
        }
    }

    static UUID uuid(DataInputStream in) throws IOException {
        return new UUID(in.readLong(), in.readLong());
    }

    static void uuid(DataOutputStream out, UUID id) throws IOException {
        out.writeLong(id.getMostSignificantBits());
        out.writeLong(id.getLeastSignificantBits());
    }

    static int count(DataInputStream in) throws IOException {
        int n = in.readInt();
        require(n >= 0 && n <= in.available());
        return n;
    }

    static void text(DataOutputStream out, String value) throws IOException {
        frame(out, value.getBytes(StandardCharsets.UTF_8));
    }

    static String text(DataInputStream in) throws IOException {
        return new String(frame(in), StandardCharsets.UTF_8);
    }

    private static void frame(DataOutputStream out, byte[] value) throws IOException {
        require(value.length > 0 && value.length <= MAX_FIELD);
        out.writeShort(value.length);
        out.write(value);
    }

    private static byte[] frame(DataInputStream in) throws IOException {
        int size = in.readUnsignedShort();
        require(size > 0 && size <= MAX_FIELD && size <= in.available());
        return in.readNBytes(size);
    }

    private static void require(boolean valid) {
        if (!valid) throw new IllegalStateException("Invalid shuffle inventory");
    }
}
