package org.pangrova.indexing.strategies.hash.serializer;

import org.pangrova.indexing.api.data.hash.HashIndexData;
import org.pangrova.indexing.codec.data.SerdeCodec;
import org.pangrova.indexing.api.codec.PreparedIndexPayload;
import org.pangrova.indexing.api.codec.TypeSerializer;

import java.io.DataOutputStream;
import java.io.IOException;

/**
 * Serializer for {@link HashIndexData}.
 * Format: [entryCount:4B] [capacity:4B] [table:varlen]
 */
public final class HashSerializer implements TypeSerializer<HashIndexData> {

    @Override
    public byte[] serialize(HashIndexData data) {
        return SerdeCodec.toBytes(out -> write(data, out));
    }

    @Override
    public PreparedIndexPayload prepare(HashIndexData data) {
        int length = Math.addExact(3 * Integer.BYTES, data.tableView().remaining());
        return new PreparedIndexPayload(length, output -> write(data, new DataOutputStream(output)));
    }

    private static void write(HashIndexData data, DataOutputStream out) throws IOException {
        out.writeInt(data.entryCount());
        out.writeInt(data.capacity());
        SerdeCodec.writeByteBuffer(out, data.tableView());
    }

    @Override
    public HashIndexData deserialize(byte[] payload) {
        return SerdeCodec.fromBytes(payload, in -> {
            int entryCount = in.readInt();
            int capacity = in.readInt();
            byte[] table = SerdeCodec.readByteArray(in);
            return new HashIndexData(table, entryCount, capacity);
        });
    }
}
