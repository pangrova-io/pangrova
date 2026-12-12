package org.pangrova.indexing.strategies.bloom.serializer;

import org.pangrova.indexing.api.data.BloomFilterIndexData;
import org.pangrova.indexing.codec.data.SerdeCodec;
import org.pangrova.indexing.api.codec.PreparedIndexPayload;
import org.pangrova.indexing.api.codec.TypeSerializer;

import java.io.DataOutputStream;
import java.io.IOException;

/**
 * Serializer for {@link BloomFilterIndexData}.
 * Format: [numHashFunctions:4B] [numBits:8B] [filterData:varlen]
 */
public final class BloomFilterSerializer implements TypeSerializer<BloomFilterIndexData> {

    @Override
    public byte[] serialize(BloomFilterIndexData data) {
        return SerdeCodec.toBytes(out -> write(data, out));
    }

    @Override
    public PreparedIndexPayload prepare(BloomFilterIndexData data) {
        int length = Math.addExact(2 * Integer.BYTES + Long.BYTES, data.filterDataView().remaining());
        return new PreparedIndexPayload(length, output -> write(data, new DataOutputStream(output)));
    }

    private static void write(BloomFilterIndexData data, DataOutputStream out) throws IOException {
        out.writeInt(data.numHashFunctions());
        out.writeLong(data.numBits());
        SerdeCodec.writeByteBuffer(out, data.filterDataView());
    }

    @Override
    public BloomFilterIndexData deserialize(byte[] payload) {
        return SerdeCodec.fromBytes(payload, in -> {
            int numHash = in.readInt();
            long numBits = in.readLong();
            byte[] filterData = SerdeCodec.readByteArray(in);
            return new BloomFilterIndexData(filterData, numHash, numBits);
        });
    }
}
