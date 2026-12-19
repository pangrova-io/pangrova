package org.pangrova.indexing.strategies.ngram.serializer;

import org.pangrova.indexing.api.data.text.NGramBloomIndexData;
import org.pangrova.indexing.codec.data.SerdeCodec;
import org.pangrova.indexing.api.codec.PreparedIndexPayload;
import org.pangrova.indexing.api.codec.TypeSerializer;

import java.io.DataOutputStream;
import java.io.IOException;

/**
 * Serializer for {@link NGramBloomIndexData}.
 * Format: [numHashFunctions:4B] [numBits:8B] [ngramSize:4B] [filterData:varlen]
 */
public final class NGramBloomSerializer implements TypeSerializer<NGramBloomIndexData> {

    @Override
    public byte[] serialize(NGramBloomIndexData data) {
        return SerdeCodec.toBytes(out -> write(data, out));
    }

    @Override
    public PreparedIndexPayload prepare(NGramBloomIndexData data) {
        int length = Math.addExact(3 * Integer.BYTES + Long.BYTES, data.filterDataView().remaining());
        return new PreparedIndexPayload(length, output -> write(data, new DataOutputStream(output)));
    }

    private static void write(NGramBloomIndexData data, DataOutputStream out) throws IOException {
        out.writeInt(data.numHashFunctions());
        out.writeLong(data.numBits());
        out.writeInt(data.ngramSize());
        SerdeCodec.writeByteBuffer(out, data.filterDataView());
    }

    @Override
    public NGramBloomIndexData deserialize(byte[] payload) {
        return SerdeCodec.fromBytes(payload, in -> {
            int numHash = in.readInt();
            long numBits = in.readLong();
            int ngramSize = in.readInt();
            byte[] filterData = SerdeCodec.readByteArray(in);
            return new NGramBloomIndexData(filterData, numHash, numBits, ngramSize);
        });
    }
}
