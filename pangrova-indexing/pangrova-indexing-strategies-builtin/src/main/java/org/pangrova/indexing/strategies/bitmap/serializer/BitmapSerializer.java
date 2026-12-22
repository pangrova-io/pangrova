package org.pangrova.indexing.strategies.bitmap.serializer;

import org.pangrova.indexing.api.data.bitmap.BitmapIndexData;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Map;
import org.pangrova.indexing.codec.data.SerdeCodec;
import org.pangrova.indexing.api.codec.PreparedIndexPayload;
import org.pangrova.indexing.api.codec.TypeSerializer;

/**
 * Serializer for {@link BitmapIndexData}.
 * Format: [partial:1B] [count:4B] {[key:comparable] [bitmap:varlen]}*
 */
public final class BitmapSerializer implements TypeSerializer<BitmapIndexData> {

    @Override
    public byte[] serialize(BitmapIndexData data) {
        var bitmaps = data.bitmapViews();
        return SerdeCodec.toBytes(out -> write(data.partial(), bitmaps, out));
    }

    @Override
    public PreparedIndexPayload prepare(BitmapIndexData data) {
        var bitmaps = data.bitmapViews();
        return SerdeCodec.prepareWriter(out -> write(data.partial(), bitmaps, out));
    }

    private static void write(boolean partial, Map<Comparable<?>, ByteBuffer> bitmaps, DataOutputStream out)
            throws IOException {
        out.writeBoolean(partial);
        out.writeInt(bitmaps.size());
        for (var entry : bitmaps.entrySet()) {
            SerdeCodec.writeComparable(out, entry.getKey());
            SerdeCodec.writeByteBuffer(out, entry.getValue());
        }
    }

    @Override
    public BitmapIndexData deserialize(byte[] payload) {
        return SerdeCodec.fromBytes(payload, in -> {
            boolean partial = in.readBoolean();
            int count = in.readInt();
            var bitmaps = new LinkedHashMap<Comparable<?>, byte[]>(count);
            for (int i = 0; i < count; i++) {
                Comparable<?> key = SerdeCodec.readComparable(in);
                byte[] bitmap = SerdeCodec.readByteArray(in);
                bitmaps.put(key, bitmap);
            }
            return new BitmapIndexData(bitmaps, partial);
        });
    }
}
