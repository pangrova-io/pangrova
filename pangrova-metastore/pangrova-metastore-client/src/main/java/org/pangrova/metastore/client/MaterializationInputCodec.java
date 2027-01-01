package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;

import java.io.DataInputStream;
import java.io.IOException;

/** Meta's MES1, MNI1 and MDI1 use command::framed (u16). MII1 has a separate frame32 contract. */
final class MaterializationInputCodec {
    private MaterializationInputCodec() {}

    static ByteString frame(DataInputStream in, int max) throws IOException {
        int size = in.readUnsignedShort();
        if (size == 0 || size > max) throw new IOException("Invalid materialization input frame length");
        var bytes = new byte[size];
        in.readFully(bytes);
        return ByteString.copyFrom(bytes);
    }

    static String text(DataInputStream in, int max) throws IOException {
        var raw = frame(in, max);
        if (!raw.isValidUtf8() || raw.toStringUtf8().isBlank() || raw.toStringUtf8().contains("\0")) {
            throw new IOException("Invalid materialization input text");
        }
        return raw.toStringUtf8();
    }
}
