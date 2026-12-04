package org.pangrova.connector.paimon;

import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageSerializer;

import java.io.IOException;
import java.nio.ByteBuffer;

/** Bounded wire of one official SDK CommitMessage, independently validated by its actual operation owner. */
final class PaimonCommitMessageCodec {
    private static final int MAX_BYTES = 1024 * 1024;

    private PaimonCommitMessageCodec() {}

    static byte[] encode(CommitMessage message) throws IOException {
        var codec = new CommitMessageSerializer();
        byte[] raw = codec.serialize(message);
        if (raw.length <= 0 || raw.length > MAX_BYTES - Integer.BYTES) {
            throw new IOException("Paimon SDK commit message exceeds its bound");
        }
        return ByteBuffer.allocate(Integer.BYTES + raw.length).putInt(codec.getVersion()).put(raw).array();
    }

    static CommitMessage decode(byte[] wire) throws IOException {
        if (wire.length <= Integer.BYTES || wire.length > MAX_BYTES) {
            throw new IOException("Invalid SDK message size");
        }
        var codec = new CommitMessageSerializer();
        var data = ByteBuffer.wrap(wire);
        int version = data.getInt();
        if (version != codec.getVersion()) {
            throw new IOException("Unsupported current Paimon SDK message version");
        }
        byte[] payload = new byte[data.remaining()];
        data.get(payload);
        return codec.deserialize(version, payload);
    }
}
