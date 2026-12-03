package org.pangrova.connector.paimon;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.MessageLite;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.paimon.handle.PaimonFilesTableHandle;
import org.pangrova.protocol.v2.PinnedMetadataObject;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

/** Streams the existing v1 UTF-8/hex transcript without copying all manifest contexts into memory. */
final class PaimonFilesEvidence extends OutputStream {
    private static final byte[] HEX = "0123456789abcdef".getBytes(StandardCharsets.US_ASCII);
    private static final int HEX_BUFFER_SIZE = 8192;
    private static final int NIBBLE_MASK = 0x0f;
    private final MessageDigest digest = Sha256Digests.sha256();
    private final byte[] hexBlock = new byte[HEX_BUFFER_SIZE];

    private PaimonFilesEvidence() {}

    static String identity(String uuid, String location, List<PaimonFilesTableHandle.Manifest> manifests,
            PinnedMetadataObject snapshot) {
        try (var stream = new PaimonFilesEvidence()) {
            stream.text("pangrova-paimon-files-v1");
            stream.text(uuid);
            stream.text(location);
            stream.hexMessage(snapshot);
            for (var source : manifests) {
                stream.separator();
                stream.text(source.uri());
                stream.text(source.sha256());
                stream.hexMessage(source.context());
            }
            return HexFormat.of().formatHex(stream.digest.digest());
        }
    }

    private void text(String text) {
        digest.update(text.getBytes(StandardCharsets.UTF_8));
        separator();
    }

    private void separator() {
        digest.update((byte) 0);
    }

    private void hexMessage(MessageLite message) {
        var wire = CodedOutputStream.newInstance(this);
        try {
            message.writeTo(wire);
            wire.flush();
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot hash Paimon file context", failure);
        }
    }

    @Override
    public void close() {
    }

    @Override
    public void write(int b) {
        digest.update(HEX[(b >>> 4) & NIBBLE_MASK]);
        digest.update(HEX[b & NIBBLE_MASK]);
    }

    @Override
    public void write(byte[] bytes, int offset, int length) {
        java.util.Objects.checkFromIndexSize(offset, length, bytes.length);
        while (length > 0) {
            int count = Math.min(length, hexBlock.length / 2);
            for (int i = 0; i < count; i++) {
                int b = Byte.toUnsignedInt(bytes[offset + i]);
                hexBlock[2 * i] = HEX[b >>> 4];
                hexBlock[2 * i + 1] = HEX[b & NIBBLE_MASK];
            }
            digest.update(hexBlock, 0, 2 * count);
            offset += count;
            length -= count;
        }
    }
}
