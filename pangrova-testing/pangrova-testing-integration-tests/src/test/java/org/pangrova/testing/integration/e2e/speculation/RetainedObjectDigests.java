package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.HexFormat;

/** Independent checksums of the complete selected provider revision and its actual index prefix. */
record RetainedObjectDigests(String complete, String prefix) {
    static RetainedObjectDigests read(InputStream input, long expectedBytes, int prefixBytes) throws IOException {
        if (prefixBytes < 0 || prefixBytes > expectedBytes) {
            throw new IOException("Invalid retained object extent");
        }
        var complete = Sha256Digests.sha256();
        var prefix = Sha256Digests.sha256();
        byte[] buffer = new byte[64 * 1024];
        long received = 0;
        while (received < expectedBytes) {
            int count = input.read(buffer, 0, (int) Math.min(buffer.length, expectedBytes - received));
            if (count <= 0) throw new EOFException("Incomplete retained object");
            complete.update(buffer, 0, count);
            if (received < prefixBytes) prefix.update(buffer, 0, (int) Math.min(count, prefixBytes - received));
            received += count;
        }
        if (input.read() != -1) throw new IOException("Retained object exceeds its recorded size");
        return new RetainedObjectDigests(HexFormat.of().formatHex(complete.digest()),
                HexFormat.of().formatHex(prefix.digest()));
    }
}
