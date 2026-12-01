package org.pangrova.testing.testkit.file;

import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

/** Records actual SDK body content, excluding AWS chunk framing, without whole-body allocation. */
public final class S3UploadWire {
    private S3UploadWire() {}

    /** Observed body length and independently calculated SHA-256. */
    public record Recorded(long bytes, String sha256) {}

    /** Records one actual SDK request body without retaining the content. */
    public static Recorded read(HttpExchange exchange) throws IOException {
        return read(exchange, OutputStream.nullOutputStream());
    }

    /** Records and streams actual body bytes (not transport framing) to the borrowed sink. */
    public static Recorded read(HttpExchange exchange, OutputStream sink) throws IOException {
        var digest = org.pangrova.common.crypto.Sha256Digests.sha256();
        var input = exchange.getRequestBody();
        byte[] buffer = new byte[64 * 1024];
        long received = 0;
        if ("aws-chunked".equals(exchange.getRequestHeaders().getFirst("Content-Encoding"))) {
            while (true) {
                var header = new java.io.ByteArrayOutputStream();
                int next;
                while ((next = input.read()) >= 0 && next != '\r') {
                    if (header.size() >= 256) throw new IOException("Unexpected AWS chunk header");
                    header.write(next);
                }
                if (next < 0 || input.read() != '\n') throw new IOException("Missing AWS chunk header");
                long length = Long.parseLong(header.toString(StandardCharsets.US_ASCII).split(";", 2)[0], 16);
                if (length == 0) break;
                while (length > 0) {
                    int count = input.read(buffer, 0, (int) Math.min(length, buffer.length));
                    if (count <= 0) throw new IOException("Incomplete AWS upload chunk");
                    digest.update(buffer, 0, count);
                    sink.write(buffer, 0, count);
                    received += count;
                    length -= count;
                }
                if (input.read() != '\r' || input.read() != '\n') throw new IOException("Missing chunk end");
            }
            // Consume SDK trailer framing too before the response; it is not object content.
            input.transferTo(java.io.OutputStream.nullOutputStream());
        } else {
            for (int count; (count = input.read(buffer)) >= 0;) {
                digest.update(buffer, 0, count);
                sink.write(buffer, 0, count);
                received += count;
            }
        }
        return new Recorded(received, HexFormat.of().formatHex(digest.digest()));
    }

}
