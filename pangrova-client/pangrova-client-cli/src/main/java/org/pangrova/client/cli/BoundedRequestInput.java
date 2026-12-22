package org.pangrova.client.cli;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.common.json.JsonMapperFactory;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

/** Bounds the actual read even if a request file grows after the initial size check. */
final class BoundedRequestInput extends FilterInputStream {
    private long remaining;

    BoundedRequestInput(InputStream input, long remaining) {
        super(input);
        this.remaining = remaining;
    }

    @Override public int read() throws IOException {
        int value = in.read();
        if (value >= 0) {
            if (remaining == 0) throw new IOException("Request byte limit exceeded");
            remaining--;
        }
        return value;
    }

    @Override public int read(byte[] bytes, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        if (length == 0) return 0;
        if (remaining == 0) return read();
        int count = in.read(bytes, offset, (int) Math.min(length, remaining));
        if (count > 0) remaining -= count;
        return count;
    }

    @Override public long skip(long count) throws IOException {
        long skipped = in.skip(Math.max(0, Math.min(count, remaining)));
        remaining -= skipped;
        return skipped;
    }

    static <T> T parse(Path file, long limit, Class<T> type, String purpose) {
        try {
            if (!Files.isRegularFile(file) || Files.size(file) > limit) {
                throw new IllegalArgumentException("Expected a bounded regular JSON request file");
            }
            try (var input = new BoundedRequestInput(Files.newInputStream(file), limit)) {
                var reader = JsonMapperFactory.create().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                        .readerFor(type).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
                T request = reader.readValue(input);
                if (request == null) throw new IllegalArgumentException("Request is absent");
                return request;
            }
        } catch (IOException | IllegalArgumentException failure) {
            // Parser diagnostics may contain private selector values.
            throw new IllegalArgumentException("Invalid canonical " + purpose + " request file");
        }
    }
}
