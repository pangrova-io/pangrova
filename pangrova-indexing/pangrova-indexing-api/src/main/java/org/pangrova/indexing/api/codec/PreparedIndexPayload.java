package org.pangrova.indexing.api.codec;

import org.pangrova.common.api.annotation.Experimental;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;

/**
 * A repeatable, already validated payload with a known V1 wire length.
 * Implementations must capture an owned or immutable snapshot and must not close the destination.
 */
@Experimental
public record PreparedIndexPayload(int sizeBytes, Writer writer) {
    public PreparedIndexPayload {
        if (sizeBytes < 0) {
            throw new IllegalArgumentException("Index payload size must not be negative");
        }
        Objects.requireNonNull(writer, "writer");
    }

    public void writeTo(OutputStream output) throws IOException {
        writer.write(output);
    }

    @FunctionalInterface
    public interface Writer {
        void write(OutputStream output) throws IOException;
    }
}
