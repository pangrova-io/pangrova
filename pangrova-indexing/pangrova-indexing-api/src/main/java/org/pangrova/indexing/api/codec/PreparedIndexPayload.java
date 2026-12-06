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
public final class PreparedIndexPayload {
    private final int sizeBytes;
    private final Writer writer;

    /** Creates a payload with the measured wire length and an owned or immutable writer. */
    public PreparedIndexPayload(int sizeBytes, Writer writer) {
        if (sizeBytes < 0) {
            throw new IllegalArgumentException("Index payload size must not be negative");
        }
        this.sizeBytes = sizeBytes;
        this.writer = Objects.requireNonNull(writer, "writer")::write;
    }

    public int sizeBytes() {
        return sizeBytes;
    }

    public void writeTo(OutputStream output) throws IOException {
        writer.write(output);
    }

    @FunctionalInterface
    public interface Writer {
        void write(OutputStream output) throws IOException;
    }
}
