package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;

/** Canonical original CREATE journal binding, not a Worker output handle or positive snapshot. */
@Internal
public record IcebergInitialCreateContract(UUID controlTableId, IcebergInitialSeed seed) {
    private static final int MAX_BINDING_BYTES = 8 * 1024 * 1024;

    public IcebergInitialCreateContract {
        Objects.requireNonNull(controlTableId);
        Objects.requireNonNull(seed);
    }

    /** Encode the unique original stable table registration and exact immutable metadata. */
    public byte[] encode() {
        try {
            return CompactionStageFrames.write(this, MAX_BINDING_BYTES);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode original Iceberg CREATE seed", failure);
        }
    }

    /** Decode and verify the canonical bounded original CREATE binding. */
    public static IcebergInitialCreateContract decode(byte[] bytes) {
        try {
            var result = CompactionStageFrames.read(new ByteArrayInputStream(bytes), MAX_BINDING_BYTES,
                    IcebergInitialCreateContract.class);
            if (!Arrays.equals(bytes, result.encode())) {
                throw new IllegalArgumentException("Original Iceberg CREATE binding is not canonical");
            }
            return result;
        } catch (IOException failure) {
            throw new IllegalArgumentException("Invalid original Iceberg CREATE binding", failure);
        }
    }
}
