package org.pangrova.filesystem.api.object;

import java.util.OptionalLong;

import org.pangrova.common.api.annotation.Experimental;

/**
 * One uploaded multipart part and the ETag the provider assigned to it.
 *
 * @param partNumber 1-based part number
 * @param etag       provider part ETag
 * @param size       bytes accepted for the part
 * @param crc32      unsigned byte checksum for completion when negotiated, separate from ETag identity
 */
@Experimental
public record UploadedPart(int partNumber, String etag, long size, OptionalLong crc32) {

    /** Part identity only, for durable journal entries and providers without CRC32 negotiation. */
    public UploadedPart(int partNumber, String etag, long size) {
        this(partNumber, etag, size, OptionalLong.empty());
    }

    public UploadedPart {
        crc32 = crc32 == null ? OptionalLong.empty() : crc32;
        if ((crc32.orElse(0) >>> Integer.SIZE) != 0) {
            throw new IllegalArgumentException("Invalid unsigned multipart CRC32");
        }
        if (partNumber < 1) {
            throw new IllegalArgumentException("partNumber must be positive: " + partNumber);
        }
        if (etag == null || etag.isEmpty()) {
            throw new IllegalArgumentException("etag must not be empty");
        }
        if (size < 0) {
            throw new IllegalArgumentException("size must not be negative: " + size);
        }
    }
}
