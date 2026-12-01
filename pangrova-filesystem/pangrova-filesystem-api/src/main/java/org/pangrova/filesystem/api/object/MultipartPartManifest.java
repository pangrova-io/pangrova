package org.pangrova.filesystem.api.object;

import java.util.Comparator;
import java.util.List;
import java.util.Objects;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

/** A canonical ordered cohort of acknowledged multipart part identities and their exact total length.
 * This validates a transfer manifest, not ownership of a multipart publication. */
@Experimental
public final class MultipartPartManifest {
    private static final int MAX_PARTS = 10_000;
    // Conservative common limits across versioned S3 and OSS; the last part can be smaller.
    private static final long MIN_NONFINAL_BYTES = 5L * 1024 * 1024;
    private static final long MAX_PART_BYTES = 5L * 1024 * 1024 * 1024;
    private final List<UploadedPart> parts;
    private final long sizeBytes;

    private MultipartPartManifest(List<UploadedPart> parts, long sizeBytes) {
        this.parts = List.copyOf(parts);
        this.sizeBytes = sizeBytes;
    }

    /** Both object providers use contiguous part numbers and the same 10,000-part limit. */
    public static MultipartPartManifest of(List<UploadedPart> supplied) {
        Objects.requireNonNull(supplied, "parts");
        if (supplied.isEmpty() || supplied.size() > MAX_PARTS) throw invalid();
        var ordered = supplied.stream().sorted(Comparator.comparingInt(UploadedPart::partNumber)).toList();
        long bytes = 0;
        try {
            for (int i = 0; i < ordered.size(); i++) {
                var part = ordered.get(i);
                if (part.partNumber() != i + 1 || part.etag().isBlank()) throw invalid();
                bytes = Math.addExact(bytes, part.size());
            }
        } catch (ArithmeticException overflow) {
            throw invalid();
        }
        return new MultipartPartManifest(ordered, bytes);
    }

    /** Pure shared part-window validation before any provider upload request. */
    public static void requireReservedPart(ReservedMultipartUpload upload, int partNumber, long sizeBytes) {
        Objects.requireNonNull(upload, "upload");
        if (partNumber < 1 || partNumber > MAX_PARTS || sizeBytes <= 0
                || sizeBytes > MAX_PART_BYTES || sizeBytes > upload.target().sizeBytes()) {
            throw invalid();
        }
    }

    /** Exact reservation completion requires every byte and positive provider part lengths. */
    public static MultipartPartManifest forReservedTarget(ReservedMultipartUpload upload,
            List<UploadedPart> supplied) {
        Objects.requireNonNull(upload);
        var manifest = of(supplied);
        if (manifest.sizeBytes != upload.target().sizeBytes()) throw invalid();
        for (int i = 0; i < manifest.parts.size(); i++) {
            var part = manifest.parts.get(i);
            requireReservedPart(upload, part.partNumber(), part.size());
            if (i + 1 < manifest.parts.size() && part.size() < MIN_NONFINAL_BYTES) throw invalid();
        }
        return manifest;
    }

    public List<UploadedPart> parts() { return List.copyOf(parts); }
    public long sizeBytes() { return sizeBytes; }

    private static PangrovaException invalid() {
        return new PangrovaException(PangrovaErrorCode.FILE_UPLOAD_STATE_INVALID,
                "Multipart completion requires contiguous acknowledged parts and an exact total size");
    }
}
