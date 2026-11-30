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

    public List<UploadedPart> parts() { return List.copyOf(parts); }
    public long sizeBytes() { return sizeBytes; }

    private static PangrovaException invalid() {
        return new PangrovaException(PangrovaErrorCode.FILE_UPLOAD_STATE_INVALID,
                "Multipart completion requires contiguous acknowledged parts and an exact total size");
    }
}
