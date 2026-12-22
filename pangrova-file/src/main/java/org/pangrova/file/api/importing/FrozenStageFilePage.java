package org.pangrova.file.api.importing;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Bounded slice of one original claimed FILE roster; never a read or child-write capability. */
@Internal
public record FrozenStageFilePage(UUID originalEvent, String admissionSha256, int offset, int totalFiles,
        List<FrozenStageFile> files) {
    public FrozenStageFilePage {
        Objects.requireNonNull(originalEvent);
        Sha256Digests.requireSha256(admissionSha256, "original frozen FILE claim");
        files = List.copyOf(files);
        if (offset < 0 || totalFiles <= offset || files.isEmpty() || files.size() > totalFiles - offset) {
            throw new IllegalArgumentException("Expected a nonempty slice of the original FILE roster");
        }
    }

    /** Confirms the event, page bounds and every retained row against the original Worker assignment. */
    public void require(UUID event, String checksum, int expectedOffset, int expectedTotal, int pageSize,
            UUID originalImport, String manifest, String rows) {
        if (!originalEvent.equals(event) || !Sha256Digests.equalSha256(admissionSha256, checksum)
                || offset != expectedOffset || totalFiles != expectedTotal || pageSize <= 0
                || files.size() != Math.min(pageSize, expectedTotal - expectedOffset)
                || files.stream().anyMatch(file -> !file.importId().equals(originalImport)
                        || !Sha256Digests.equalSha256(file.manifestSha256(), manifest)
                        || !Sha256Digests.equalSha256(file.rowManifestSha256(), rows))) {
            throw new IllegalStateException("Frozen FILE page differs from the original manifest and admission");
        }
    }

    @Override public String toString() {
        return "FrozenStageFilePage[offset=" + offset + ", size=" + files.size() + ", identity=REDACTED]";
    }
}
