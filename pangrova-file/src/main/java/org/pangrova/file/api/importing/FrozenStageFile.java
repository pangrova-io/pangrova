package org.pangrova.file.api.importing;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;

import java.util.Objects;
import java.util.UUID;

/** One immutable Stage row and its retained provider revision; not a Worker permit or storage credential. */
@Internal
public record FrozenStageFile(UUID importId, String manifestSha256, String childExecutionId,
        String rowManifestSha256, String sourceSha256, ExactManagedFileReference locator,
        ManagedFileRevision revision) {
    public FrozenStageFile {
        Objects.requireNonNull(importId);
        Objects.requireNonNull(locator);
        Objects.requireNonNull(revision);
        if (!StageImportRows.childExecutionId(importId).equals(childExecutionId)
                || !Sha256Digests.isSha256Hex(manifestSha256) || !Sha256Digests.isSha256Hex(rowManifestSha256)
                || !Sha256Digests.isSha256Hex(sourceSha256) || !locator.publicationId().equals(revision.publicationId())
                || !locator.object().equals(revision.object()) || !locator.mimeType().equals(revision.mimeType())) {
            throw new IllegalArgumentException("Stage frozen FILE evidence differs from the original row");
        }
    }

    @Override public String toString() {
        return "FrozenStageFile[identity=REDACTED]";
    }
}
