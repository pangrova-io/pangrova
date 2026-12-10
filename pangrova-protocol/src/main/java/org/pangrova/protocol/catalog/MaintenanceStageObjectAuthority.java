package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Physical output of one original maintenance attempt; no publication, read grant or stage drain. */
@Internal
public interface MaintenanceStageObjectAuthority {
    /** Complete immutable SDK output metadata, before any provider submission. */
    record Output(String uri, long bytes, String sha256) {
        public Output {
            Objects.requireNonNull(uri);
            if (uri.isBlank() || bytes < 0 || !Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Invalid original maintenance output");
            }
        }
    }

    record Slot(UUID id, String originalAttemptSha256, Output output, ExactObjectRevision.Target target) {
        public Slot {
            Objects.requireNonNull(id);
            Objects.requireNonNull(output);
            Objects.requireNonNull(target);
            if (!Sha256Digests.isSha256Hex(originalAttemptSha256) || target.sizeBytes() != output.bytes()) {
                throw new IllegalArgumentException("Invalid original maintenance slot");
            }
        }

        public void requireRevision(ExactObjectRevision revision) {
            if (!target.acknowledged(revision.versionId()).equals(revision)) {
                throw new IllegalArgumentException("Object revision differs from its original maintenance slot");
            }
        }
    }

    record Recorded(Slot slot, CatalogWriteObjectState state, Optional<ExactObjectRevision> revision) {
        public Recorded {
            Objects.requireNonNull(slot);
            Objects.requireNonNull(state);
            Objects.requireNonNull(revision);
            if (revision.isPresent() != (state == CatalogWriteObjectState.ACKNOWLEDGED
                    || state == CatalogWriteObjectState.VERIFIED)) {
                throw new IllegalArgumentException("Original object state and revision differ");
            }
            revision.ifPresent(slot::requireRevision);
        }
    }

    /** Only the existing host's actual original task opens a bound session. */
    interface Session {
        void requireActive();
        /** Reserves the complete nonempty bounded inventory once; exact reopens never allocate new keys. */
        List<Recorded> reserveAll(List<Output> outputs);
        void start(Slot slot);
        void acknowledge(Slot slot, ExactObjectRevision original);
        ExactObjectRevision acknowledged(Slot slot);
        CatalogObjectMembership.ExactReceipt confirm(Slot slot, ExactObjectRevision original, String digest);
        /** Complete verified physical output, in canonical URI order; not a proof of actual stage drain. */
        List<CatalogObjectMembership.ExactReceipt> verifiedOutputs();
    }
}
