package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Original issued Worker event staging slot, using the existing catalog-owned physical ledger. */
@Internal
public interface RealtimeEventStageAuthority {
    /** The original request comes from the owning Coordinator; the peer comes from its actual registered transport. */
    Session open(RealtimeEventTaskContract.Issued original);

    /** One actual admitted event task. Its owner, fence and deadline are never supplied by the fragment. */
    interface Session extends AutoCloseable {
        Recorded reserve(RealtimeEventStageReceipts.Fragment original, ExactObjectRevision.Target target);
        Recorded retained(RealtimeEventStageReceipts.Fragment original, ExactObjectRevision.Target target);
        void requireCurrent();
        void start(Slot slot);
        void acknowledge(Slot slot, ExactObjectRevision original);
        ExactObjectRevision acknowledged(Slot slot);
        CatalogObjectMembership.ExactReceipt confirm(Slot slot, ExactObjectRevision original, String observedSha256);
        @Override void close();
    }

    /** Metadata-only slot. The original receipt template has no physical revision until ACK. */
    record Slot(UUID id, RealtimeEventStageReceipts.Fragment original, ExactObjectRevision.Target target) {
        public Slot {
            Objects.requireNonNull(id);
            Objects.requireNonNull(original);
            Objects.requireNonNull(target);
        }
    }

    record Recorded(Slot slot, CatalogWriteObjectState state, Optional<ExactObjectRevision> revision) {
        public Recorded {
            Objects.requireNonNull(slot);
            Objects.requireNonNull(state);
            revision = Objects.requireNonNull(revision);
            boolean acknowledged = state == CatalogWriteObjectState.ACKNOWLEDGED
                    || state == CatalogWriteObjectState.VERIFIED;
            if (acknowledged != revision.isPresent()
                    || (acknowledged && !slot.target().acknowledged(revision.orElseThrow().versionId())
                            .equals(revision.orElseThrow()))) {
                throw new IllegalArgumentException("Event slot differs from its retained original provider revision");
            }
        }
    }
}
