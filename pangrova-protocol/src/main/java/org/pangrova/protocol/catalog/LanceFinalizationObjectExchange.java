package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.LanceCompactionStageOperation;
import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.api.annotation.Internal;

import java.util.Objects;

/** Already issued final metadata operations over the existing qualified private transport. */
@Internal
public final class LanceFinalizationObjectExchange {
    public static final String PATH = "/v1/internal/lance-finalization-objects";
    public static final int MAX_REPLY_BYTES = 64 * 1024;

    private LanceFinalizationObjectExchange() {}

    public record Call(LanceCompactionFinalCommand locator, LanceCompactionStageOperation operation,
            JsonNode data) {
        public Call {
            Objects.requireNonNull(locator);
            Objects.requireNonNull(operation);
            Objects.requireNonNull(data);
        }
    }

    /** Initial output declaration of the already authenticated indexed producer, before physical writes. */
    public record IndexedReserve(LanceCompactionFinalJoin.Metadata manifest,
            LanceCompactionFinalJoin.Metadata transaction, LanceCompactionFinalJoin.RemappedIndex index) {
        public IndexedReserve {
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(transaction);
            Objects.requireNonNull(index);
        }

        /** The caller must independently reopen the original assigned indexed publication before reserving. */
        public LanceCompactionIndexCandidate.CompleteInventory freeze(
                LanceCompactionAuthority.StageSource source, LanceCompactionAuthority.FinalIdentity identity) {
            return LanceCompactionIndexCandidate.freeze(source, identity, index.successor(), index.fieldId(),
                    index.members()).complete(manifest, transaction);
        }
    }
}
