package org.pangrova.protocol.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.enums.PaimonStageOperation;

import java.util.Objects;

/** The bounded Paimon-specific operation on the original maintenance transport. */
@Internal
public final class PaimonStageMessages {
    private PaimonStageMessages() {}

    public record Call(CompactionStageLocator ref, PaimonStageOperation operation, JsonNode value) {
        public Call {
            Objects.requireNonNull(ref);
            Objects.requireNonNull(operation);
            Objects.requireNonNull(value);
        }
    }
}
