package org.pangrova.connector.api.materialization;

import org.pangrova.common.api.annotation.Internal;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;

/** Private exact connector release contract; does not grant execution or collection authority. */
@Internal
public final class RetainedReadRelease {
    private static final int MAX_IDENTITY_BYTES = 8192;

    private RetainedReadRelease() {}

    /** Original durable role selection and already persisted release intent. */
    public record Request(UUID intentId, PinnedSource pin, long selectedSnapshot,
            String sourceIdentity, UUID tableUuid, String tableLocation) {
        public Request {
            Objects.requireNonNull(intentId, "intentId");
            Objects.requireNonNull(pin, "pin");
            Objects.requireNonNull(tableUuid, "tableUuid");
            requireText(sourceIdentity);
            requireText(tableLocation);
            if (selectedSnapshot <= 0 || !pin.snapshot().pinnable() || pin.snapshot().isEmptySource()
                    || !pin.pinOwner().startsWith("materialization-retained-v1:")) {
                throw new IllegalArgumentException("Release requires an original retained materialization role");
            }
        }
    }

    /** Positive fresh exact absence of the original tag, independent of prior commit acknowledgement. */
    public record Receipt(UUID intentId, PinnedSource pin, long selectedSnapshot,
            UUID observedTableUuid, String observedTableLocation, String observedMetadataLocation) {
        public Receipt {
            Objects.requireNonNull(intentId, "intentId");
            Objects.requireNonNull(pin, "pin");
            Objects.requireNonNull(observedTableUuid, "observedTableUuid");
            requireText(observedTableLocation);
            requireText(observedMetadataLocation);
            if (selectedSnapshot <= 0) throw new IllegalArgumentException("Missing original retained snapshot");
        }

        /** Checks the observed connector identity against the original persisted request. */
        public boolean matches(Request request) {
            return intentId.equals(request.intentId()) && pin.equals(request.pin())
                    && selectedSnapshot == request.selectedSnapshot()
                    && observedTableUuid.equals(request.tableUuid())
                    && observedTableLocation.equals(request.tableLocation());
        }
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank() || value.indexOf(0) >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)
                || value.getBytes(StandardCharsets.UTF_8).length > MAX_IDENTITY_BYTES) {
            throw new IllegalArgumentException("Invalid bounded retained release identity");
        }
    }
}
