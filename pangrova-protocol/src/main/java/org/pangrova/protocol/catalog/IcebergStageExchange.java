package org.pangrova.protocol.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;

import java.util.Objects;

/** Ordinary Iceberg stage operations for a registered original Worker; no publication or arbitrary source lookup. */
@Internal
public final class IcebergStageExchange {
    public static final String PATH = "/v1/internal/iceberg-compaction-stage";

    private IcebergStageExchange() {}

    public enum Operation { OPEN, ACTIVE, GROUP, RESERVE, START, ACKNOWLEDGE, OBSERVED, CONFIRM, VERIFIED }

    public record Call(CompactionStageLocator ref, Operation operation, JsonNode value) {
        public Call {
            Objects.requireNonNull(ref);
            Objects.requireNonNull(operation);
            Objects.requireNonNull(value);
        }
    }

    /** Original accepted metadata only. Catalog settings, callbacks, leases and credentials never cross the wire. */
    public record Source(IcebergCompactionAdmission.RecordedReference original,
            CatalogObjectMembership.Receipt metadata) {
        public Source {
            Objects.requireNonNull(original);
            Objects.requireNonNull(metadata);
        }
    }

    /** Wire view of the existing slot lifecycle; the domain constructor validates the revision against its state. */
    public record SlotState(MaintenanceStageObjectAuthority.Slot slot,
            org.pangrova.protocol.catalog.enums.CatalogWriteObjectState state, ExactObjectRevision revision) {
        public static SlotState of(MaintenanceStageObjectAuthority.Recorded original) {
            return new SlotState(original.slot(), original.state(), original.revision().orElse(null));
        }

        public MaintenanceStageObjectAuthority.Recorded recorded() {
            return new MaintenanceStageObjectAuthority.Recorded(slot, state, java.util.Optional.ofNullable(revision));
        }
    }

    public record Acknowledged(MaintenanceStageObjectAuthority.Slot slot, ExactObjectRevision revision) {}

    public record Confirmed(MaintenanceStageObjectAuthority.Slot slot, ExactObjectRevision revision, String sha256) {}
}
