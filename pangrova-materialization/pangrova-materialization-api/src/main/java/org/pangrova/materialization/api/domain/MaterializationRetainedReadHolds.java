package org.pangrova.materialization.api.domain;

import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.PhysicalIdentity;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/** Exact physical input reservations for the private, single-source affected-key cohort. */
public record MaterializationRetainedReadHolds(Scope scope, Selection target, Selection before, Selection base) {
    private static final int MAX_NAME_BYTES = 255;
    private static final int MAX_CONNECTOR_BYTES = 64;
    private static final int MAX_IDENTITY_BYTES = 8192;

    public enum Role { TARGET, BEFORE, BASE_PHYSICAL }

    public MaterializationRetainedReadHolds {
        Objects.requireNonNull(scope, "scope");
        requireRole(target, Role.TARGET);
        requireRole(before, Role.BEFORE);
        requireRole(base, Role.BASE_PHYSICAL);
        if (!target.source().equals(before.source()) || !target.snapshot().hasSameShape(before.snapshot())
                || !target.identity().equals(before.identity())
                || base.source().equals(target.source())
                || !base.source().connectorId().equals(target.source().connectorId())
                || !base.source().catalog().equals(target.source().catalog())
                || !base.identity().catalogSha256().equals(target.identity().catalogSha256())
                || base.identity().tableUuid().equals(target.identity().tableUuid())) {
            throw new IllegalArgumentException(
                    "Retained read roles do not identify one exact source and physical base");
        }
    }

    private static void requireRole(Selection selection, Role role) {
        if (selection == null || selection.role() != role) {
            throw new IllegalArgumentException("Missing retained read role " + role);
        }
    }

    public List<Selection> selections() { return List.of(target, before, base); }

    /** Returns the original selection for the exact typed role. */
    public Selection selection(Role role) {
        return switch (role) {
            case TARGET -> target;
            case BEFORE -> before;
            case BASE_PHYSICAL -> base;
        };
    }

    /** Original immutable attempt and execution owner, not another lease or recovery authority. */
    public record Scope(AttemptId attempt, Owner owner, long controlEpoch, GenerationId baseGeneration,
            AttemptId baseProducingAttempt, String tenant) {
        public Scope {
            Objects.requireNonNull(attempt, "attempt");
            Objects.requireNonNull(owner, "owner");
            Objects.requireNonNull(baseGeneration, "baseGeneration");
            Objects.requireNonNull(baseProducingAttempt, "baseProducingAttempt");
            text(tenant, MAX_NAME_BYTES);
            if (controlEpoch <= 0) throw new IllegalArgumentException("Invalid control epoch");
        }

        public String pinOwner(Role role) {
            return "materialization-retained-v1:" + attempt.value() + ":" + Objects.requireNonNull(role).name();
        }
    }

    /** Actual connector selected snapshot, including format-owned token and observed physical identity. */
    public record Selection(Role role, SourceRef source, SourceSnapshotRef snapshot, long selectedSnapshot,
            String sourceIdentity, PhysicalIdentity identity) {
        public Selection {
            Objects.requireNonNull(role, "role");
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(snapshot, "snapshot");
            Objects.requireNonNull(identity, "identity");
            text(source.connectorId(), MAX_CONNECTOR_BYTES);
            text(source.catalog(), MAX_NAME_BYTES);
            text(source.schema(), MAX_NAME_BYTES);
            text(source.table(), MAX_NAME_BYTES);
            text(snapshot.snapshotToken(), MAX_IDENTITY_BYTES);
            text(snapshot.schemaFingerprint(), MAX_NAME_BYTES);
            text(snapshot.policyFingerprint(), MAX_NAME_BYTES);
            text(sourceIdentity, MAX_IDENTITY_BYTES);
            if (!"iceberg".equals(source.connectorId()) || !source.connectorId().equals(snapshot.connectorId())
                    || !snapshot.pinnable() || snapshot.isEmptySource() || selectedSnapshot <= 0) {
                throw new IllegalArgumentException("Retained read requires an exact nonempty Iceberg selection");
            }
        }

        public PinnedSource expectedPin(Scope scope) {
            return new PinnedSource(scope.tenant(), source, snapshot, scope.pinOwner(role));
        }
    }

    /** Positive provider acknowledgement and independently observed retained selection. */
    public record Receipt(PinnedSource pin, long selectedSnapshot, String sourceIdentity, PhysicalIdentity identity) {
        public Receipt {
            Objects.requireNonNull(pin, "pin");
            Objects.requireNonNull(identity, "identity");
            text(sourceIdentity, MAX_IDENTITY_BYTES);
            if (selectedSnapshot <= 0) throw new IllegalArgumentException("Invalid received retained snapshot");
        }

        public boolean matches(Scope scope, Selection selection) {
            return pin.equals(selection.expectedPin(scope)) && selectedSnapshot == selection.selectedSnapshot()
                    && sourceIdentity.equals(selection.sourceIdentity()) && identity.equals(selection.identity());
        }
    }

    private static void text(String value, int maxBytes) {
        if (value == null || value.isBlank() || value.indexOf(0) >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)
                || value.getBytes(StandardCharsets.UTF_8).length > maxBytes) {
            throw new IllegalArgumentException("Invalid bounded retained read identity");
        }
    }
}
