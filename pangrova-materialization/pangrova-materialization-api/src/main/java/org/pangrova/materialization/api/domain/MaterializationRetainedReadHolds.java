package org.pangrova.materialization.api.domain;

import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.PhysicalIdentity;
import org.pangrova.materialization.api.enums.RefreshKind;

import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Objects;

/** Exact physical input reservations for the private, single-source FULL and incremental cohorts. */
public record MaterializationRetainedReadHolds(Scope scope, List<Selection> selections) {
    private static final int MAX_NAME_BYTES = 255;
    private static final int MAX_CONNECTOR_BYTES = 64;
    private static final int MAX_IDENTITY_BYTES = 8192;
    private static final int MAX_RELATION_KEY_BYTES = 2048;


    public MaterializationRetainedReadHolds {
        Objects.requireNonNull(scope, "scope");
        selections = List.copyOf(selections.stream()
                .sorted(Comparator.comparing(Selection::role)).toList());
        if (selections.size() != scope.roles().size()
                || !selections.stream().map(Selection::role).collect(java.util.stream.Collectors.toSet())
                        .equals(scope.roles())) {
            throw new IllegalArgumentException("Incomplete retained read member set");
        }
        if (scope.base().isPresent()) {
            requireIncrementalShape(selections);
        }
        if (scope.kind() == RefreshKind.INCREMENTAL_APPEND_ONLY) {
            var target = selection(RetainedReadRole.TARGET, selections);
            var before = selection(RetainedReadRole.BEFORE, selections);
            if (target.selectedSnapshot() == before.selectedSnapshot()
                    || target.sourceIdentity().equals(before.sourceIdentity())) {
                throw new IllegalArgumentException("Append retained read requires distinct original endpoints");
            }
        }
        for (var member : selections) {
            if (member.readRelationKey().isPresent() != scope.recordsRelationKey(member.role())) {
                throw new IllegalArgumentException("Retained read member relation key differs from its strategy role");
            }
        }
        if ((scope.kind() == RefreshKind.INCREMENTAL_PARTITION_REPLACE
                || scope.kind() == RefreshKind.INCREMENTAL_APPEND_ONLY)
                && selection(RetainedReadRole.TARGET, selections).readRelationKey().equals(
                        selection(RetainedReadRole.BASE_PHYSICAL, selections).readRelationKey())) {
            throw new IllegalArgumentException("Target and base retained read relation keys collide");
        }
    }

    private static void requireIncrementalShape(List<Selection> selections) {
        var target = selection(RetainedReadRole.TARGET, selections);
        var before = selection(RetainedReadRole.BEFORE, selections);
        var base = selection(RetainedReadRole.BASE_PHYSICAL, selections);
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

    /** A fresh logical observation may change its time, never its original token, identity or read policy. */
    public boolean sameObservedInterval(MaterializationRetainedReadHolds original) {
        if (scope.base().isEmpty() || !scope.equals(original.scope())) return false;
        if (!selection(RetainedReadRole.TARGET).equals(original.selection(RetainedReadRole.TARGET))
                || !selection(RetainedReadRole.BEFORE).equals(original.selection(RetainedReadRole.BEFORE))) {
            return false;
        }
        var offered = selection(RetainedReadRole.BASE_PHYSICAL);
        var previous = original.selection(RetainedReadRole.BASE_PHYSICAL);
        var token = offered.snapshot();
        var exact = new SourceSnapshotRef(token.connectorId(), token.snapshotToken(), token.schemaFingerprint(),
                token.policyFingerprint(), previous.snapshot().observedAt(), token.pinnable());
        return previous.equals(new Selection(offered.role(), offered.source(), exact, offered.selectedSnapshot(),
                offered.sourceIdentity(), offered.identity(), offered.readRelationKey()));
    }

    /** Membership describes the request, not a permit; the execution authority must verify the durable HELD receipt. */
    public void requireExecutionInput(RefreshAttempt attempt, List<PinnedSource> held) {
        var target = selection(RetainedReadRole.TARGET);
        if ((attempt.refreshKind() != RefreshKind.FULL
                    && attempt.refreshKind() != RefreshKind.INCREMENTAL_PARTITION_REPLACE
                    && attempt.refreshKind() != RefreshKind.INCREMENTAL_APPEND_ONLY)
                || scope.kind() != attempt.refreshKind()
                || !scope.base().map(Base::generation).equals(attempt.baseGeneration())
                || !scope.attempt().equals(attempt.id()) || !scope.tenant().equals(attempt.object().tenant().value())
                || !scope.owner().executionId().equals(attempt.fence().executionAnchor())
                || scope.controlEpoch() != attempt.fence().controlEpoch()
                || attempt.sourceVector().snapshots().size() != 1
                || attempt.sourceVector().snapshotOf(target.source()).filter(target.snapshot()::equals).isEmpty()
                || held.size() != selections().size()
                || !new java.util.HashSet<>(held).equals(selections().stream()
                        .map(member -> member.expectedPin(scope)).collect(java.util.stream.Collectors.toSet()))) {
            throw new IllegalArgumentException("Execution holds differ from their original retained read set");
        }
    }

    /** Returns the original selection for the exact typed role. */
    public Selection selection(RetainedReadRole role) {
        return selection(role, selections);
    }

    private static Selection selection(RetainedReadRole role, List<Selection> selections) {
        return selections.stream().filter(value -> value.role() == role).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Role is outside the retained read set: " + role));
    }

    /** Original immutable attempt and execution owner, not another lease or recovery authority. */
    public record Scope(AttemptId attempt, Owner owner, long controlEpoch, RefreshKind kind,
            Optional<Base> base, String tenant) {
        public Scope {
            Objects.requireNonNull(attempt, "attempt");
            Objects.requireNonNull(owner, "owner");
            Objects.requireNonNull(base, "base");
            Objects.requireNonNull(kind, "kind");
            if (!((kind == RefreshKind.FULL && base.isEmpty())
                    || ((kind == RefreshKind.INCREMENTAL_AFFECTED_KEY
                            || kind == RefreshKind.INCREMENTAL_PARTITION_REPLACE
                            || kind == RefreshKind.INCREMENTAL_APPEND_ONLY) && base.isPresent()))) {
                throw new IllegalArgumentException("Unsupported retained original strategy/base shape");
            }
            text(tenant, MAX_NAME_BYTES);
            if (controlEpoch <= 0) throw new IllegalArgumentException("Invalid control epoch");
        }

        public EnumSet<RetainedReadRole> roles() {
            return base.isPresent() ? EnumSet.of(RetainedReadRole.TARGET, RetainedReadRole.BEFORE,
                RetainedReadRole.BASE_PHYSICAL)
                    : EnumSet.of(RetainedReadRole.TARGET);
        }

        /** The canonical planner key is recorded only for the member shape that owns it. */
        public boolean recordsRelationKey(RetainedReadRole role) {
            if (!roles().contains(Objects.requireNonNull(role))) {
                throw new IllegalArgumentException("Role is outside the retained read scope: " + role);
            }
            return kind == RefreshKind.FULL || ((kind == RefreshKind.INCREMENTAL_PARTITION_REPLACE
                    || kind == RefreshKind.INCREMENTAL_APPEND_ONLY) && role != RetainedReadRole.BEFORE);
        }

        /** Stable owner of the explicitly reserved member. */
        public String pinOwner(RetainedReadRole role) {
            if (!roles().contains(Objects.requireNonNull(role))) {
                throw new IllegalArgumentException("Role is outside the retained read scope: " + role);
            }
            return "materialization-retained-v1:" + attempt.value() + ":" + role.name();
        }
    }

    public record Base(GenerationId generation, AttemptId producingAttempt) {
        public Base {
            Objects.requireNonNull(generation, "generation");
            Objects.requireNonNull(producingAttempt, "producingAttempt");
        }
    }

    /** Actual connector selected snapshot, including format-owned token and observed physical identity. */
    public record Selection(RetainedReadRole role, SourceRef source, SourceSnapshotRef snapshot, long selectedSnapshot,
            String sourceIdentity, PhysicalIdentity identity, Optional<String> readRelationKey) {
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
            Objects.requireNonNull(readRelationKey, "readRelationKey")
                    .ifPresent(key -> text(key, MAX_RELATION_KEY_BYTES));
            if (!"iceberg".equals(source.connectorId()) || !source.connectorId().equals(snapshot.connectorId())
                    || !snapshot.pinnable() || snapshot.isEmptySource() || selectedSnapshot <= 0) {
                throw new IllegalArgumentException("Retained read requires an exact nonempty Iceberg selection");
            }
        }

        public PinnedSource expectedPin(Scope scope) {
            return new PinnedSource(scope.tenant(), source, snapshot, scope.pinOwner(role));
        }
    }

    /** The actual positive connector receipts for every member of a durable reservation. */
    public record Acquired(MaterializationRetainedReadHolds reservation, List<Receipt> receipts) {
        public Acquired {
            Objects.requireNonNull(reservation, "reservation");
            var originalReceipts = List.copyOf(receipts);
            if (originalReceipts.size() != reservation.selections().size()
                    || reservation.selections().stream().anyMatch(selection -> originalReceipts.stream()
                        .filter(receipt -> receipt.matches(reservation.scope(), selection)).count() != 1)) {
                throw new IllegalArgumentException("Acquired receipts differ from the original retained role set");
            }
            receipts = originalReceipts;
        }

        public List<PinnedSource> heldSources() {
            return receipts.stream().map(Receipt::pin).toList();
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
