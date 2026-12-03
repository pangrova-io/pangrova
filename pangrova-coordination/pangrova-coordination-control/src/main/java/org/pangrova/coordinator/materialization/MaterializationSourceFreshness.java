package org.pangrova.coordinator.materialization;

import org.pangrova.coordinator.enums.MaterializationSourceFreshnessState;
import java.time.Instant;
import java.util.Optional;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.port.MaterializationStatus;

/** Point-in-time source evidence, distinct from the generation publication and scheduling clocks. */
record MaterializationSourceFreshness(MaterializationSourceFreshnessState state, Optional<Instant> observedAt) {

    MaterializationSourceFreshness {
        java.util.Objects.requireNonNull(state, "state");
        java.util.Objects.requireNonNull(observedAt, "observedAt");
        if ((state == MaterializationSourceFreshnessState.CURRENT
                || state == MaterializationSourceFreshnessState.CHANGED) != observedAt.isPresent()) {
            throw new IllegalArgumentException("Freshness evidence and observation clock must agree");
        }
    }

    static MaterializationSourceFreshness notObserved() {
        return new MaterializationSourceFreshness(MaterializationSourceFreshnessState.NOT_OBSERVED, Optional.empty());
    }

    static MaterializationSourceFreshness resolve(MaterializationStatus initial, MaterializationStatus current,
            Optional<SourceVector> observed) {
        var head = initial.published().orElseThrow();
        var currentHead = current.published().orElseThrow();
        if (observed.isEmpty() || !initial.object().incarnation().equals(current.object().incarnation())
                || !head.generation().equals(currentHead.generation())
                || head.definitionRevision() != currentHead.definitionRevision()
                || !head.sources().sameSnapshots(currentHead.sources())) {
            return new MaterializationSourceFreshness(MaterializationSourceFreshnessState.UNKNOWN, Optional.empty());
        }
        var fresh = observed.orElseThrow();
        if (fresh.canonicalVersion() != head.sources().canonicalVersion() || fresh.snapshots().size() != 1
                || !fresh.snapshots().keySet().equals(head.sources().snapshots().keySet())) {
            return new MaterializationSourceFreshness(MaterializationSourceFreshnessState.UNKNOWN, Optional.empty());
        }
        var entry = fresh.snapshots().entrySet().iterator().next();
        var endpoint = entry.getValue();
        var prior = head.sources().snapshotOf(entry.getKey()).orElseThrow();
        if (!endpoint.hasSameShape(prior)) {
            return new MaterializationSourceFreshness(MaterializationSourceFreshnessState.UNKNOWN, Optional.empty());
        }
        return new MaterializationSourceFreshness(
                prior.snapshotToken().equals(endpoint.snapshotToken()) ? MaterializationSourceFreshnessState.CURRENT
                    : MaterializationSourceFreshnessState.CHANGED,
                Optional.of(endpoint.observedAt()));
    }
}
