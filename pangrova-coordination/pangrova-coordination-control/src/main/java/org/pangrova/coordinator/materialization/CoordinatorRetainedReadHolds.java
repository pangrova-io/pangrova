package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldOutcome;
import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldState;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Receipt;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Scope;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Selection;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadHoldStore;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Private connector acquisition edge for the durable retained-input cohort. */
final class CoordinatorRetainedReadHolds {
    private final CatalogRegistry catalogs;
    private final MaterializationRetainedReadHoldStore store;

    CoordinatorRetainedReadHolds(CatalogRegistry catalogs, MaterializationRetainedReadHoldStore store) {
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
        this.store = Objects.requireNonNull(store, "store");
    }

    /** Captures the actual accepted selector without replacing its original observed source-vector value. */
    Selection capture(Scope scope, RetainedReadRole role, SourceRef source, SourceSnapshotRef expected,
            ConnectorReadSelection selected) {
        var deployment = RetainedCatalogDeployment.open(catalogs, source.catalog(), scope.tenant());
        var provider = provider(deployment, source);
        return capture(scope, role, source, expected, selected, deployment, provider);
    }

    /** Reserve the original role before the actual provider acquires its immutable tag. */
    MaterializationRetainedReadHolds.Acquired acquireOriginalFull(RefreshAttempt attempt, ExecutionAnchor anchor) {
        if (attempt.state() != AttemptState.BUILDING || attempt.refreshKind() != RefreshKind.FULL
                || attempt.baseGeneration().isPresent() || attempt.sourceVector().snapshots().size() != 1
                || !attempt.requesting().equals(attempt.definer())
                || !anchor.executionId().equals(attempt.fence().executionAnchor())) {
            throw MaterializationException.fenceRejected(
                    "Original retained FULL requires its building attempt and owner");
        }
        var member = attempt.sourceVector().snapshots().entrySet().iterator().next();
        var scope = new Scope(attempt.id(), new Owner(anchor.executionId(), anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken()), attempt.fence().controlEpoch(),
                RefreshKind.FULL, Optional.empty(), attempt.object().tenant().value());
        var deployment = RetainedCatalogDeployment.open(catalogs, member.getKey().catalog(), scope.tenant());
        var provider = provider(deployment, member.getKey());
        MaterializationSourceReadAdmission.requireOriginalRetainedCtas(member.getKey(), member.getValue(), provider);
        var selected = provider.observeExactSnapshot(member.getKey(), scope.tenant(), member.getValue());
        var original = new MaterializationRetainedReadHolds(scope, List.of(
                capture(scope, RetainedReadRole.TARGET, member.getKey(), member.getValue(), selected, deployment,
                    provider)));
        reserve(original);
        return new MaterializationRetainedReadHolds.Acquired(original, List.of(acquire(scope,
                RetainedReadRole.TARGET)));
    }

    /** Atomically reserves the original input vector and the protected logical publication before any SDK tags. */
    MaterializationRetainedReadHolds.Acquired acquireOriginalInterval(RefreshAttempt attempt, ExecutionAnchor anchor,
            Generation base, PublishedMaterializationBaseRead published, ReaderPin reader) {
        if (attempt.state() != AttemptState.BUILDING || !attempt.baseGeneration().equals(Optional.of(base.id()))
                || !attempt.object().equals(base.object()) || !attempt.incarnation().equals(base.incarnation())
                || attempt.definitionRevision() != base.definitionRevision()
                || !attempt.requesting().equals(attempt.definer())
                || !anchor.executionId().equals(attempt.fence().executionAnchor())
                || (attempt.refreshKind() != RefreshKind.INCREMENTAL_APPEND_ONLY
                        && attempt.refreshKind() != RefreshKind.INCREMENTAL_PARTITION_REPLACE)
                || attempt.sourceVector().snapshots().size() != 1
                || !base.sourceVector().snapshots().keySet().equals(attempt.sourceVector().snapshots().keySet())) {
            throw MaterializationException.fenceRejected("Original retained interval requires its issued base");
        }
        var scope = new Scope(attempt.id(), new Owner(anchor.executionId(), anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken()), attempt.fence().controlEpoch(),
                attempt.refreshKind(), Optional.of(new MaterializationRetainedReadHolds.Base(
                        base.id(), base.producingAttempt())), attempt.object().tenant().value());
        var target = attempt.sourceVector().snapshots().entrySet().iterator().next();
        var source = target.getKey();
        var before = base.sourceVector().snapshotOf(source).orElseThrow();
        var deployment = RetainedCatalogDeployment.open(catalogs, source.catalog(), scope.tenant());
        var provider = provider(deployment, source);
        MaterializationSourceReadAdmission.requireOriginalRetainedCtas(source, target.getValue(), provider);
        MaterializationSourceReadAdmission.requireOriginalRetainedCtas(source, before, provider);
        var set = new MaterializationRetainedReadHolds(scope, List.of(
                capture(scope, RetainedReadRole.TARGET, source, target.getValue(),
                        provider.observeExactSnapshot(source, scope.tenant(), target.getValue()), deployment, provider),
                capture(scope, RetainedReadRole.BEFORE, source, before,
                        provider.observeExactSnapshot(source, scope.tenant(), before), deployment, provider),
                capture(scope, RetainedReadRole.BASE_PHYSICAL, published.source(), published.token(),
                        published.read())));
        var reserved = store.reserveInterval(set, reader);
        var acquired = new MaterializationRetainedReadHolds.Acquired(reserved,
                scope.roles().stream().map(role -> acquire(scope, role)).toList());
        reserved.requireExecutionInput(attempt, acquired.heldSources());
        return acquired;
    }

    private static Selection capture(Scope scope, RetainedReadRole role, SourceRef source, SourceSnapshotRef expected,
            ConnectorReadSelection selected, RetainedCatalogDeployment deployment, SourceProvider provider) {
        MaterializationSourceReadAdmission.requireOriginalReadContract(source, provider);
        if (!provider.recognizesExactReadToken(expected)) {
            throw new IllegalArgumentException("Retained reads cannot reinterpret legacy snapshot tokens");
        }
        var described = provider.describeExactSelected(source, scope.tenant(), selected,
                expected.policyFingerprint());
        if (!described.snapshotToken().equals(expected.snapshotToken()) || !described.hasSameShape(expected)) {
            throw new IllegalArgumentException("Retained read differs from the original source-vector selection");
        }
        var identity = MaterializationAdmissionEvidence.physical(deployment.fingerprint(),
                selected.schemaIdentity().orElseThrow().tableIdentity());
        deployment.verifyCurrent();
        return new Selection(role, source, expected, selected.snapshotId().orElseThrow(),
                selected.sourceIdentity(), identity, scope.recordsRelationKey(role)
                        ? Optional.of(PlanningSnapshotSelectors.tableKey(
                                source.catalog(), source.schema(), source.table()))
                        : Optional.empty());
    }

    RetainedReadHoldOutcome reserve(MaterializationRetainedReadHolds reservation) {
        return store.reserve(reservation);
    }

    /**
     * Starts physical acquisition only after the durable ACQUIRING transition.
     * A retry of an uncertain acquisition uses the original tag owner. A HELD
     * receipt is only re-observed: missing evidence is never recreated from a
     * later observation.
     */
    Receipt acquire(Scope scope, RetainedReadRole role) {
        var original = store.find(scope.attempt()).orElseThrow().reservation();
        if (!original.scope().equals(scope)) throw new IllegalArgumentException("Retained read scope changed");
        var selected = original.selection(role);
        var state = store.begin(scope, role);
        var deployment = RetainedCatalogDeployment.open(catalogs, selected.source().catalog(), scope.tenant())
                .requireExpected(selected.identity().catalogSha256());
        var provider = provider(deployment, selected.source());
        MaterializationSourceReadAdmission.requireOriginalReadContract(selected.source(), provider);
        if (!provider.recognizesExactReadToken(selected.snapshot())) {
            throw new IllegalStateException("Durable retained read cannot be resolved by its original connector");
        }
        PinnedSource pin = selected.expectedPin(scope);
        if (state == RetainedReadHoldState.ACQUIRING) {
            pin = provider.pin(selected.source(), scope.tenant(), selected.snapshot(), scope.pinOwner(role));
        } else if (state != RetainedReadHoldState.HELD) {
            throw new IllegalStateException("Retained read acquisition did not enter ACQUIRING");
        }
        if (!pin.equals(selected.expectedPin(scope))) {
            throw new IllegalStateException("Connector returned a different retained read hold");
        }
        var read = provider.resolveExactSnapshot(pin);
        var receipt = new Receipt(pin, read.snapshotId().orElseThrow(), read.sourceIdentity(),
                MaterializationAdmissionEvidence.physical(deployment.fingerprint(),
                        read.schemaIdentity().orElseThrow().tableIdentity()));
        deployment.verifyCurrent();
        if (!receipt.matches(scope, selected)) {
            throw new IllegalStateException("Confirmed physical read differs from its original reservation");
        }
        store.confirm(scope, role, receipt);
        return receipt;
    }

    static SourceProvider provider(RetainedCatalogDeployment deployment, SourceRef source) {
        var provider = deployment.serving().getMaterializationSourceProvider().orElseThrow();
        if (!source.connectorId().equals(provider.connectorId())) {
            throw new IllegalArgumentException("Retained read source connector differs from its admitted catalog");
        }
        provider.capabilities(source).requireCompatibleVersion();
        return provider;
    }
}
