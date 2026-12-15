package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.enums.SourceRetentionMode;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.materialization.api.port.SourceSnapshotPinner;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.MaterializationCapabilities;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;

import java.util.List;
import java.util.Set;
import java.util.Objects;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.enums.PartitionAlignmentShape;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.BiFunction;

/** Resolves the owning connector of each source and delegates exact snapshot holds. */
final class CoordinatorSourceSnapshotPinner implements SourceSnapshotPinner {

    private final CatalogRegistry catalogs;
    private final Optional<OriginalRetentionAuthority> originalRetention;

    private final Optional<BiFunction<RefreshAttempt, Generation,
            PublishedMaterializationBaseRead>> intervalBase;

    CoordinatorSourceSnapshotPinner(CatalogRegistry catalogs) {
        this(catalogs, Optional.empty());
    }

    CoordinatorSourceSnapshotPinner(CatalogRegistry catalogs, Optional<OriginalRetentionAuthority> originalRetention) {
        this(catalogs, originalRetention, Optional.empty());
    }

    CoordinatorSourceSnapshotPinner(CatalogRegistry catalogs, Optional<OriginalRetentionAuthority> originalRetention,
            Optional<BiFunction<RefreshAttempt, Generation, PublishedMaterializationBaseRead>> base) {
        this.intervalBase = Objects.requireNonNull(base, "base");
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
        this.originalRetention = Objects.requireNonNull(originalRetention, "originalRetention");
    }

    record OriginalRetentionAuthority(CoordinatorRetainedReadHolds holds, Function<String, ExecutionAnchor> owner) {
        OriginalRetentionAuthority {
            Objects.requireNonNull(holds, "holds");
            Objects.requireNonNull(owner, "owner");
        }
    }

    @Override
    public SourceRetentionMode selectRetention(RefreshAttempt attempt) {
        var members = attempt.sourceVector().snapshots();
        boolean exact = members.entrySet().stream().anyMatch(member ->
                provider(member.getKey()).recognizesExactReadToken(member.getValue()));
        if (!exact) return SourceRetentionMode.ATTEMPT_SOURCE_PINS;
        if (originalRetention.isPresent() && intervalBase.isPresent() && members.size() == 1
                && attempt.requesting().equals(attempt.definer()) && attempt.baseGeneration().isPresent()
                && (attempt.refreshKind() == RefreshKind.INCREMENTAL_APPEND_ONLY
                        || attempt.refreshKind() == RefreshKind.INCREMENTAL_PARTITION_REPLACE)) {
            var selected = members.entrySet().iterator().next();
            MaterializationSourceReadAdmission.requireOriginalRetainedCtas(
                    selected.getKey(), selected.getValue(), provider(selected.getKey()));
            return SourceRetentionMode.ORIGINAL_INTERVAL_ROLES;
        }
        if (originalRetention.isPresent() && intervalBase.isPresent() && members.size() == 1
                && attempt.requesting().equals(attempt.definer()) && attempt.baseGeneration().isPresent()
                && (attempt.refreshKind() == RefreshKind.INCREMENTAL_AFFECTED_KEY
                        || attempt.refreshKind() == RefreshKind.INCREMENTAL_CDC)) {
            var selected = members.entrySet().iterator().next();
            MaterializationSourceReadAdmission.requireOriginalRetainedCtas(
                    selected.getKey(), selected.getValue(), provider(selected.getKey()));
            return SourceRetentionMode.ATTEMPT_SOURCE_PINS;
        }
        if (originalRetention.isEmpty() || attempt.refreshKind() != RefreshKind.FULL
                || attempt.baseGeneration().isPresent() || members.size() != 1
                || !attempt.requesting().equals(attempt.definer())) {
            throw MaterializationException.capabilityUnavailable(
                    "Exact source requires a qualified original retained FULL");
        }
        var selected = members.entrySet().iterator().next();
        MaterializationSourceReadAdmission.requireOriginalRetainedCtas(
                selected.getKey(), selected.getValue(), provider(selected.getKey()));
        return SourceRetentionMode.ORIGINAL_FULL_TARGET;
    }

    @Override
    public MaterializationRetainedReadHolds.Acquired acquireOriginalFull(RefreshAttempt attempt) {
        if (selectRetention(attempt) != SourceRetentionMode.ORIGINAL_FULL_TARGET) {
            throw MaterializationException.capabilityUnavailable("Original retained FULL was not selected");
        }
        var authority = originalRetention.orElseThrow();
        return authority.holds().acquireOriginalFull(attempt,
                authority.owner().apply(attempt.fence().executionAnchor()));
    }

    @Override
    public MaterializationRetainedReadHolds.Acquired acquireOriginalInterval(
            RefreshAttempt attempt, Generation base, ReaderPin reader) {
        if (selectRetention(attempt) != SourceRetentionMode.ORIGINAL_INTERVAL_ROLES) {
            throw MaterializationException.capabilityUnavailable("Original retained interval was not selected");
        }
        var authority = originalRetention.orElseThrow();
        var published = intervalBase.orElseThrow().apply(attempt, base);
        return authority.holds().acquireOriginalInterval(attempt, authority.owner().apply(
                attempt.fence().executionAnchor()), base, published, reader);
    }

    @Override
    public PinnedSource pinPublishedBase(RefreshAttempt attempt, Generation base) {
        if ((attempt.refreshKind() != RefreshKind.INCREMENTAL_AFFECTED_KEY
                && attempt.refreshKind() != RefreshKind.INCREMENTAL_CDC)
                || attempt.baseGeneration().isEmpty()
                || !attempt.baseGeneration().orElseThrow().equals(base.id())
                || !attempt.requesting().equals(attempt.definer())
                || attempt.sourceVector().snapshots().size() != 1
                || originalRetention.isEmpty() || intervalBase.isEmpty()) {
            throw MaterializationException.capabilityUnavailable(
                    "Keyed base hold requires its original retained request");
        }
        var published = intervalBase.orElseThrow().apply(attempt, base);
        var provider = provider(published.source());
        MaterializationSourceReadAdmission.requireOriginalRetainedCtas(
                published.source(), published.token(), provider);
        return provider.pin(published.source(), attempt.object().tenant().value(), published.token(),
                attempt.id().value().toString());
    }

    @Override
    public PinnedSource pin(String tenant, SourceRef source, SourceSnapshotRef expected,
            String pinOwner) {
        SourceProvider provider = provider(source);
        if (!capabilities(provider, source).snapshotPin()) {
            throw MaterializationException.capabilityUnavailable(
                    "connector " + provider.connectorId() + " cannot retain " + source.canonicalName());
        }
        return provider.pin(source, tenant, expected, pinOwner);
    }

    @Override
    public java.util.Optional<OrdinaryHold> prepareOrdinaryHold(RefreshAttempt attempt) {
        if (originalRetention.isEmpty() || attempt.refreshKind() != RefreshKind.FULL
                || attempt.baseGeneration().isPresent() || attempt.sourceVector().snapshots().size() != 1) {
            return java.util.Optional.empty();
        }
        var member = attempt.sourceVector().snapshots().entrySet().iterator().next();
        var provider = provider(member.getKey());
        var observer = provider.ordinaryHoldObserver();
        if (observer.isEmpty()) {
            return java.util.Optional.empty();
        }
        var intended = new PinnedSource(attempt.object().tenant().value(), member.getKey(), member.getValue(),
                attempt.id().value().toString());
        var selected = observer.orElseThrow().select(intended);
        if (!selected.intended().equals(intended)) {
            throw MaterializationException.requestRejected(
                    "connector ordinary selection differs from its original planned source");
        }
        var anchor = originalRetention.orElseThrow().owner().apply(attempt.fence().executionAnchor());
        var owner = new org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner(
                anchor.executionId(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken());
        var catalogSha256 = org.pangrova.coordinator.metadata.RetainedCatalogDeployment.open(
                catalogs, member.getKey().catalog(), attempt.object().tenant().value()).fingerprint();
        return java.util.Optional.of(new OrdinaryHold(intended, selected, owner, catalogSha256));
    }

    @Override
    public org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Acquisition
            acquireOrdinaryObservation(
                    org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Selection selected) {
        var intended = selected.intended();
        var observer = provider(intended.source()).ordinaryHoldObserver().orElseThrow(() ->
                MaterializationException.capabilityUnavailable("Ordinary source observation is not qualified"));
        return observer.acquireObservation(selected);
    }

    @Override
    public org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.ReleaseObservation
            observeOrdinaryRelease(
                    org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Selection selected) {
        var intended = selected.intended();
        var observer = provider(intended.source()).ordinaryHoldObserver().orElseThrow(() ->
                MaterializationException.capabilityUnavailable("Ordinary source release is not qualified"));
        return observer.observeRelease(selected);
    }

    @Override
    public ChangeSetPlan changeSet(PinnedSource from, PinnedSource to, ChangeSetMode mode,
            PartitionAlignment alignment) {
        if (!from.source().equals(to.source()) || !from.tenant().equals(to.tenant())) {
            throw MaterializationException.requestRejected(
                    "a change set requires two pinned snapshots of the same source and tenant");
        }
        SourceProvider provider = provider(from.source());
        MaterializationCapabilities capabilities = capabilities(provider, from.source());
        if (!capabilities.supports(mode)) {
            throw MaterializationException.capabilityUnavailable(
                    "connector " + provider.connectorId() + " cannot serve " + mode
                            + " change sets for " + from.source().canonicalName());
        }
        return switch (mode) {
            case APPEND_ONLY, PARTITION_REPLACE -> provider.changeSet(from, to, mode);
            case AFFECTED_KEY, CDC -> groupedChangeSet(provider, from, to, mode, alignment);
        };
    }

    private static ChangeSetPlan groupedChangeSet(SourceProvider provider, PinnedSource from, PinnedSource to,
            ChangeSetMode mode, PartitionAlignment alignment) {
        List<String> grouping = alignment.columns().stream().filter(PartitionAlignment.Column::groupingKey)
                .map(PartitionAlignment.Column::sourceColumn).toList();
        if (alignment.shape() != PartitionAlignmentShape.AGGREGATE || grouping.isEmpty()) {
            throw MaterializationException.incrementalUnsupported(
                    "Grouped change proof requires directly exposed source grouping columns");
        }
        var plan = mode == ChangeSetMode.CDC ? provider.snapshotCdcChangeSet(from, to, grouping)
                : provider.affectedKeyChangeSet(from, to, grouping);
        if (plan == null || plan.mode() != mode || plan.affectedKeys().isEmpty()) {
            throw MaterializationException.requestRejected("Connector returned no matching typed grouping proof");
        }
        plan.requirePinnedEndpoints(from, to);
        // A connector may order fields by stable field ID, not the order of the projection.
        var fields = plan.affectedKeys().orElseThrow().fields().stream()
                .map(AffectedKeyMembership.Field::name).toList();
        if (!Set.copyOf(grouping).equals(Set.copyOf(fields))) {
            throw MaterializationException.requestRejected(
                    "Connector grouping proof differs from the planned source columns");
        }
        return plan;
    }

    @Override
    public ChangeProof verify(PinnedSource from, PinnedSource to, ChangeSetPlan plan) {
        plan.requirePinnedEndpoints(from, to);
        return provider(plan.source()).verify(from, to, plan);
    }

    @Override
    public void unpin(PinnedSource pinned) {
        provider(pinned.source()).unpin(pinned);
    }

    private SourceProvider provider(SourceRef source) {
        SourceProvider provider = catalogs.getCatalog(source.catalog())
                .getMaterializationSourceProvider()
                .orElseThrow(() -> MaterializationException.capabilityUnavailable(
                        "catalog " + source.catalog()
                                + " cannot pin materialization source snapshots"));
        if (!provider.connectorId().equals(source.connectorId())) {
            throw MaterializationException.requestRejected(
                    "source connector " + source.connectorId() + " does not match catalog "
                            + source.catalog());
        }
        return provider;
    }

    // The SPI declares capabilities per source, not per catalog or connector ID.
    private static MaterializationCapabilities capabilities(SourceProvider provider, SourceRef source) {
        MaterializationCapabilities capabilities = provider.capabilities(source);
        capabilities.requireCompatibleVersion();
        return capabilities;
    }
}
