package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.PinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.query.api.session.QuerySession.RetainedReadSelection;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.security.api.enums.Privilege;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/** Checks complete durable member authority before selecting protected sources; no new source is implied. */
final class DatasetRetainedSourceAuthority {
    private DatasetRetainedSourceAuthority() {}

    /**
     * A stored catalog definition and the complete independently held source list must agree.
     * Empty member rows are the historic scalar contract only, not reconstructed multi-source evidence.
     */
    static List<SourceHoldStatus> validate(Version version, TrainingDatasetVersion logical,
            List<SourceHoldStatus> stored) {
        var definition = version.definition();
        if (!definition.key().equals(new Key(logical.id(), logical.version()))) {
            throw new IllegalStateException("Dataset retained authority differs from its catalog version");
        }
        if (stored.isEmpty()) {
            if (!logical.sourceSnapshots().equals(Map.of(definition.source().id(), definition.source().snapshot()))) {
                throw new IllegalStateException("Legacy Dataset has no complete retained member evidence");
            }
            return List.of();
        }
        var members = DatasetSourceHold.validate(stored.stream().map(SourceHoldStatus::hold).toList(),
                definition, logical.sourceSnapshots());
        var bySource = new HashMap<String, SourceHoldStatus>();
        for (var status : stored) {
            bySource.put(status.hold().source().id(), status);
        }
        for (var hold : members) {
            requireOwner(definition, hold);
        }
        version.intent().ifPresent(intent -> DatasetSourceHold.requireAuthority(members, definition, intent));
        var ordered = members.stream().map(member -> bySource.get(member.source().id())).toList();
        if (version.state() == State.PUBLISHED) {
            requirePinned(version, ordered);
            if (definition.strategy() == ReadStrategy.SNAPSHOT && !version.snapshot().orElseThrow()
                    .sourceReadIdentity().equals(ordered.get(0).hold().readIdentity())) {
                throw new IllegalStateException("Dataset publication differs from its retained primary identity");
            }
        }
        return ordered;
    }

    /** Admission and retention release use the same exact connector owner identity. */
    static void requireOwner(Definition definition, DatasetSourceHold hold) {
        boolean primary = definition.source().id().equals(hold.source().id());
        String expectedOwner = primary ? definition.pinOwner()
                : SnapshotPinOwner.forTrainingDataset(DatasetSourceHold.ownerDigest(
                        definition.pinOwner(), hold.source().id())).id();
        if ((primary && !definition.source().equals(hold.source())) || !expectedOwner.equals(hold.owner())) {
            throw new IllegalStateException("Dataset retained member differs from its canonical owner");
        }
    }

    /** Reauthorize every source in canonical order, including an unqualified multi-member publication candidate. */
    static List<SourceHoldStatus> requireSelect(Version version, TrainingDatasetVersion logical,
            List<SourceHoldStatus> stored, Consumer<QualifiedTableName> checkSelect) {
        var members = validate(version, logical, stored);
        if (members.isEmpty()) {
            checkSelect.accept(TrainingDatasetSourceRetention.name(version.definition().source()));
        } else {
            for (var member : members) {
                checkSelect.accept(TrainingDatasetSourceRetention.name(member.hold().source()));
            }
        }
        return members;
    }

    /**
     * Assembles a candidate read fence only from complete confirmed member identities and the protected
     * compilation. PUBLISHING multi-member versions remain barred from public reads by the lifecycle.
     */
    static SnapshotReadFence pinnedFence(Version version, TrainingDatasetVersion logical,
            List<SourceHoldStatus> stored, AuthorizedRelation relation) {
        var members = validate(version, logical, stored);
        if (version.definition().strategy() != ReadStrategy.SNAPSHOT
                || (version.state() != State.PUBLISHING && version.state() != State.PUBLISHED)
                || !Sha256Digests.matchesSha256(logical.normalizedPlan(), logical.normalizedPlanSha256())
                || !Sha256Digests.matchesSha256(relation.planBytes(), logical.normalizedPlanSha256())) {
            throw new IllegalStateException("Dataset retained fence requires the immutable protected compilation");
        }
        requirePinned(version, members);
        var selectedPermissions = version.intent().orElseThrow().authorizationScope().permissions().stream()
                .filter(permission -> permission.privilege() == Privilege.SELECT).toList();
        if (!Set.copyOf(selectedPermissions).equals(Set.copyOf(relation.requireReadPermissions()))) {
            throw new IllegalStateException("Dataset retained read policy differs from its admitted compilation");
        }
        var selections = new HashMap<String, RetainedReadSelection>();
        if (members.isEmpty()) {
            // Legacy versions may use only the already published scalar identity.
            if (version.state() != State.PUBLISHED) {
                throw new IllegalStateException("Legacy Dataset has no qualified member candidate");
            }
            var definition = version.definition();
            add(selections, TrainingDatasetSourceRetention.name(definition.source()), definition.source().snapshot(),
                    version.snapshot().orElseThrow().sourceReadIdentity(), definition.sourceCatalogSha256());
        } else {
            for (var member : members) {
                var hold = member.hold();
                add(selections, TrainingDatasetSourceRetention.name(hold.source()), hold.source().snapshot(),
                        hold.readIdentity(), hold.catalogSha256());
            }
        }
        var fence = SnapshotReadFence.forSources(selections, logical.normalizedPlanSha256());
        RetainedScanEvidence.requireComplete(fence, relation.sources());
        return fence;
    }

    private static void requirePinned(Version version, List<SourceHoldStatus> members) {
        if (version.pinState() != PinState.PINNED || version.intent().isEmpty()
                || members.stream().anyMatch(member -> member.state() != PinState.PINNED)) {
            throw new IllegalStateException("Dataset retained authority requires every source hold");
        }
    }

    private static void add(Map<String, RetainedReadSelection> selections, QualifiedTableName name,
            String snapshot, String identity, String catalogSha256) {
        long value = Long.parseLong(snapshot);
        if (value <= 0 || !Long.toString(value).equals(snapshot)) {
            throw new IllegalStateException("Dataset retained source requires a canonical positive snapshot");
        }
        String key = PlanningSnapshotSelectors.tableKey(name.catalog(), name.schema(), name.table());
        if (selections.putIfAbsent(key, new RetainedReadSelection(value, identity, catalogSha256)) != null) {
            throw new IllegalStateException("Dataset retained source selectors are ambiguous");
        }
    }
}
