package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector.QualifiedGrantPolicy;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.enums.IcebergCompactionGroupKind;

import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/** Reuses only immutable, format-owned group classification during one synchronous placement. */
final class IcebergPlacementGrants implements QualifiedGrantPolicy {
    record Group(IcebergCompactionGroupKind kind, Map<IcebergCompactionQualification.Peer, NativeSortBudget> budgets,
            Set<IcebergCompactionQualification.Peer> deleteAware) {
        Group(IcebergCompactionGroupKind kind, Map<IcebergCompactionQualification.Peer, NativeSortBudget> budgets) {
            this(kind, budgets, Set.of());
        }

        Group {
            requireNonNull(kind);
            budgets = Map.copyOf(budgets);
            deleteAware = Set.copyOf(deleteAware);
        }

        static Group unavailable() {
            return new Group(IcebergCompactionGroupKind.UNRECOGNIZED, Map.of());
        }

        Optional<StageResourceGrant> qualify(WorkerInfo worker, StageResourceGrant original) {
            if (worker.workerExecutionIdentity() == null) return Optional.empty();
            return switch (kind) {
                case ORDINARY -> Optional.of(original).filter(grant -> !grant.hasCompactionNativeSort());
                case DELETE_AWARE -> Optional.of(original).filter(grant -> !grant.hasCompactionNativeSort()
                        && deleteAware.contains(new IcebergCompactionQualification.Peer(
                                worker.workerId(), worker.workerExecutionIdentity())));
                case NATIVE_SORT -> IcebergCompactionCatalogs.sortedGrant(original, budgets.get(
                        new IcebergCompactionQualification.Peer(worker.workerId(), worker.workerExecutionIdentity())),
                        worker.availableMemoryBytes());
                case UNRECOGNIZED -> Optional.empty();
            };
        }
    }

    private final QualifiedGrantPolicy original;
    private final BiFunction<SecurityContext, CompactionStageCodec.Work, Group> groups;

    IcebergPlacementGrants(QualifiedGrantPolicy original,
            BiFunction<SecurityContext, CompactionStageCodec.Work, Group> groups) {
        this.original = requireNonNull(original);
        this.groups = requireNonNull(groups);
    }

    @Override public Optional<StageResourceGrant> grant(WorkerInfo worker, SecurityContext security,
            CompactionStageCodec.Work work) {
        var existing = original.grant(worker, security, work);
        if (!iceberg(work)) return existing;
        if (worker.workerExecutionIdentity() == null) return Optional.empty();
        return existing.flatMap(grant -> groups.apply(security, work).qualify(worker, grant));
    }

    @Override public Function<WorkerInfo, Optional<StageResourceGrant>> forPlacement(
            SecurityContext security, CompactionStageCodec.Work work) {
        var candidates = original.forPlacement(security, work);
        if (!iceberg(work)) return candidates;
        return new CandidateScan(candidates, () -> groups.apply(security, work));
    }

    private static boolean iceberg(CompactionStageCodec.Work work) {
        return ConnectorFormat.ICEBERG.connectorId().equals(work.catalog().getConnectorProvider());
    }

    // No role loader, Worker grant, or previous placement is retained. Rejecting every Worker at the
    // original policy never opens the format role. A subsequent winner check always resolves a fresh group.
    private static final class CandidateScan implements Function<WorkerInfo, Optional<StageResourceGrant>> {
        private final Function<WorkerInfo, Optional<StageResourceGrant>> candidates;
        private final Supplier<Group> resolve;
        private Group group;

        private CandidateScan(Function<WorkerInfo, Optional<StageResourceGrant>> candidates, Supplier<Group> resolve) {
            this.candidates = candidates;
            this.resolve = resolve;
        }

        @Override public Optional<StageResourceGrant> apply(WorkerInfo worker) {
            var existing = candidates.apply(worker);
            if (existing.isEmpty() || worker.workerExecutionIdentity() == null) return Optional.empty();
            if (group == null) group = resolve.get();
            return group.qualify(worker, existing.orElseThrow());
        }
    }
}
