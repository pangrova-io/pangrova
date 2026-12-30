package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Explicit, already qualified deployment supplied by a trusted embedding owner.
 * Neither catalog discovery nor a configuration flag grants Worker compaction authority.
 * The owner must install its independently authenticated stage channel and provide the
 * exact deployment/resource qualification used by the existing scheduler.
 */
@Internal
public record CoordinatorCompactionDeployment(WorkerCompactionRunHost.Policy policy,
        WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants, int maxActiveRuns,
        Duration leaseTtl, StageControlFactory stageControl, Optional<PreparedRecoveryPolicy> preparedRecovery,
        java.util.List<IcebergCompactionQualification> ordinaryIceberg,
        java.util.List<PaimonMowCompactionQualification> paimonMow,
        Optional<LanceRecordedPlanningRuns> lancePlanning,
        java.util.List<PaimonDynamicHashCompactionQualification> paimonDynamicHash,
        java.util.List<PaimonLookupMorCompactionQualification> paimonLookupMor) {

    public CoordinatorCompactionDeployment(WorkerCompactionRunHost.Policy policy,
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants, int maxActiveRuns, Duration leaseTtl,
            StageControlFactory stageControl, Optional<PreparedRecoveryPolicy> recovery,
            java.util.List<IcebergCompactionQualification> ordinaryIceberg,
            java.util.List<PaimonMowCompactionQualification> paimonMow,
            Optional<LanceRecordedPlanningRuns> lancePlanning,
            java.util.List<PaimonDynamicHashCompactionQualification> paimonDynamicHash) {
        this(policy, grants, maxActiveRuns, leaseTtl, stageControl, recovery, ordinaryIceberg, paimonMow,
                lancePlanning, paimonDynamicHash, java.util.List.of());
    }

    public CoordinatorCompactionDeployment(WorkerCompactionRunHost.Policy policy,
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants, int maxActiveRuns, Duration leaseTtl,
            StageControlFactory stageControl, Optional<PreparedRecoveryPolicy> recovery,
            java.util.List<IcebergCompactionQualification> ordinaryIceberg,
            java.util.List<PaimonMowCompactionQualification> paimonMow,
            Optional<LanceRecordedPlanningRuns> lancePlanning) {
        this(policy, grants, maxActiveRuns, leaseTtl, stageControl, recovery, ordinaryIceberg, paimonMow,
                lancePlanning, java.util.List.of());
    }

    public CoordinatorCompactionDeployment(WorkerCompactionRunHost.Policy policy,
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants, int maxActiveRuns, Duration leaseTtl,
            StageControlFactory stageControl, Optional<PreparedRecoveryPolicy> recovery,
            java.util.List<IcebergCompactionQualification> ordinaryIceberg,
            java.util.List<PaimonMowCompactionQualification> paimonMow) {
        this(policy, grants, maxActiveRuns, leaseTtl, stageControl, recovery, ordinaryIceberg, paimonMow,
                Optional.empty());
    }

    public CoordinatorCompactionDeployment(WorkerCompactionRunHost.Policy policy,
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants, int maxActiveRuns, Duration leaseTtl,
            StageControlFactory stageControl, Optional<PreparedRecoveryPolicy> recovery,
            java.util.List<IcebergCompactionQualification> ordinaryIceberg) {
        this(policy, grants, maxActiveRuns, leaseTtl, stageControl, recovery, ordinaryIceberg, java.util.List.of());
    }

    public CoordinatorCompactionDeployment(WorkerCompactionRunHost.Policy policy,
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants, int maxActiveRuns, Duration leaseTtl,
            StageControlFactory stageControl, Optional<PreparedRecoveryPolicy> recovery) {
        this(policy, grants, maxActiveRuns, leaseTtl, stageControl, recovery, java.util.List.of());
    }

    public CoordinatorCompactionDeployment(WorkerCompactionRunHost.Policy policy,
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants, int maxActiveRuns,
            Duration leaseTtl, StageControlFactory stageControl) {
        this(policy, grants, maxActiveRuns, leaseTtl, stageControl, Optional.empty());
    }

    public CoordinatorCompactionDeployment {
        ordinaryIceberg = java.util.List.copyOf(ordinaryIceberg);
        paimonMow = java.util.List.copyOf(paimonMow);
        paimonDynamicHash = java.util.List.copyOf(paimonDynamicHash);
        paimonLookupMor = java.util.List.copyOf(paimonLookupMor);
        var roots = new java.util.HashSet<org.pangrova.protocol.catalog.PaimonRetainedPublication.Root>();
        paimonDynamicHash.forEach(role -> roots.add(role.root()));
        for (var role : paimonLookupMor) {
            if (!roots.add(role.root())) throw new IllegalArgumentException("Paimon original has overlapping roles");
        }
        Objects.requireNonNull(policy, "deployment qualification");
        Objects.requireNonNull(grants, "qualified Worker grants");
        Objects.requireNonNull(leaseTtl, "maintenance lease ttl");
        Objects.requireNonNull(stageControl, "qualified stage control");
        Objects.requireNonNull(preparedRecovery, "prepared publication recovery qualification");
        Objects.requireNonNull(lancePlanning, "independently qualified Lance recorded planning role");
        if (maxActiveRuns <= 0 || leaseTtl.isNegative() || leaseTtl.isZero()) {
            throw new IllegalArgumentException("Qualified compaction requires bounded run ownership");
        }
    }

    CoordinatorCompactionDeployment withPaimonDynamicHash(
            java.util.List<PaimonDynamicHashCompactionQualification> dynamic) {
        return new CoordinatorCompactionDeployment(policy, grants, maxActiveRuns, leaseTtl, stageControl,
                preparedRecovery, ordinaryIceberg, paimonMow, lancePlanning, dynamic, paimonLookupMor);
    }

    CoordinatorCompactionDeployment withPaimonLookupMor(
            java.util.List<PaimonLookupMorCompactionQualification> lookup) {
        return new CoordinatorCompactionDeployment(policy, grants, maxActiveRuns, leaseTtl, stageControl,
                preparedRecovery, ordinaryIceberg, paimonMow, lancePlanning, paimonDynamicHash, lookup);
    }

    /**
     * Explicit independent qualification of a fully prepared successor publication.
     * No Worker stage qualification or static provider implicitly enables recovery.
     */
    @FunctionalInterface
    public interface PreparedRecoveryPolicy {
        boolean qualifies(org.pangrova.protocol.v2.CatalogExecutionBinding catalog, String tenant);

        /** A separate signed scope for FAILED retirement; this grants no SDK metadata replay or publication. */
        default boolean qualifiesUnsubmittedRetirement(org.pangrova.protocol.v2.CatalogExecutionBinding catalog, String tenant) {
            return false;
        }

        /** Independent same-release proof for actual metadata-only re-preparation, never implied by sealed CAS. */
        default boolean qualifiesMetadataPreparation(org.pangrova.protocol.v2.CatalogExecutionBinding catalog,
                String tenant) {
            return false;
        }
    }

    /**
     * Starts the supplied deployment's independent, authenticated Worker control transport.
     * Each selected format borrows its own role from the existing host; the same listener
     * can serve independent qualified roles without sharing catalog or publication authority.
     * Startup must be atomic: a factory failure must close any partially opened resources.
     */
    @FunctionalInterface
    public interface StageControlFactory {
        StageControlLifetime start(CoordinatorStageServices roles);
    }

    /** Actual stage transport lifetime: close seals admission and joins every admitted call. */
    @FunctionalInterface
    public interface StageControlLifetime extends AutoCloseable {
        @Override
        void close();
    }
}
