package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import java.util.function.Function;

import java.util.List;
import java.util.Optional;

/** A restrictive projection of one existing qualified Worker grant, never a second grant or dispatcher. */
final class PaimonMowPlacement {
    private final List<PaimonMowCompactionQualification> qualified;

    PaimonMowPlacement(List<PaimonMowCompactionQualification> qualified) {
        this.qualified = List.copyOf(qualified);
        var keys = new java.util.HashSet<java.util.List<Object>>();
        for (var entry : qualified) {
            if (!keys.add(java.util.List.of(entry.catalog(), entry.tenant()))) {
                throw new IllegalArgumentException("Repeated exact qualified Paimon MOW deployment");
            }
        }
    }

    PaimonCompactionAuthority.MowQualification catalogPolicy() {
        return (declaration, tenant) -> qualified.stream().anyMatch(role -> role.matches(declaration, tenant));
    }

    WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants(
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy original) {
        return new WorkerCompactionAdmissionSelector.QualifiedGrantPolicy() {
            @Override public Optional<StageResourceGrant> grant(WorkerInfo worker,
                    SecurityContext security, CompactionStageCodec.Work work) {
                return eligible(worker, security, work) ? original.grant(worker, security, work) : Optional.empty();
            }

            @Override public Function<WorkerInfo, Optional<StageResourceGrant>>
                    forPlacement(SecurityContext security, CompactionStageCodec.Work work) {
                var candidates = original.forPlacement(security, work);
                return worker -> eligible(worker, security, work) ? candidates.apply(worker) : Optional.empty();
            }
        };
    }

    private boolean eligible(WorkerInfo worker,
            SecurityContext security, CompactionStageCodec.Work work) {
        if (!"paimon".equals(work.catalog().getConnectorProvider())
                || PaimonMowCompactionReference.fromOriginalGroup(work.attempt().group()).isEmpty()) {
            return true;
        }
        if (worker.workerExecutionIdentity() == null) return false;
        var peer = new PaimonMowCompactionQualification.Peer(worker.workerId(), worker.workerExecutionIdentity());
        return qualified.stream().anyMatch(role -> role.catalog().equals(work.catalog())
                && role.tenant().equals(security.getTenantId()) && role.workers().contains(peer));
    }
}
