package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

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
                if (!originalMow(work)) return original.grant(worker, security, work);
                return eligible(worker, security, work) ? coverReads(work, original.grant(worker, security, work))
                        : Optional.empty();
            }

            @Override public Function<WorkerInfo, Optional<StageResourceGrant>>
                    forPlacement(SecurityContext security, CompactionStageCodec.Work work) {
                var candidates = original.forPlacement(security, work);
                if (!originalMow(work)) return candidates;
                return worker -> eligible(worker, security, work) ? coverReads(work, candidates.apply(worker))
                        : Optional.empty();
            }
        };
    }

    private static boolean originalMow(CompactionStageCodec.Work work) {
        return ConnectorFormat.PAIMON.connectorId().equals(work.catalog().getConnectorProvider())
                && PaimonMowCompactionReference.fromOriginalGroup(work.attempt().group()).isPresent();
    }

    private static Optional<StageResourceGrant> coverReads(CompactionStageCodec.Work work,
            Optional<StageResourceGrant> original) {
        // Skip only a budget the actual Worker would already reject. Its preflight still owns admission.
        return original.filter(grant -> PaimonMowCompactionReference.metadataReadBytes(
                work.attempt(), grant.getObjectStoreReadBytes()) > 0);
    }

    private boolean eligible(WorkerInfo worker, SecurityContext security, CompactionStageCodec.Work work) {
        if (worker.workerExecutionIdentity() == null) return false;
        var peer = new PaimonMowCompactionQualification.Peer(worker.workerId(), worker.workerExecutionIdentity());
        return qualified.stream().anyMatch(role -> role.matchesCatalog(work.catalog())
                && role.tenant().equals(security.getTenantId()) && role.workers().contains(peer));
    }
}
