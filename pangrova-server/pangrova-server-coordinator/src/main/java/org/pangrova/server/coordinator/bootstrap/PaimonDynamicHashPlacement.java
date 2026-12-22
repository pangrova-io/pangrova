package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonDynamicHashCompactionReference;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** Restricts the original admitted grant to the independently installed dynamic Paimon Workers. */
final class PaimonDynamicHashPlacement {
    private final List<PaimonDynamicHashCompactionQualification> qualified;

    PaimonDynamicHashPlacement(List<PaimonDynamicHashCompactionQualification> qualified) {
        this.qualified = List.copyOf(qualified);
        var originalRoots = new HashSet<>();
        for (var role : qualified) {
            if (!originalRoots.add(role.root())) {
                throw new IllegalArgumentException("Repeated exact dynamic Paimon original");
            }
        }
    }

    PaimonCompactionAuthority.DynamicHashQualification catalogPolicy() {
        return (declaration, publication) -> qualified.stream()
                .anyMatch(role -> role.matches(declaration, publication));
    }

    WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants(
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy original) {
        return new WorkerCompactionAdmissionSelector.QualifiedGrantPolicy() {
            @Override public Optional<StageResourceGrant> grant(WorkerInfo worker,
                    SecurityContext security, CompactionStageCodec.Work work) {
                if (!isDynamic(work)) return original.grant(worker, security, work);
                return eligible(worker, security, work) ? budget(work, original.grant(worker, security, work))
                        : Optional.empty();
            }

            @Override public Function<WorkerInfo, Optional<StageResourceGrant>> forPlacement(
                    SecurityContext security, CompactionStageCodec.Work work) {
                var candidates = original.forPlacement(security, work);
                if (!isDynamic(work)) return candidates;
                return worker -> eligible(worker, security, work)
                        ? budget(work, candidates.apply(worker)) : Optional.empty();
            }
        };
    }

    private static Optional<StageResourceGrant> budget(CompactionStageCodec.Work original,
            Optional<StageResourceGrant> grant) {
        return grant.filter(value -> PaimonDynamicHashCompactionReference.metadataReadBytes(
                original.attempt(), value.getObjectStoreReadBytes()) > 0);
    }

    private static boolean isDynamic(CompactionStageCodec.Work work) {
        return ConnectorFormat.PAIMON.connectorId().equals(work.catalog().getConnectorProvider())
                && PaimonDynamicHashCompactionReference.recognizes(work.attempt().group().inputReference());
    }

    private boolean eligible(WorkerInfo worker, SecurityContext security, CompactionStageCodec.Work work) {
        if (worker.workerExecutionIdentity() == null) return false;
        var peer = new PaimonDynamicHashCompactionQualification.Peer(
                worker.workerId(), worker.workerExecutionIdentity());
        return qualified.stream().anyMatch(role -> role.matchesPlacement(work.catalog(), security.getTenantId(),
                work.attempt().plan()) && role.workers().contains(peer));
    }
}
