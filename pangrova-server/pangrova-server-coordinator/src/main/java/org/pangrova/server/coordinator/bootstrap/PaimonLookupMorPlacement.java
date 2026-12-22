package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.query.statement.WorkerCompactionAdmissionSelector;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** Restricts the original admitted grant to the independently installed LOOKUP Paimon Workers. */
final class PaimonLookupMorPlacement {
    private final List<PaimonLookupMorCompactionQualification> qualified;

    PaimonLookupMorPlacement(List<PaimonLookupMorCompactionQualification> qualified) {
        this.qualified = List.copyOf(qualified);
        var originalRoots = new HashSet<>();
        for (var role : qualified) {
            if (!originalRoots.add(role.root())) {
                throw new IllegalArgumentException("Repeated exact LOOKUP Paimon original");
            }
        }
    }

    PaimonCompactionAuthority.LookupMorQualification catalogPolicy() {
        return (declaration, publication) -> qualified.stream()
                .anyMatch(role -> role.matches(declaration, publication));
    }

    WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants(
            WorkerCompactionAdmissionSelector.QualifiedGrantPolicy original) {
        return new WorkerCompactionAdmissionSelector.QualifiedGrantPolicy() {
            @Override public Optional<StageResourceGrant> grant(WorkerInfo worker,
                    SecurityContext security, CompactionStageCodec.Work work) {
                if (!isLookup(work)) return original.grant(worker, security, work);
                return eligible(worker, security, work) ? budget(work, original.grant(worker, security, work))
                        : Optional.empty();
            }

            @Override public Function<WorkerInfo, Optional<StageResourceGrant>> forPlacement(
                    SecurityContext security, CompactionStageCodec.Work work) {
                var candidates = original.forPlacement(security, work);
                if (!isLookup(work)) return candidates;
                return worker -> eligible(worker, security, work)
                        ? budget(work, candidates.apply(worker)) : Optional.empty();
            }
        };
    }

    private static Optional<StageResourceGrant> budget(CompactionStageCodec.Work original,
            Optional<StageResourceGrant> grant) {
        return grant.filter(value -> PaimonLookupMorCompactionReference.metadataReadBytes(
                original.attempt(), value.getObjectStoreReadBytes()) > 0);
    }

    private static boolean isLookup(CompactionStageCodec.Work work) {
        return ConnectorFormat.PAIMON.connectorId().equals(work.catalog().getConnectorProvider())
                && PaimonLookupMorCompactionReference.fromOriginalGroup(work.attempt().group()).isPresent();
    }

    private boolean eligible(WorkerInfo worker, SecurityContext security, CompactionStageCodec.Work work) {
        if (worker.workerExecutionIdentity() == null) return false;
        var peer = new PaimonLookupMorCompactionQualification.Peer(
                worker.workerId(), worker.workerExecutionIdentity());
        return qualified.stream().anyMatch(role -> role.matchesPlacement(work.catalog(), security.getTenantId(),
                work.attempt().plan()) && role.root().schema().equals(work.schemaName())
                && role.root().table().equals(work.tableName())
                && role.workers().contains(peer));
    }
}
