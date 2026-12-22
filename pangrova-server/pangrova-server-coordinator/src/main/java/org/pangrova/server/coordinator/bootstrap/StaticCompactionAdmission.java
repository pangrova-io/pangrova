package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionStageReadBudget;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.scheduler.api.enums.HealthState;

import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiPredicate;

/** Operator-qualified finite resource policy for this format deployment, not a capability fallback. */
final class StaticCompactionAdmission {
    private final ConnectorFormat format;
    private final WorkerCompactionRunHost.Limits limits;
    private final Set<QualifiedCatalog> catalogs;
    private final Map<PeerKey, PeerResources> peers;

    StaticCompactionAdmission(ConnectorFormat format, WorkerCompactionRunHost.Limits limits,
            List<CatalogScope> catalogs, List<PeerResources> workers) {
        this.format = Objects.requireNonNull(format);
        this.limits = Objects.requireNonNull(limits);
        this.catalogs = catalogs.stream().map(scope -> new QualifiedCatalog(scope.binding(format), scope.tenant()))
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        if (catalogs.isEmpty() || workers.isEmpty() || this.catalogs.size() != catalogs.size()) {
            throw new IllegalArgumentException("Compaction requires unique qualified catalogs and Workers");
        }
        var installed = new HashMap<PeerKey, PeerResources>();
        for (var worker : workers) {
            if (installed.putIfAbsent(worker.key(), worker) != null) {
                throw new IllegalArgumentException("Duplicate qualified Worker incarnation");
            }
            worker.requireBudget(limits.budget());
        }
        this.peers = Map.copyOf(installed);
        var workerTenants = workers.stream().flatMap(worker -> worker.tenants().stream())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        for (CatalogScope catalog : catalogs) {
            if (!workerTenants.contains(catalog.tenant())) {
                throw new IllegalArgumentException("A qualified catalog requires a provisioned Worker tenant");
            }
        }
    }

    Optional<WorkerCompactionRunHost.Limits> qualify(WorkerCompactionRunHost.Target target) {
        return target.qualifiesCatalog(this::permits)
                && format.formatName().equals(target.physical().format()) ? Optional.of(limits) : Optional.empty();
    }

    boolean permitsPeer(PeerKey key, String tenant) {
        var worker = peers.get(key);
        return worker != null && worker.tenants().contains(tenant);
    }

    Optional<StageResourceGrant> grant(WorkerInfo worker, SecurityContext security, CompactionStageCodec.Work work) {
        if (worker.workerExecutionIdentity() == null) return Optional.empty();
        return grant(new PeerKey(worker.workerId(), worker.workerExecutionIdentity()), worker.healthState(),
                worker.availableMemoryBytes(), security.getTenantId(), work);
    }

    Optional<StageResourceGrant> grant(PeerKey key, HealthState state, long availableMemory,
            String tenant, CompactionStageCodec.Work work) {
        var worker = peers.get(key);
        var attempt = work.attempt();
        if (worker == null || state != HealthState.ACTIVE || availableMemory < worker.heapBytes()
                || !worker.tenants().contains(tenant) || !permits(work.catalog(), tenant)
                || !format.formatName().equals(attempt.plan().table().format())
                || !limits.budget().equals(attempt.plan().budget())
                || !new CompactionStageReadBudget(0).coveredBy(attempt, worker.readBytes())) return Optional.empty();
        // The actual Worker still runs its exact format/resource preflight before original
        // durable issuance. This is only the finite, provisioned per-operation envelope.
        return Optional.of(StageResourceGrant.newBuilder().setCpuSlots(worker.cpuSlots())
                .setJvmHeapBytes(worker.heapBytes()).setSpillBytes(worker.spoolBytes())
                .setObjectStoreReadBytes(worker.readBytes()).setObjectStoreWriteBytes(worker.writeBytes()).build());
    }

    /** A separately qualified subset; ordinary stage admission never implies successor publication. */
    Optional<BiPredicate<CatalogExecutionBinding, String>> qualifiedSubset(List<CatalogScope> selected) {
        if (selected.isEmpty()) return Optional.empty();
        if (selected.size() > catalogs.size()) {
            throw new IllegalArgumentException("Prepared recovery exceeds the qualified catalog scope");
        }
        var qualified = selected.stream().map(scope -> new QualifiedCatalog(scope.binding(format), scope.tenant()))
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        if (qualified.size() != selected.size() || !catalogs.containsAll(qualified)) {
            throw new IllegalArgumentException("Prepared recovery requires unique, exact qualified catalog scopes");
        }
        return Optional.of((binding, tenant) -> qualified.contains(new QualifiedCatalog(binding, tenant)));
    }

    private boolean permits(CatalogExecutionBinding binding, String tenant) {
        return catalogs.contains(new QualifiedCatalog(binding, tenant));
    }

    private record QualifiedCatalog(CatalogExecutionBinding binding, String tenant) {}

    record CatalogScope(String name, String incarnation, long revision, String configurationSha256, String tenant) {
        CatalogScope {
            requireText(name);
            requireText(tenant);
            requireText(incarnation);
            if (!java.util.UUID.fromString(incarnation).toString().equals(incarnation) || revision <= 0) {
                throw new IllegalArgumentException("Catalog qualification requires an exact immutable deployment");
            }
            Sha256Digests.requireSha256(configurationSha256, "catalog configuration");
        }

        CatalogExecutionBinding binding(ConnectorFormat format) {
            return CatalogExecutionBinding.newBuilder().setCatalogName(name).setConnectorProvider(format.connectorId())
                    .setCatalogIncarnationId(incarnation).setCatalogRevision(revision)
                    .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(configurationSha256)))).build();
        }
    }

    record PeerKey(String workerId, WorkerExecutionIdentity identity) {
        PeerKey {
            requireText(workerId);
            Objects.requireNonNull(identity);
        }
    }

    record PeerResources(String workerId, String admissionDomainId, String incarnationId, String credentialFile,
            Set<String> tenants, int cpuSlots, long heapBytes, long spoolBytes, long readBytes, long writeBytes) {
        PeerResources {
            new PeerKey(workerId, new WorkerExecutionIdentity(admissionDomainId, incarnationId));
            requireText(credentialFile);
            tenants = Set.copyOf(tenants);
            tenants.forEach(StaticCompactionAdmission::requireText);
            if (tenants.isEmpty() || cpuSlots <= 0 || !bounded(heapBytes) || !bounded(spoolBytes)
                    || !bounded(readBytes) || !bounded(writeBytes)) {
                throw new IllegalArgumentException("Qualified Worker requires finite positive stage resources");
            }
        }

        PeerKey key() {
            return new PeerKey(workerId, new WorkerExecutionIdentity(admissionDomainId, incarnationId));
        }

        void requireBudget(CompactionPlan.Budget budget) {
            if (budget.maxWorkingSetBytesPerGroup() > heapBytes || budget.maxInputBytesPerGroup() > readBytes
                    || budget.maxOutputBytesPerGroup() > spoolBytes
                    || budget.maxOutputBytesPerGroup() > writeBytes) {
                throw new IllegalArgumentException(
                        "Qualified Worker stage envelope does not cover the admitted budget");
            }
        }

        private static boolean bounded(long value) { return value > 0 && value < Long.MAX_VALUE; }
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank() || !value.equals(value.strip())) {
            throw new IllegalArgumentException("Qualified deployment identity is required");
        }
    }
}
