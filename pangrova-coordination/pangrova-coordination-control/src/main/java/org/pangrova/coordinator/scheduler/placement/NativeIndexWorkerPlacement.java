package org.pangrova.coordinator.scheduler.placement;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Filters existing scheduler candidates to the trusted, independently enrolled index worker incarnations. */
public final class NativeIndexWorkerPlacement {
    private final ConcurrentHashMap<String, Set<Enrollment>> tenants = new ConcurrentHashMap<>();

    public record Enrollment(String workerId, WorkerExecutionIdentity executionIdentity, String inventorySha256) {
        public Enrollment {
            if (workerId == null || workerId.isBlank()) {
                throw new IllegalArgumentException("Missing enrolled Worker id");
            }
            Objects.requireNonNull(executionIdentity);
            Sha256Digests.requireSha256(inventorySha256, "enrolled Native inventory");
        }

        boolean matches(WorkerInfo worker) {
            return workerId.equals(worker.workerId()) && executionIdentity.equals(worker.workerExecutionIdentity())
                    && worker.copyTaskTlsPort() > 0 && Sha256Digests.matchesSha256(
                            worker.capabilityInventory().toByteArray(), inventorySha256);
        }
    }

    /** Install one exact roster for this tenant before durable dispatch starts. */
    public void install(String tenant, Set<Enrollment> enrolled) {
        Set<Enrollment> frozen = Set.copyOf(enrolled);
        if (tenant == null || tenant.isBlank() || frozen.isEmpty()) {
            throw new IllegalArgumentException("Native index placement requires an independently enrolled Worker set");
        }
        if (tenants.putIfAbsent(tenant, frozen) != null) {
            throw new IllegalStateException("Native index Worker set is already installed");
        }
    }

    /** Match only a current registered Writer for an exact Native index build. */
    public boolean matches(String tenant, TaskRequest task, WorkerInfo candidate) {
        if (task.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_BUILD) return true;
        var indexOutputs = task.getOperatorBindingsList().stream().filter(binding -> binding.hasOutputArtifact()
                && (GenerationOutputTypeIds.VECTOR_INDEX.equals(binding.getOutputArtifact().getArtifactType())
                || GenerationOutputTypeIds.TEXT_INDEX.equals(binding.getOutputArtifact().getArtifactType()))).toList();
        if (indexOutputs.isEmpty()) return true;
        if (indexOutputs.size() != 1 || !task.getSecurity().getTenantId().equals(tenant)) return false;
        var output = indexOutputs.get(0).getOutputArtifact();
        if (!output.hasStorageAuthority() || !output.getStagingUri().equals(output.getStorageAuthority().getRootUri())
                || !validExactStorage(output.getStorageAuthority())) {
            return false;
        }
        return tenants.getOrDefault(tenant, Set.of()).stream().anyMatch(proof -> proof.matches(candidate));
    }

    private static boolean validExactStorage(org.pangrova.protocol.v2.ArtifactStorageAuthority authority) {
        try {
            return authority.getExactRevisionScopeSha256().size() == 32
                    && ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority).isPresent();
        } catch (IllegalArgumentException rejected) {
            return false;
        }
    }
}
