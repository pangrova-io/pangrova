package org.pangrova.coordinator.scheduler.placement;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/** Qualified generated values only, using the original generation dispatcher's live Worker match. */
public final class GeneratedValuesWorkerPlacement {
    private final ConcurrentHashMap<String, Enrollment> tenants = new ConcurrentHashMap<>();

    @FunctionalInterface
    public interface AuthorityResolver {
        ArtifactStorageAuthority resolve(String artifactId, String generation);
    }

    public record Enrollment(String tenant, String workerId, WorkerExecutionIdentity identity,
            String inventorySha256, long writeBytes, AuthorityResolver resolver) {
        public Enrollment {
            if (tenant == null || tenant.isBlank() || workerId == null || workerId.isBlank() || writeBytes <= 0
                    || writeBytes > 2 * ArtifactStorageAuthorityContract.MAX_VERSIONED_OBJECT_BYTES) {
                throw new IllegalArgumentException("Generated output requires a bounded enrolled exact Worker");
            }
            Objects.requireNonNull(identity);
            Objects.requireNonNull(resolver);
            Sha256Digests.requireSha256(inventorySha256, "registered Native inventory");
        }

        /** Exact current Worker process and inventory, not a generic capability advertisement. */
        public boolean matchesCandidate(String originalTenant, WorkerInfo worker) {
            return worker != null && tenant.equals(originalTenant) && workerId.equals(worker.workerId())
                    && identity.equals(worker.workerExecutionIdentity()) && worker.copyTaskTlsPort() > 0
                    && Sha256Digests.matchesSha256(worker.capabilityInventory().toByteArray(), inventorySha256);
        }

        /** Trusted signed geometry is independently rebuilt for every original generated artifact. */
        public ArtifactStorageAuthority requireAuthority(String originalTenant, ArtifactWriteBinding output) {
            if (!tenant.equals(originalTenant)) throw mismatch();
            var expected = resolver.resolve(output.getArtifactId(), output.getGeneration());
            if (!expected.getRootUri().equals(output.getStagingUri())
                    || ArtifactStorageAuthorityContract.qualifiedVersionProvider(expected).isEmpty()) {
                throw mismatch();
            }
            return expected;
        }
    }

    /** Install once before original durable dispatch, separately from any index role. */
    public void install(Enrollment enrollment) {
        if (tenants.putIfAbsent(enrollment.tenant(), enrollment) != null) {
            throw new IllegalStateException("Generated output Worker is already installed");
        }
    }

    /** Enforce exact original remote output authority and byte grant before selecting any live Worker. */
    public boolean matches(String tenant, TaskRequest task, WorkerInfo candidate) {
        if (task.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_BUILD) return true;
        var outputs = task.getOperatorBindingsList().stream().filter(binding -> binding.hasOutputArtifact()
                && "GENERATED_COLUMN_VALUES".equals(binding.getOutputArtifact().getArtifactType())).toList();
        if (outputs.isEmpty()) return true;
        if (outputs.size() != 1 || !tenant.equals(task.getSecurity().getTenantId())) return false;
        var binding = outputs.get(0);
        var output = binding.getOutputArtifact();
        if (!GeneratedValueOutputStorageContract.requiresVersionedOutput(output)) {
            return !GeneratedValueOutputStorageContract.requiresVersionedStorageLocation(output.getStagingUri())
                    && binding.getResources().getObjectStoreWriteBytes() > 0;
        }
        var enrolled = tenants.get(tenant);
        if (enrolled == null || !enrolled.matchesCandidate(tenant, candidate)) return false;
        try {
            return enrolled.requireAuthority(tenant, output).equals(output.getStorageAuthority())
                    && enrolled.writeBytes() == binding.getResources().getObjectStoreWriteBytes()
                    && enrolled.writeBytes() == task.getResourceGrant().getObjectStoreWriteBytes();
        } catch (IllegalArgumentException rejected) {
            return false;
        }
    }

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException("Generated output differs from its independently qualified original root");
    }
}
