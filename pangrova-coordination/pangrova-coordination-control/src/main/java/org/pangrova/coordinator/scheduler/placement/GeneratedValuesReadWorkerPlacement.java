package org.pangrova.coordinator.scheduler.placement;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.NativeGeneratedValuesReadTaskContract;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.OperatorBinding;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/** Matches only independently enrolled exact remote generated overlay readers at both original dispatchers. */
public final class GeneratedValuesReadWorkerPlacement {
    private final ConcurrentHashMap<String, Enrollment> tenants = new ConcurrentHashMap<>();

    @FunctionalInterface
    public interface AuthorityResolver {
        ArtifactStorageAuthority resolve(String artifactId, String generation);
    }

    public record Enrollment(String tenant, String workerId, WorkerExecutionIdentity identity,
            String inventorySha256, long maximumBytes, AuthorityResolver resolver) {
        public Enrollment {
            if (tenant == null || tenant.isBlank() || workerId == null || workerId.isBlank() || maximumBytes <= 0
                    || maximumBytes > 2L * 1024 * 1024 * 1024) {
                throw new IllegalArgumentException("Generated reads need an exact registered Worker and bounded bytes");
            }
            Objects.requireNonNull(identity);
            Objects.requireNonNull(resolver);
            Sha256Digests.requireSha256(inventorySha256, "registered Native inventory");
        }

        /** Unsigned planning pointer may only reference this independently enrolled original remote writer scope. */
        public void requireDurableTemplate(String requestedTenant, ArtifactBinding artifact) {
            if (!tenant.equals(requestedTenant) || !artifact.hasOriginalGeneratedValuesStorage()
                    || artifact.hasOriginalIndexStorage() || artifact.getSplitObjectsCount() != 0
                    || artifact.hasBindingChecksum() || !"GENERATED_COLUMN_VALUES".equals(artifact.getArtifactType())
                    || !artifact.getFormat().equals(org.pangrova.protocol.capability.BuiltInCapabilityCatalog
                            .generatedValuesArtifactFormat())
                    || !artifact.getRowLocator().equals(org.pangrova.protocol.capability.BuiltInCapabilityCatalog
                            .physicalRowLocatorContract())
                    || !artifact.getOriginalGeneratedValuesStorage().equals(
                            resolver.resolve(artifact.getArtifactId(), artifact.getGeneration()))) {
                throw new IllegalArgumentException("Durable generated input differs from its independent reader scope");
            }
        }

        /** Preflight only; actual partition extent, receipt and task role are revalidated by both dispatchers. */
        public boolean supportsDurableTemplate(String requestedTenant, ArtifactBinding artifact, WorkerInfo worker) {
            if (!matchesWorker(requestedTenant, worker)) return false;
            try {
                requireDurableTemplate(requestedTenant, artifact);
                return true;
            } catch (IllegalArgumentException rejected) {
                return false;
            }
        }

        private boolean matchesWorker(String requestedTenant, WorkerInfo worker) {
            return worker != null && tenant.equals(requestedTenant) && workerId.equals(worker.workerId())
                    && identity.equals(worker.workerExecutionIdentity()) && worker.copyTaskTlsPort() > 0
                    && Sha256Digests.matchesSha256(worker.capabilityInventory().toByteArray(), inventorySha256);
        }

        /** Every already-inflated original remote overlay must fit the separate role, no source provider borrowing. */
        public boolean supports(String requestedTenant, List<OperatorBinding> operators, WorkerInfo worker) {
            if (!matchesWorker(requestedTenant, worker)) {
                return false;
            }
            try {
                var budget = new NativeGeneratedValuesReadTaskContract.TaskReadBudget();
                return operators.stream().filter(GeneratedValuesReadWorkerPlacement::requiresRole)
                        .allMatch(operator -> qualified(operator, budget));
            } catch (IllegalArgumentException | ArithmeticException rejected) {
                return false;
            }
        }

        private boolean qualified(OperatorBinding operator,
                NativeGeneratedValuesReadTaskContract.TaskReadBudget budget) {
            if (operator.hasModel() || operator.hasOutputArtifact() || operator.getArtifactsCount() != 1
                    || operator.getResources().getObjectStoreWriteBytes() != 0
                    || (!operator.getCapability().equals(org.pangrova.protocol.capability.BuiltInCapabilityCatalog
                            .generatedValuesOverlayPlanRef())
                        && !operator.getCapability().equals(org.pangrova.protocol.capability.BuiltInCapabilityCatalog
                            .generatedValuesBackgroundOverlayPlanRef()))) {
                return false;
            }
            var artifact = operator.getArtifacts(0);
            var authority = resolver.resolve(artifact.getArtifactId(), artifact.getGeneration());
            var extent = budget.add(artifact, authority, maximumBytes);
            return extent.bytes() > 0 && extent.bytes() <= maximumBytes
                    && extent.bytes() == operator.getResources().getObjectStoreReadBytes()
                    && extent.rows() == operator.getResources().getFillKeys();
        }
    }

    public static boolean requiresRole(OperatorBinding operator) {
        return operator.getArtifactsList().stream().anyMatch(ArtifactBinding::hasOriginalGeneratedValuesStorage);
    }

    public void install(Enrollment enrollment) {
        if (tenants.putIfAbsent(enrollment.tenant(), enrollment) != null) {
            throw new IllegalStateException("Generated remote reader already installed");
        }
    }

    /** Existing ordinary and durable candidate filter; a missing separate enrolled reader fails closed. */
    public boolean matches(String tenant, List<OperatorBinding> bindings, WorkerInfo worker) {
        if (bindings.stream().noneMatch(GeneratedValuesReadWorkerPlacement::requiresRole)) return true;
        var enrollment = tenants.get(tenant);
        return enrollment != null && enrollment.supports(tenant, bindings, worker);
    }
}
