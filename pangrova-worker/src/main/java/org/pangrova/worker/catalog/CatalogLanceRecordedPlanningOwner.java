package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanObservation;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.worker.http.endpoint.LanceRecordedPlanningResource;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.task.admission.WorkerAdmissionFences;

import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.Objects;

/** Executes only a previously admitted read-only Native planning task and joins its Worker-owned scope. */
@Internal
public final class CatalogLanceRecordedPlanningOwner implements LanceRecordedPlanningResource.Owner {
    /** Authenticates the Coordinator and retrieves only the original admitted Worker planning task. */
    @FunctionalInterface
    public interface OriginalResolver {
        Issued requireOriginal(X509Certificate coordinator, LanceRecordedPlanningCommand locator) throws IOException;
    }

    /** Existing authenticated scope and live registration callback; no permission is inferred from wire fields. */
    public record Issued(CompactionPlanningRequest request, LanceCompactionAuthority.StageSource retained,
            LanceOrdinaryRewriteGroup.Profile profile, TaskAdmissionSealRequest seal,
            Runnable requireLiveRegistration) {
        public Issued {
            Objects.requireNonNull(request);
            Objects.requireNonNull(retained);
            Objects.requireNonNull(profile);
            Objects.requireNonNull(seal);
            var attempt = seal.getAttempt();
            Objects.requireNonNull(requireLiveRegistration);
            if (!request.run().runId().toString().equals(attempt.getQueryOrJobId())
                    || !attempt.hasExecutionOwner() || !attempt.hasWorkerExecutionIdentity()) {
                throw new IllegalArgumentException("Recorded Lance planner lacks the original admitted Worker task");
            }
        }
    }

    private final CatalogLancePlanningResources catalog;
    private final NodeMemoryPool memory;
    private final MemoryArbitrator arbitrator;
    private final WorkerAdmissionFences.CurrentOwner current;
    private final OriginalResolver resolver;

    CatalogLanceRecordedPlanningOwner(CatalogLancePlanningResources catalog, NodeMemoryPool memory,
            MemoryArbitrator arbitrator, WorkerAdmissionFences.CurrentOwner current, OriginalResolver resolver) {
        this.catalog = Objects.requireNonNull(catalog);
        this.memory = Objects.requireNonNull(memory);
        this.arbitrator = Objects.requireNonNull(arbitrator);
        this.current = Objects.requireNonNull(current);
        this.resolver = Objects.requireNonNull(resolver);
    }

    @Override
    public LanceRecordedPlanObservation prepare(X509Certificate caller, LanceRecordedPlanningCommand command)
            throws IOException {
        var original = resolver.requireOriginal(caller, command);
        command.requireOriginal(original.request(), original.retained(), original.profile());
        command.requireSeal(original.seal(), original.request().deadlineEpochMs());
        Runnable requireOwned = () -> {
            original.requireLiveRegistration().run();
            var task = original.seal().getAttempt();
            if (!current.workerExecutionIdentity().toProto().equals(task.getWorkerExecutionIdentity())) {
                throw new IllegalStateException("Recorded Lance planner is assigned to another Worker incarnation");
            }
            current.verifyCurrentOwner(task);
        };
        requireOwned.run();
        try (var planner = catalog.open(original.request(), original.profile(), memory, arbitrator, requireOwned)) {
            return planner.prepareObservation(requireOwned);
        }
    }
}
