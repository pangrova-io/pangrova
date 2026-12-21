package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanObservation;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.pangrova.worker.task.admission.LanceMaintenanceTaskPort;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.cert.X509Certificate;
import java.util.Objects;

/** Executes only a previously admitted read-only Native planning task and joins its Worker-owned scope. */
@Internal
public final class CatalogLanceRecordedPlanningOwner implements LanceRecordedPlanningHandler {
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
    private final LanceMaintenanceTaskPort tasks;
    private final OriginalResolver resolver;

    CatalogLanceRecordedPlanningOwner(CatalogLancePlanningResources catalog, NodeMemoryPool memory,
            MemoryArbitrator arbitrator, LanceMaintenanceTaskPort tasks, OriginalResolver resolver) {
        this.catalog = Objects.requireNonNull(catalog);
        this.memory = Objects.requireNonNull(memory);
        this.arbitrator = Objects.requireNonNull(arbitrator);
        this.tasks = Objects.requireNonNull(tasks);
        this.resolver = Objects.requireNonNull(resolver);
    }

    @Override
    public LanceRecordedPlanObservation prepare(X509Certificate caller, LanceRecordedPlanningCommand command)
            throws IOException {
        var original = resolver.requireOriginal(caller, command);
        command.requireOriginal(original.request(), original.retained(), original.profile());
        command.requireSeal(original.seal(), original.request().deadlineEpochMs());
        original.requireLiveRegistration().run();
        var admission = tasks.admitRecordedLancePlanning(original.seal());
        Runnable requireOwned = () -> {
            original.requireLiveRegistration().run();
            admission.requireOriginal();
        };
        var planner = catalog.open(original.request(), original.profile(), original.retained(), request -> {
            if (!request.equals(original.request())) {
                throw new IllegalArgumentException("Original Lance planning request changed");
            }
            try {
                var reopened = resolver.requireOriginal(caller, command);
                command.requireOriginal(reopened.request(), reopened.retained(), reopened.profile());
                command.requireSeal(reopened.seal(), reopened.request().deadlineEpochMs());
                return requireSamePlanningSource(original, reopened);
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot reopen the original Coordinator planning source", failure);
            }
        }, memory, arbitrator, requireOwned);
        try {
            admission.onCancel(planner::cancel);
            requireOwned.run();
            return planner.prepareObservation(requireOwned);
        } finally {
            // A failed physical close deliberately leaves the exact admission outstanding.
            planner.close();
            admission.joined();
        }
    }
    static LanceCompactionAuthority.StageSource requireSamePlanningSource(Issued original, Issued reopened) {
        var expected = original.retained();
        var observed = reopened.retained();
        if (!original.request().equals(reopened.request()) || !original.profile().equals(reopened.profile())
                || !original.seal().equals(reopened.seal()) || !expected.accepted().equals(observed.accepted())
                || !expected.orderedReceipts().equals(observed.orderedReceipts())
                || !expected.completeMembershipSha256().equals(observed.completeMembershipSha256())
                || !expected.btreeContributor().equals(observed.btreeContributor())) {
            throw new IllegalStateException("Coordinator reopened a different original Lance planning source");
        }
        return observed;
    }
}
