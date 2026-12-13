package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.scheduler.api.enums.HealthState;

import java.util.Objects;

/** Immutable release enrollment; mutable Worker health and capacity come only from the live registry. */
@Internal
public record LanceCompactionWorkerBinding(String workerId, WorkerExecutionIdentity identity,
        String host, int httpPort, int copyTaskTlsPort, String nativeInventorySha256) {
    private static final int MAX_TCP_PORT = 65535;

    public LanceCompactionWorkerBinding {
        Objects.requireNonNull(identity);
        if (workerId == null || workerId.isBlank() || host == null || host.isBlank()
                || httpPort <= 0 || httpPort > MAX_TCP_PORT || copyTaskTlsPort <= 0 || copyTaskTlsPort > MAX_TCP_PORT) {
            throw new IllegalArgumentException("Lance release requires an exact private Worker binding");
        }
        Sha256Digests.requireSha256(nativeInventorySha256, "Lance Worker Native inventory");
    }

    /** Captures only immutable fields from an independently observed actual Worker. */
    public static LanceCompactionWorkerBinding from(WorkerInfo worker) {
        return new LanceCompactionWorkerBinding(worker.workerId(), worker.workerExecutionIdentity(),
                worker.host(), worker.httpPort(), worker.copyTaskTlsPort(),
                Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()));
    }

    boolean matches(WorkerInfo active) {
        return active.healthState() == HealthState.ACTIVE && workerId.equals(active.workerId())
                && identity.equals(active.workerExecutionIdentity()) && host.equals(active.host())
                && httpPort == active.httpPort() && copyTaskTlsPort == active.copyTaskTlsPort()
                && CanonicalProtocolIdentity.current().equals(active.capabilityInventory().getProtocol())
                && Sha256Digests.matchesSha256(active.capabilityInventory().toByteArray(), nativeInventorySha256);
    }
}
