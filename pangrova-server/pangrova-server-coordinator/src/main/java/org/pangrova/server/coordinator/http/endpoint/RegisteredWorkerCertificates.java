package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import java.security.cert.CertificateEncodingException;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/** The TLS listener authenticates the leaf; deployment enrollment pins that leaf to one registered incarnation. */
final class RegisteredWorkerCertificates implements Function<X509Certificate, Optional<WorkerExecutionIdentity>> {
    private final Map<String, WorkerRegistrationIdentity> enrollment;
    private final WorkerRegistry workers;
    private final long maxAgeMs;

    RegisteredWorkerCertificates(Map<String, WorkerRegistrationIdentity> enrollment, WorkerRegistry workers,
            Duration maxHeartbeatAge) {
        this.enrollment = Map.copyOf(enrollment);
        this.workers = Objects.requireNonNull(workers);
        this.maxAgeMs = maxHeartbeatAge.toMillis();
        if (maxAgeMs <= 0 || enrollment.isEmpty()
                || this.enrollment.keySet().stream().anyMatch(value -> !value.matches("[0-9a-f]{64}"))
                || new HashSet<>(this.enrollment.values()).size() != this.enrollment.size()) {
            throw new IllegalArgumentException("Expected distinct certificate bindings for registered Workers");
        }
    }

    @Override public Optional<WorkerExecutionIdentity> apply(X509Certificate peer) {
        return registration(peer, true).map(identity ->
                new WorkerExecutionIdentity(identity.admissionDomainId(), identity.incarnationId()));
    }

    /** The same enrolled leaf and live heartbeat identify the complete registered process. */
    Optional<WorkerRegistrationIdentity> registration(X509Certificate peer) {
        return registration(peer, false);
    }

    private Optional<WorkerRegistrationIdentity> registration(X509Certificate peer, boolean fileCustody) {
        final byte[] leaf;
        try {
            leaf = Sha256Digests.sha256().digest(peer.getEncoded());
        } catch (CertificateEncodingException invalid) {
            throw new IllegalArgumentException("Could not identify the authenticated Worker certificate", invalid);
        }
        var expected = enrollment.get(java.util.HexFormat.of().formatHex(leaf));
        if (expected == null) return Optional.empty();
        var observed = workers.getWorker(expected.workerId());
        long now = System.currentTimeMillis();
        var current = observed
                .filter(worker -> expected.equals(worker.registrationIdentity()))
                .filter(worker -> worker.lastHeartbeatMs() > now - maxAgeMs && worker.lastHeartbeatMs() <= now)
                .map(worker -> worker.registrationIdentity());
        if (current.isEmpty() || !fileCustody || !(workers instanceof WorkerManager.ExternalWorkerRegistry)) {
            return current;
        }
        if (!(workers instanceof FileCustodyPeerAuthority authority)) {
            throw new jakarta.ws.rs.ServiceUnavailableException();
        }
        try {
            return authority.verifyFileCustodyPeer(leaf, expected) ? current : Optional.empty();
        } catch (IllegalStateException | io.grpc.StatusRuntimeException unavailable) {
            throw new jakarta.ws.rs.ServiceUnavailableException(
                    jakarta.ws.rs.core.Response.status(jakarta.ws.rs.core.Response.Status.SERVICE_UNAVAILABLE).build(),
                    unavailable);
        }
    }
}
