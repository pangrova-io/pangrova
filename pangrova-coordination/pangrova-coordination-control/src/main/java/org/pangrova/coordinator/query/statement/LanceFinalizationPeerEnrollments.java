package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Role;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Target;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.scheduler.api.enums.HealthState;

import javax.net.ssl.SSLSession;
import java.io.IOException;
import java.security.cert.CertificateEncodingException;
import java.security.cert.X509Certificate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Frozen release enrollments, checked against live registration and the authenticated connection. */
@Internal
public final class LanceFinalizationPeerEnrollments {
    /** The trusted deployment independently observes both the installed role and the actual private certificate. */
    public record Enrollment(WorkerInfo registered, LanceFinalizationQualification qualification,
            String tlsLeafSha256) {
        public Enrollment {
            Objects.requireNonNull(registered);
            Objects.requireNonNull(qualification);
            Sha256Digests.requireSha256(tlsLeafSha256, "original Lance Worker certificate");
            if (registered.copyTaskTlsPort() <= 0 || registered.workerExecutionIdentity() == null) {
                throw new IllegalArgumentException("Lance finalization enrollment needs the exact private Worker");
            }
            qualification.requireInventory(registered.capabilityInventory());
        }
    }

    private record Key(String workerId, Role role) {}

    private final Map<Key, Enrollment> accepted;
    private final Supplier<List<WorkerInfo>> registration;

    /** Keeps only the identities and the private certificates already observed by the qualified deployment. */
    public LanceFinalizationPeerEnrollments(List<Enrollment> enrollments, Supplier<List<WorkerInfo>> registration) {
        this.registration = Objects.requireNonNull(registration);
        var roles = new HashMap<Key, Enrollment>();
        for (var enrollment : enrollments) {
            var key = new Key(enrollment.registered().workerId(), enrollment.qualification().role());
            if (roles.putIfAbsent(key, enrollment) != null) {
                throw new IllegalArgumentException("Duplicate original Lance Worker release role");
            }
        }
        this.accepted = Map.copyOf(roles);
    }

    boolean qualifies(WorkerInfo current, Role role) {
        var enrolled = accepted.get(new Key(current.workerId(), role));
        if (enrolled == null || current.healthState() != HealthState.ACTIVE) return false;
        var original = enrolled.registered();
        if (!original.workerExecutionIdentity().equals(current.workerExecutionIdentity())
                || original.copyTaskTlsPort() != current.copyTaskTlsPort() || !original.host().equals(current.host())) {
            return false;
        }
        var inventory = current.capabilityInventory();
        return inventory.equals(original.capabilityInventory())
                && Sha256Digests.equalSha256(enrolled.qualification().nativeInventorySha256(),
                        Sha256Digests.sha256Hex(inventory.toByteArray()));
    }

    Optional<LanceFinalizationWorkers.Pair> select() {
        return LanceFinalizationWorkers.select(registration.get(), this::qualifies);
    }

    void requireCurrent(LanceFinalizationWorkers.Pair pair) {
        LanceFinalizationWorkers.requireCurrent(pair, registration.get(), this::qualifies);
    }

    WorkerInfo requireOriginalRegistration(FinalizationDispatch dispatch) throws IOException {
        var role = dispatch.lease().role();
        var expected = dispatch.lease().target();
        var candidate = registration.get().stream().filter(worker -> worker.workerId().equals(expected.workerId()))
                .toList();
        if (candidate.size() != 1 || !qualifies(candidate.get(0), role)) {
            throw new IOException("The original Lance Worker release registration is no longer current");
        }
        var worker = candidate.get(0);
        var endpoint = dispatch.privateEndpoint();
        if (!worker.host().equals(endpoint.getHost()) || worker.copyTaskTlsPort() != endpoint.getPort()) {
            throw new IOException("The original Lance Worker endpoint differs from its registration");
        }
        dispatch.lease().requireLocal(worker.workerId(), worker.workerExecutionIdentity());
        return worker;
    }

    Target requireAuthenticated(SSLSession session, FinalizationDispatch dispatch) throws IOException {
        var worker = requireOriginalRegistration(dispatch);
        var role = dispatch.lease().role();
        if (!worker.host().equalsIgnoreCase(session.getPeerHost())
                || worker.copyTaskTlsPort() != session.getPeerPort()) {
            throw new IOException("The authenticated Lance Worker endpoint differs from its registration");
        }
        var chain = session.getPeerCertificates();
        if (chain.length == 0 || !(chain[0] instanceof X509Certificate leaf)) {
            throw new IOException("Missing the original Lance Worker certificate");
        }
        try {
            var enrolled = accepted.get(new Key(worker.workerId(), role));
            if (!Sha256Digests.equalSha256(enrolled.tlsLeafSha256(), Sha256Digests.sha256Hex(leaf.getEncoded()))) {
                throw new IOException("The Lance Worker certificate differs from its original enrollment");
            }
        } catch (CertificateEncodingException failure) {
            throw new IOException("Cannot verify the original Lance Worker certificate", failure);
        }
        return new Target(worker.workerId(), worker.workerExecutionIdentity());
    }
}
