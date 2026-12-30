package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordination.api.heartbeat.HeartbeatSnapshot;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class RegisteredWorkerCertificatesTest {
    private static final long MAX_AGE_MS = 30_000;

    @Test
    void evaluateHeartbeatAgeAtSnapshotReturnBeforeCheckingThePrivatePeer(@TempDir Path directory) throws Exception {
        try (var authority = new TestTlsAuthority(directory);
             var input = Files.newInputStream(authority.issue("worker", "localhost", false).certificateChain())) {
            var leaf = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            var pin = Sha256Digests.sha256Hex(leaf.getEncoded());
            var registry = new Registry(pin);
            var peer = registry.identity;
            var resolver = new RegisteredWorkerCertificates(Map.of(pin, peer), registry, Duration.ofMillis(MAX_AGE_MS));

            assertThat(resolver.apply(leaf)).contains(
                    new WorkerExecutionIdentity(peer.admissionDomainId(), peer.incarnationId()));
            assertThat(registry.verifications).isEqualTo(1);
            registry.offsetMs = -MAX_AGE_MS;
            assertThat(resolver.apply(leaf)).isEmpty();
            registry.offsetMs = MAX_AGE_MS;
            assertThat(resolver.apply(leaf)).isEmpty();
            assertThat(registry.verifications).isEqualTo(1);
        }
    }

    @Test
    void paimonEnrollmentGrantsNoFileOrMultipartExchange(@TempDir Path directory) throws Exception {
        try (var authority = new TestTlsAuthority(directory);
             var input = Files.newInputStream(authority.issue("worker", "localhost", false).certificateChain())) {
            var leaf = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            var pin = Sha256Digests.sha256Hex(leaf.getEncoded());
            var registry = new Registry(pin);
            var exchange = new PaimonOriginalReadExchange(id -> null, id -> { throw new AssertionError(); },
                    task -> { throw new AssertionError(); }, new PaimonTaskReadAccess() {
                        @Override public void requireOriginal(OriginalSdkWriteAdmission.Paimon admission) {
                            throw new AssertionError();
                        }
                        @Override public PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.Paimon admission) {
                            throw new AssertionError();
                        }
                        @Override public java.util.List<CatalogObjectMembership.Receipt> taskMembers(
                                OriginalSdkWriteAdmission.Paimon admission, long start, int limit) {
                            throw new AssertionError();
                        }
                    });
            var custody = CoordinatorTaskResource.FileCustody.services(Map.of(pin, registry.identity), registry,
                    Duration.ofMillis(MAX_AGE_MS), Optional.empty(), Optional.empty(), Optional.of(exchange),
                    Optional.empty(), Optional.empty());
            assertThat(custody.files()).isEmpty();
            assertThat(custody.multipart()).isEmpty();
            assertThat(custody.icebergReads()).isEmpty();
            var active = org.pangrova.protocol.http.PaimonOriginalReadRequest.newBuilder()
                    .setTaskId("unissued")
                    .setOriginalSealSha256(com.google.protobuf.ByteString.copyFrom(new byte[32]))
                    .setActive(org.pangrova.protocol.http.PaimonOriginalReadMarker.getDefaultInstance()).build();
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    custody.readPaimon(leaf, new java.io.ByteArrayInputStream(active.toByteArray())))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("task is unavailable");
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    custody.receive(leaf, java.io.InputStream.nullInputStream()))
                    .isInstanceOf(jakarta.ws.rs.ServiceUnavailableException.class);
            registry.offsetMs = -MAX_AGE_MS;
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    custody.readPaimon(leaf, new java.io.ByteArrayInputStream(active.toByteArray())))
                    .isInstanceOf(jakarta.ws.rs.ForbiddenException.class);
            // Neither an SDK proof nor an unavailable FILE route can consume the FILE-specific grant.
            assertThat(registry.verifications).isZero();
        }
    }

    @Test
    void historyReadsRequireTheirOwnServiceAndLiveFilePeer(@TempDir Path directory) throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var input = Files.newInputStream(ca.issue("reader", "localhost", false).certificateChain())) {
            var leaf = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            var pin = Sha256Digests.sha256Hex(leaf.getEncoded());
            var registry = new Registry(pin);
            var digest = com.google.protobuf.ByteString.copyFrom(new byte[32]);
            var request = org.pangrova.protocol.http.TaskFileCustodyRequest.newBuilder()
                    .setTaskId("issued").setOriginalSealSha256(digest)
                    .setRole(org.pangrova.protocol.http.TaskFileCustodyRequest.Role.HISTORY_READ)
                    .setProveHistoryRead(org.pangrova.protocol.http.RealtimeHistoryReadProofRequest.newBuilder()
                            .setSelectionSha256(digest).setSourceManifestSha256(digest)).build();
            var calls = new java.util.concurrent.atomic.AtomicInteger();
            var custody = CoordinatorTaskResource.FileCustody.services(Map.of(pin, registry.identity), registry,
                    Duration.ofMillis(MAX_AGE_MS), Optional.empty(), Optional.of((worker, proof) -> {
                        assertThat(proof).isEqualTo(request);
                        calls.incrementAndGet();
                        return org.pangrova.protocol.http.TaskFileCustodyReply.getDefaultInstance();
                    }), Optional.empty(), Optional.empty(), Optional.empty());
            assertThat(custody.files()).isEmpty();
            custody.receive(leaf, new java.io.ByteArrayInputStream(request.toByteArray()));
            assertThat(registry.verifications).isOne();
            var malformed = request.toBuilder().setFileBytes(1).build();
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    custody.receive(leaf, new java.io.ByteArrayInputStream(malformed.toByteArray())))
                    .isInstanceOf(IllegalArgumentException.class);
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    custody.receive(leaf, java.io.InputStream.nullInputStream()))
                    .isInstanceOf(jakarta.ws.rs.ServiceUnavailableException.class);
            registry.offsetMs = -MAX_AGE_MS;
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    custody.receive(leaf, new java.io.ByteArrayInputStream(request.toByteArray())))
                    .isInstanceOf(jakarta.ws.rs.ForbiddenException.class);
            assertThat(calls).hasValue(1);
        }
    }

    private static final class Registry implements FileCustodyPeerAuthority {
        private final WorkerRegistrationIdentity identity = new WorkerRegistrationIdentity(
                "worker", UUID.randomUUID().toString(), UUID.randomUUID().toString());
        private final String pin;
        private long offsetMs;
        private int verifications;

        Registry(String pin) {
            this.pin = pin;
        }

        @Override
        public Optional<WorkerSnapshot> getWorker(String workerId) {
            assertThat(workerId).isEqualTo(identity.workerId());
            String inventory = CapabilityInventoryCodec.encode(TestWorkerInfoBuilder.canonicalInventory());
            // The registry samples the heartbeat while materializing the view, after the caller entered.
            long entered = System.currentTimeMillis();
            await().atMost(Duration.ofSeconds(2)).pollInterval(Duration.ofMillis(1))
                    .until(() -> System.currentTimeMillis() > entered);
            return Optional.of(new WorkerSnapshot(workerId, "localhost", 8080, 8081, 2, null, List.of(),
                    "NORMAL", 0, 0, 0, System.currentTimeMillis() + offsetMs, entered - MAX_AGE_MS,
                    0, null, inventory, identity.admissionDomainId(), identity.incarnationId()));
        }

        @Override
        public boolean verifyFileCustodyPeer(byte[] originalLeafSha256, WorkerRegistrationIdentity expected) {
            assertThat(HexFormat.of().formatHex(originalLeafSha256)).isEqualTo(pin);
            assertThat(expected).isEqualTo(identity);
            verifications++;
            return true;
        }

        @Override public void register(WorkerSnapshot worker) { throw new AssertionError(); }
        @Override public boolean refreshRegistration(WorkerSnapshot worker) { throw new AssertionError(); }
        @Override public boolean unregister(WorkerRegistrationIdentity expected) { throw new AssertionError(); }
        @Override public int expireStale(Duration threshold) { throw new AssertionError(); }
        @Override public List<WorkerSnapshot> getActiveWorkers(Duration threshold) { throw new AssertionError(); }

        @Override
        public Optional<WorkerSnapshot> heartbeat(WorkerRegistrationIdentity expected, HeartbeatSnapshot heartbeat) {
            throw new AssertionError();
        }
    }
}
