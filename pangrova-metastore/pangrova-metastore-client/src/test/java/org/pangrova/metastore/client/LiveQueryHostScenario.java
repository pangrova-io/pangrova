package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.nio.file.Path;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Inputs to a host qualification on the same authenticated Rust cluster as the registry test. */
record LiveQueryHostScenario<T>(String frameScope, String catalogScope, String journalScope,
        String journalPrefix, boolean semantic, boolean taskWindows, boolean qualityResults,
        Optional<CatalogSeed> seed, Participants<T> participants) {

    sealed interface Participants<T> permits Query, Lifecycle, Peers, Recovery, Fleet {
        String workerId();
    }

    record Query<T>(WorkerStart worker, Start<T> host) implements Participants<T> {
        @Override public String workerId() { return "worker-alpha"; }
    }

    record Recovery<T>(RecoveryHosts verify, int concurrency, boolean catalog, boolean privileges)
            implements Participants<T> {
        Recovery(RecoveryHosts verify) { this(verify, 1, false); }
        Recovery(RecoveryHosts verify, int concurrency, boolean catalog) { this(verify, concurrency, catalog, false); }

        java.util.List<SourceBootstrapCodec.Row> rows() throws java.io.IOException {
            return privileges ? LiveFileAuthority.privilegeRows(concurrency)
                    : LiveManagedIcebergCatalog.rows(false, concurrency);
        }

        @Override public String workerId() { return "worker-alpha"; }
    }

    @FunctionalInterface
    interface RecoveryHosts {
        void run(Deployment owner, Deployment observer, Deployment successor) throws Exception;
    }

    record Peers<T>(PeerHosts verify) implements Participants<T> {
        @Override public String workerId() { return "worker-alpha"; }
    }

    @FunctionalInterface
    interface PeerHosts {
        void run(Deployment owner, Deployment ingress, MetaRoute registry) throws Exception;
    }

    record Fleet<T>(LiveProcessAuthority authority) implements Participants<T> {
        @Override public String workerId() { return "worker-alpha"; }
    }

    record Lifecycle<T>(String workerId, WorkerLifecycle verify) implements Participants<T> {}

    @FunctionalInterface
    interface WorkerLifecycle {
        void run(Deployment coordinator, WorkerDeployment worker) throws Exception;
    }

    interface CatalogSeed {
        /** Each hosted deployment signs the original catalog and access records together. */
        default java.util.List<SourceBootstrapCodec.Row> initialRows() throws java.io.IOException {
            return LiveManagedIcebergCatalog.emptyCatalogRows();
        }

        /** Publish and verify the native snapshot before the initial authority signs its policy. */
        Optional<SourceBootstrapCodec.Row> prepareReadPolicy() throws java.io.IOException;

        void create(CoordinatorMembershipSession session, MetaRoute source, MetaRoute execution,
                MetaClient coordinator, MetaClient issuer, MetaClient provider) throws Exception;

        /** Some scenarios publish new state while the independent history reader runs. */
        default boolean restartAfterPublication() { return false; }

        void verifyRestart(CoordinatorMembershipSession reader, MetaClient coordinator, MetaRoute source,
                Runnable revokeReader) throws Exception;
    }

    record WorkerDeployment(Path directory, MetaRoute root, MetaRoute registry, MetaClientConfig worker,
            String leafSha256, ByteString fixtureInventory,
            Consumer<WorkerProcessIdentity> enroll) {}

    @FunctionalInterface
    interface WorkerStart {
        AutoCloseable start(WorkerDeployment deployment) throws Exception;
    }

    /** The Coordinator receives only its designated service identities. */
    record Deployment(Path directory, MetaRoute root, MetaClientConfig coordinator,
            TestTlsAuthority.Identity issuer, TestTlsAuthority.Identity provider,
            TestTlsAuthority.Identity taskWindow,
            Optional<TestTlsAuthority.Identity> catalogProvider,
            Optional<TestTlsAuthority.Identity> semanticProvider,
            Optional<TestTlsAuthority.Identity> qualityProvider,
            Consumer<CoordinatorProcessIdentity> enroll) {
        void writeFixture(java.io.DataOutputStream replies) throws java.io.IOException {
            var client = coordinator();
            var root = root();
            replies.writeUTF(client.hostname());
            replies.writeInt(client.port());
            replies.writeUTF(client.tlsServerName());
            var hex = HexFormat.of();
            replies.writeUTF(hex.formatHex(root.clusterIncarnation()));
            replies.writeUTF(hex.formatHex(root.groupId()));
            replies.writeUTF(hex.formatHex(root.scopeId()));
            replies.writeLong(root.ownerEpoch());
            replies.writeLong(root.directoryRevision());
            replies.writeLong(root.authorityEpoch());
            replies.writeUTF(client.rootCa().toString());
            replies.writeUTF(client.certificateChain().toString());
            replies.writeUTF(client.privateKey().toString());
            replies.writeUTF(client.peerCertificateSha256());
            for (var identity : java.util.List.of(issuer(), provider(), taskWindow())) {
                replies.writeUTF(identity.certificateChain().toString());
                replies.writeUTF(identity.privateKey().toString());
            }
            replies.flush();
        }

        MetaClient connect(TestTlsAuthority.Identity account) {
            return new MetaClient(new MetaClientConfig(coordinator.hostname(), coordinator.port(),
                    coordinator.tlsServerName(), coordinator.clusterIncarnation(), coordinator.groupId(),
                    coordinator.rootCa(), account.certificateChain(), account.privateKey(),
                    coordinator.peerCertificateSha256()));
        }

        MetaClient connectTaskWindow() {
            return connect(taskWindow());
        }
    }

    record Observation(MetaRoute registry, MetaRoute source, MetaRoute execution, CurrentCoordinatorEnrollment enrollment,
            MetaClient issuer, MetaClient provider) {}

    record Witness<T>(CoordinatorProcessFence member, ByteString certificate, long enrollmentRevision, T journal) {}

    record Publication<T>(CoordinatorProcessIdentity identity, Read<T> read, History<T> history) {
        /** Reopen all three mTLS channels for each observation. No proof survives the restart. */
        Witness<T> observe(Deployment deployment, MetaRoute registry, MetaRoute source, MetaRoute execution,
                Instant deadline) throws Exception {
            try (var observer = new MetaClient(deployment.coordinator());
                 var issuer = deployment.connect(deployment.issuer());
                 var provider = deployment.connect(deployment.provider())) {
                var response = observer.coordinatorMembershipClient(registry, identity).readEnrollment(deadline);
                assertTrue(response.hasEnrollment(), response::toString);
                var enrollment = response.getEnrollment();
                assertTrue(enrollment.hasMemberFence());
                assertEquals(identity, enrollment.getMemberFence().getIdentity());
                observer.requireLocalLeafSha256(HexFormat.of().formatHex(enrollment.getCertificateSha256().toByteArray()));
                var journal = read.verify(new Observation(registry, source, execution, enrollment, issuer, provider));
                assertNotNull(journal);
                return new Witness<>(enrollment.getMemberFence(), enrollment.getCertificateSha256(),
                        enrollment.getEnrollmentRevision(), journal);
            }
        }
    }

    @FunctionalInterface
    interface History<T> {
        void verify(Deployment deployment, T journal) throws Exception;
    }

    @FunctionalInterface
    interface Start<T> {
        Publication<T> start(Deployment deployment) throws Exception;
    }

    @FunctionalInterface
    interface Read<T> {
        T verify(Observation observation) throws Exception;
    }
}
