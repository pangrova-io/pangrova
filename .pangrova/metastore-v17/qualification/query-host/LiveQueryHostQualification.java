package org.pangrova.metastore.client;

import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.JournalStorage;
import org.pangrova.server.coordinator.bootstrap.LiveQueryJournalReadback;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.nio.file.Path;
import java.util.Optional;

/** Join the independently compiled test fixtures without a client-to-server module dependency. */
public final class LiveQueryHostQualification extends ContainerTestBase {
    private LiveQueryHostQualification() {}

    public static void main(String[] args) throws Exception {
        ensureDockerAvailable();
        try (var bucket = VersionedTestBucket.start("query-journal")) {
            var location = bucket.location();
            var storage = new JournalStorage(location, bucket::newProvider, VersionedTestBucket::unusedProvider,
                    bucket::versions, bucket::readExact);
            var scenario = new LiveQueryHostScenario<LiveQueryJournalReadback.Journal>(
                    LiveMetaQueryHost.FRAMES.revisionScopeSha256(), LiveMetaQueryHost.CATALOG.revisionScopeSha256(),
                    location.revisionScopeSha256(), location.baseKey(), deployment -> start(deployment, storage));
            RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
        }
        System.out.println("PASS Rust restart retained the original session, owner, journal and MinIO bytes");
        System.out.println("PASS independent Coordinator returned only the authenticated terminal history");
    }

    private static LiveQueryHostScenario.Publication<LiveQueryJournalReadback.Journal> start(
            LiveQueryHostScenario.Deployment deployment, JournalStorage storage) throws Exception {
        var published = LiveMetaQueryHost.verify(configuration(deployment, storage));
        return new LiveQueryHostScenario.Publication<>(published.identity(), observation -> {
            published.requireClosed(observation.issuer(), observation.source());
            return published.journal().verify(observation.source(), observation.execution(), observation.enrollment(),
                    observation.issuer(), observation.provider(), storage);
        }, reader -> LiveMetaQueryHost.verifyHistory(configuration(reader, storage), published));
    }

    private static LiveMetaQueryHost.Configuration configuration(
            LiveQueryHostScenario.Deployment deployment, JournalStorage storage) {
        var root = deployment.root();
        var tls = deployment.coordinator();
        var meta = new MetaDeploymentSettings(tls.hostname(), tls.port(), root.clusterIncarnation(), root.groupId(),
                root.scopeId(), root.ownerEpoch(), root.directoryRevision(), root.authorityEpoch(),
                tls.rootCa(), tls.certificateChain(), tls.privateKey(), tls.peerCertificateSha256());
        var sessions = new MetaSqlSessionSettings(deployment.issuer().certificateChain(), deployment.issuer().privateKey(),
                deployment.provider().certificateChain(), deployment.provider().privateKey());
        return new LiveMetaQueryHost.Configuration(deployment.directory(), meta.coordinatorIdentity(deployment.directory()),
                sessions, storage, deployment.enroll());
    }
}
