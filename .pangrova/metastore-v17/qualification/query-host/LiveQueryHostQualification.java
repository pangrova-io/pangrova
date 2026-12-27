package org.pangrova.metastore.client;

import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.JournalStorage;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.Routes;
import org.pangrova.server.coordinator.bootstrap.LiveQueryJournalReadback;
import org.pangrova.server.worker.bootstrap.LiveWorkerMembership;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.nio.file.Path;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Join the independently compiled test fixtures without a client-to-server module dependency. */
public final class LiveQueryHostQualification extends ContainerTestBase {
    private LiveQueryHostQualification() {}

    public static void main(String[] args) throws Exception {
        ensureDockerAvailable();
        try (var bucket = VersionedTestBucket.start("query-journal")) {
            var location = bucket.location();
            var storage = new JournalStorage(location, bucket::versions, bucket::readExact);
            var routes = new Routes(location, bucket::newProvider, VersionedTestBucket::unusedProvider);
            var worker = new LiveWorkerMembership();
            var scenario = new LiveQueryHostScenario<LiveQueryJournalReadback.Journal>(
                    LiveMetaQueryHost.FRAMES.revisionScopeSha256(), LiveMetaQueryHost.CATALOG.revisionScopeSha256(),
                    location.revisionScopeSha256(), location.baseKey(),
                    fixture -> worker.register(fixture.directory(), fixture.root(), fixture.registry(), fixture.worker(),
                            fixture.leafSha256(), fixture.fixtureInventory(), fixture.enroll()),
                    deployment -> start(deployment, routes, storage, bucket, worker));
            RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
        }
        System.out.println("PASS original session, owner, journal and MinIO bytes verified before isolated version loss");
        System.out.println("PASS independent Coordinator returned only the authenticated terminal history");
    }

    private static LiveQueryHostScenario.Publication<LiveQueryJournalReadback.Journal> start(
            LiveQueryHostScenario.Deployment deployment, Routes routes, JournalStorage storage,
            VersionedTestBucket bucket, LiveWorkerMembership worker) throws Exception {
        var published = LiveMetaQueryHost.verify(configuration(deployment, routes), storage, worker.identity());
        return new LiveQueryHostScenario.Publication<>(published.identity(), observation -> {
            published.requireClosed(observation.issuer(), observation.source());
            return published.journal().verify(observation.source(), observation.execution(), observation.enrollment(),
                    observation.issuer(), observation.provider(), storage);
        }, (reader, journal) -> {
            var terminal = journal.record().terminal().orElseThrow();
            assertEquals(published.journal().terminal().eventId(), terminal.eventId());
            var missing = terminal.reference().revision();
            var all = published.journal().versions();
            var remaining = all.stream().filter(version -> !version.equals(missing)).toList();
            assertEquals(4, all.size());
            assertEquals(3, remaining.size());
            LiveHistoryProcess.verify(configuration(reader, routes), published, () -> {
                assertEquals(all, bucket.versions());
                bucket.removeExact(missing);
                assertEquals(remaining, bucket.versions());
            });
            assertEquals(remaining, bucket.versions());
        });
    }

    private static LiveMetaQueryHost.Configuration configuration(
            LiveQueryHostScenario.Deployment deployment, Routes routes) {
        var root = deployment.root();
        var tls = deployment.coordinator();
        var meta = new MetaDeploymentSettings(tls.hostname(), tls.port(), root.clusterIncarnation(), root.groupId(),
                root.scopeId(), root.ownerEpoch(), root.directoryRevision(), root.authorityEpoch(),
                tls.rootCa(), tls.certificateChain(), tls.privateKey(), tls.peerCertificateSha256());
        var sessions = new MetaSqlSessionSettings(deployment.issuer().certificateChain(), deployment.issuer().privateKey(),
                deployment.provider().certificateChain(), deployment.provider().privateKey());
        return new LiveMetaQueryHost.Configuration(deployment.directory(), meta.coordinatorIdentity(deployment.directory()),
                sessions, routes, deployment.enroll());
    }
}
