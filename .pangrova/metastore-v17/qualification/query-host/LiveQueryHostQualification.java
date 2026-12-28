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

    private record Journals(LiveQueryJournalReadback.Journal show,
            Optional<LiveQueryJournalReadback.Journal> alteration) {}

    public static void main(String[] args) throws Exception {
        boolean remote = args.length == 2 && args[1].equals("--native-worker");
        boolean alter = args.length == 2 && args[1].equals("--catalog-alter");
        if (!remote && !alter && args.length != 1) throw new IllegalArgumentException("Unexpected qualification mode");
        LiveMetaQueryHost.verifyDedicatedStoreSelection();
        ensureDockerAvailable();
        try (var bucket = VersionedTestBucket.start("query-journal");
             var catalog = alter ? VersionedTestBucket.start("catalog-config") : null) {
            var location = bucket.location();
            var storage = new JournalStorage(location, bucket::versions, bucket::readExact);
            var routes = new Routes(location, bucket::newProvider, VersionedTestBucket::unusedProvider,
                    Optional.ofNullable(catalog).map(VersionedTestBucket::location));
            Optional<LiveQueryHostScenario.CatalogSeed> seed =
                    Optional.ofNullable(catalog).map(LiveCatalogSeed::new);
            var worker = new LiveWorkerMembership();
            var process = remote ? new LiveWorkerProcess() : null;
            var scenario = new LiveQueryHostScenario<Journals>(
                    LiveMetaQueryHost.FRAMES.revisionScopeSha256(),
                    routes.catalog().orElse(LiveMetaQueryHost.CATALOG).revisionScopeSha256(),
                    location.revisionScopeSha256(), location.baseKey(), seed,
                    remote ? process::start : fixture -> worker.register(fixture.directory(), fixture.root(), fixture.registry(), fixture.worker(),
                            fixture.leafSha256(), fixture.fixtureInventory(), fixture.enroll()),
                    deployment -> start(deployment, routes, storage, bucket, worker, process));
            RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
        }
        System.out.println("PASS original session, owner, journal and MinIO bytes verified before isolated version loss");
        System.out.println("PASS independent Coordinator returned only the authenticated terminal history");
    }

    private static LiveQueryHostScenario.Publication<Journals> start(
            LiveQueryHostScenario.Deployment deployment, Routes routes, JournalStorage storage,
            VersionedTestBucket bucket, LiveWorkerMembership worker, LiveWorkerProcess process) throws Exception {
        var published = process == null
                ? LiveMetaQueryHost.verify(configuration(deployment, routes), storage, 0,
                        java.util.UUID.randomUUID().toString(),
                        member -> assertEquals(worker.identity(), member.workerExecutionIdentity()))
                : LiveMetaQueryHost.verify(configuration(deployment, routes), storage,
                        process.coordinatorPort(), process.internalKey(), process::verify);
        return new LiveQueryHostScenario.Publication<>(published.identity(), observation -> {
            published.requireClosed(observation.issuer(), observation.source());
            var show = published.journal().verify(observation.source(), observation.execution(),
                    observation.enrollment(), observation.issuer(), observation.provider(), storage);
            assertEquals(routes.catalog().isPresent(), published.alteration().isPresent());
            if (published.alteration().isEmpty()) return new Journals(show, Optional.empty());
            var alteration = published.alteration().orElseThrow().verify(observation.source(), observation.execution(),
                    observation.enrollment(), observation.issuer(), observation.provider(), storage);
            System.out.println("PASS ALTER original event pair, exact journal versions and physical retirement");
            return new Journals(show, Optional.of(alteration));
        }, (reader, journals) -> {
            var terminal = journals.show().record().terminal().orElseThrow();
            assertEquals(published.journal().terminal().eventId(), terminal.eventId());
            var missing = terminal.reference().revision();
            var all = published.journal().versions();
            var remaining = all.stream().filter(version -> !version.equals(missing)).toList();
            assertEquals(process == null && routes.catalog().isEmpty() ? 4 : 6, all.size());
            assertEquals(all.size() - 1, remaining.size());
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
        var meta = new MetaDeploymentSettings(tls.hostname(), tls.port(), tls.tlsServerName(),
                root.clusterIncarnation(), root.groupId(),
                root.scopeId(), root.ownerEpoch(), root.directoryRevision(), root.authorityEpoch(),
                tls.rootCa(), tls.certificateChain(), tls.privateKey(), tls.peerCertificateSha256());
        var sessions = new MetaSqlSessionSettings(deployment.issuer().certificateChain(), deployment.issuer().privateKey(),
                deployment.provider().certificateChain(), deployment.provider().privateKey());
        var selected = deployment.catalogProvider().isPresent()
                ? LiveCatalogSeed.selectWriter(deployment) : meta.coordinatorIdentity(deployment.directory());
        return new LiveMetaQueryHost.Configuration(deployment.directory(), selected, sessions, routes,
                deployment.enroll());
    }
}
