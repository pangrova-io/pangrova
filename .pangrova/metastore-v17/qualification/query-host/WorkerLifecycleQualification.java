package org.pangrova.metastore.client;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrap;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost;
import org.pangrova.server.worker.bootstrap.PangrovaWorkerMain;
import org.pangrova.server.worker.bootstrap.WorkerConfiguration;
import org.pangrova.worker.bootstrap.WorkerBootstrap;

import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Boots both production processes in the Native owner JVM with a separate, real Rust authority. */
public final class WorkerLifecycleQualification {
    private WorkerLifecycleQualification() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 3) throw new IllegalArgumentException("Expected fixture directory, Coordinator ID and Worker ID");
        var coordinatorId = args[1];
        var workerId = args[2];
        try (var bucket = VersionedTestBucket.start("query-journal")) {
            var location = bucket.location();
            var routes = new LiveMetaQueryHost.Routes(location, bucket::newProvider, VersionedTestBucket::unusedProvider,
                    Optional.empty(), Optional.empty(), false, LiveMetaQueryHost.QualityWrite.NONE);
            var lifecycle = new LiveQueryHostScenario.Lifecycle<Void>(workerId, (deployment, worker) -> {
                var key = UUID.randomUUID().toString();
                var setup = configuration(deployment, routes);
                LiveMetaQueryHost.verifyWorkerLifecycle(coordinatorId, setup, key,
                        host -> verify(host, worker, workerId, key));
            });
            var scenario = new LiveQueryHostScenario<>(LiveMetaQueryHost.FRAMES.revisionScopeSha256(),
                    LiveMetaQueryHost.CATALOG.revisionScopeSha256(), location.revisionScopeSha256(),
                    location.baseKey(), false, false, false, Optional.empty(), lifecycle);
            RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
        }
        System.out.println("PASS Worker lifecycle " + coordinatorId + " " + workerId);
    }

    static LiveMetaQueryHost.Configuration configuration(LiveQueryHostScenario.Deployment deployment,
            LiveMetaQueryHost.Routes routes) {
        var root = deployment.root();
        var tls = deployment.coordinator();
        var meta = new MetaDeploymentSettings(tls.hostname(), tls.port(), tls.tlsServerName(),
                root.clusterIncarnation(), root.groupId(), root.scopeId(), root.ownerEpoch(),
                root.directoryRevision(), root.authorityEpoch(), tls.rootCa(), tls.certificateChain(),
                tls.privateKey(), tls.peerCertificateSha256());
        var sessions = new MetaSqlSessionSettings(deployment.issuer().certificateChain(), deployment.issuer().privateKey(),
                deployment.provider().certificateChain(), deployment.provider().privateKey(),
                deployment.taskWindow().certificateChain(), deployment.taskWindow().privateKey());
        return new LiveMetaQueryHost.Configuration(deployment.directory(), meta.coordinatorIdentity(deployment.directory()),
                sessions, routes, deployment.enroll());
    }

    private static void verify(CoordinatorBootstrap host, LiveQueryHostScenario.WorkerDeployment deployment,
            String workerId, String internalKey) throws Exception {
        var work = Files.createDirectory(deployment.directory().resolve("worker"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        var ledger = work.resolve("admission");
        Files.createDirectory(work.resolve("shuffle"));
        var yaml = PangrovaConfiguration.fromYaml(LiveWorkerProcess.settings(deployment, work, ledger, workerId,
                internalKey, 0, host.getHttpPort()));
        var config = WorkerConfiguration.from(yaml, yaml.getString(WorkerOptions.COORDINATOR_URL));
        var worker = new WorkerBootstrap(config, event -> {});
        WorkerLease ready;
        try (AutoCloseable shutdown = worker::shutdown) {
            PangrovaWorkerMain.installConfiguredRoles(yaml, worker, Optional.empty());
            var owner = enroll(deployment, workerId, work, ledger, worker);
            assertThat(worker.isStarted()).isTrue();
            assertThat(worker.getTaskManager().getSharedNativeExecutor()).isPresent();
            assertThat(worker.getHttpPort()).isPositive();
            assertThat(worker.getTransportPort()).isPositive();
            var active = await().atMost(Duration.ofSeconds(15))
                    .until(host.getWorkerManager()::getActiveWorkers, members -> !members.isEmpty());
            assertThat(active).hasSize(1);
            var observed = active.get(0);
            assertEquals(workerId, observed.workerId());
            assertEquals(worker.getHttpPort(), observed.httpPort());
            assertEquals(worker.getTransportPort(), observed.resultServerPort());
            assertEquals(worker.getTaskManager().workerExecutionIdentity(), observed.workerExecutionIdentity());
            assertEquals(owner.incarnationId(), observed.workerExecutionIdentity().incarnationId());
            assertEquals(owner.ownershipDomainId(), observed.workerExecutionIdentity().admissionDomainId());
            ready = readLease(deployment, workerId, WorkerLifecycle.WORKER_READY);
            assertEquals(owner.incarnationId(), ready.getFence().getIdentity().getIncarnationId());
        }
        assertFalse(worker.isStarted());
        var retired = readLease(deployment, workerId, WorkerLifecycle.WORKER_RETIRED);
        assertEquals(ready.getFence(), retired.getFence());
        assertEquals(ready.getRegistrationRecordSha256(), retired.getRegistrationRecordSha256());
        await().atMost(Duration.ofSeconds(15)).until(() -> host.getWorkerManager().getActiveWorkers().isEmpty());
    }

    private static ProcessIncarnationStore.Identity enroll(LiveQueryHostScenario.WorkerDeployment deployment,
            String workerId, Path work, Path ledger, WorkerBootstrap worker) throws Exception {
        var starter = ManagedExecutorFactory.newSingleThreadExecutor("worker-lifecycle-start");
        try (AutoCloseable stop = () -> {
            starter.shutdownNow();
            assertTrue(starter.awaitTermination(10, TimeUnit.SECONDS));
        }) {
            var started = starter.submit(worker::start);
            var owner = await().atMost(Duration.ofSeconds(30)).ignoreException(NoSuchFileException.class).until(() -> {
                if (started.isDone()) {
                    started.get();
                    throw new AssertionError("Worker started before enrollment");
                }
                return ProcessIncarnationStore.readPublishedIdentity(ledger);
            }, Objects::nonNull);
            LiveWorkerProcess.enroll(deployment, workerId, work, owner);
            started.get(60, TimeUnit.SECONDS);
            return owner;
        }
    }

    private static WorkerLease readLease(LiveQueryHostScenario.WorkerDeployment deployment, String workerId,
            WorkerLifecycle expected) {
        try (var observer = new MetaClient(deployment.worker())) {
            var route = deployment.registry();
            var reply = observer.getWorker(route, GetWorkerRequest.newBuilder()
                    .setRoute(MetaWireCodec.encodeRoute(route)).setWorkerId(workerId)
                    .setAbsoluteDeadline(MetaWireCodec.encodeInstant(
                            MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5)))).build());
            assertTrue(reply.hasObservation() && reply.getObservation().hasMember(), reply.getResultCase()::name);
            var member = reply.getObservation().getMember();
            var lease = member.getLease();
            assertEquals(expected, lease.getLifecycle());
            assertEquals(workerId, lease.getFence().getIdentity().getWorkerId());
            assertEquals(member.getRegistration().getIdentity(), lease.getFence().getIdentity());
            return lease;
        }
    }
}
