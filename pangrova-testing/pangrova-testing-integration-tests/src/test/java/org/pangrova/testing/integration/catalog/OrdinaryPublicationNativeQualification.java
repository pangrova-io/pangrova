package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.dataset.OrdinaryPublicationControl;
import org.pangrova.worker.dataset.NativeDatasetControlService;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.task.TaskLifecycleMetrics;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.TaskManagerContext;
import org.pangrova.worker.task.memory.MemoryRefs;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Isolated real Worker JVM: original PG-issued task → Velox → two OSS versions → native final metadata candidate. */
public final class OrdinaryPublicationNativeQualification {
    private OrdinaryPublicationNativeQualification() {}

    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]).toRealPath();
        Path caFile = directory.resolve("oss-test-ca.pem");
        if (!caFile.toString().equals(System.getenv("PANGROVA_NATIVE_OSS_CA_BUNDLE"))) {
            throw new IllegalStateException("Private deployment-owned qualification CA is required");
        }
        // The isolated JVM must actually load the same linked classifier verified by this Runner.
        var hash = org.pangrova.common.crypto.Sha256Digests.sha256();
        var loader = org.pangrova.worker.jni.NativeLibraryLoader.class.getClassLoader();
        try (var input = java.util.Objects.requireNonNull(
                loader.getResourceAsStream("META-INF/native/linux/x86_64/libpangrova_native.so"));
                var verified = new java.security.DigestInputStream(input, hash)) {
            verified.transferTo(java.io.OutputStream.nullOutputStream());
        }
        assertThat(java.util.HexFormat.of().formatHex(hash.digest())).isEqualTo(args[1]);
        var db = MigratedPostgres.create();
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        try (var ca = new TestTlsAuthority(directory)) {
            Files.copy(ca.root(), caFile);
            try (var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(ca.root(),
                    ca.issue("ordinary-oss", "localhost", false)), bytes -> {
                        var crc = new com.aliyun.sdk.service.oss2.hash.CRC64();
                        crc.update(bytes, 0, bytes.length);
                        return crc.getValue();
                    }, com.aliyun.sdk.service.oss2.utils.Md5Utils::md5AsBase64);
                    var nativeWorker = new ActualNativeTaskFixture(org.pangrova.worker.function.NativeFunctionConfig.DISABLED,
                            directory.resolve("native-admission"), Files.createDirectory(directory.resolve("native-spill")))) {
                var process = nativeWorker.admissionIncarnation().identity();
                var worker = new LanceOrdinaryFileOwnerIntegrationTest.Worker("ordinary-worker",
                        WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(process.ownershipDomainId())
                                .setIncarnationId(process.incarnationId()).build());
                var trust = TestHttpsEndpoint.trustContext(ca.root());
                var physical = new org.pangrova.coordinator.metadata.OrdinaryPublicationStorage(
                        secret -> { throw new IllegalArgumentException("Unknown qualification secret"); },
                        () -> new org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider(
                                new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"), trust));
                var original = LanceOrdinaryFileOwnerIntegrationTest.original(db, wire.endpoint(), worker,
                        OrdinaryPublicationNativeProducer::physicalFence, OrdinaryPublicationNativeProducer.inputPlan(),
                        192L * 1024 * 1024, physical);
                var enrollment = new WorkerRegistrationIdentity(worker.id(), process.ownershipDomainId(), process.incarnationId());
                try (var control = new OrdinaryFileCustodyTestTransport(ca, new JdbcWorkerRegistry(db), enrollment,
                        original.exchange()); var deployment = new Deployment(original.descriptor())) {
                    var task = TaskRequest.parseFrom(original.task().task());
                    var fragment = OrdinaryPublicationNativeProducer.run(nativeWorker, deployment.catalogs, control.reporter(), task);
                    var prepared = LanceOrdinaryFileOwnerIntegrationTest.prepareOriginal(db, original, task, fragment, control);
                    var proof = prepared.proof();
                    for (var winner : proof.publication().winners()) {
                        for (var receipt : List.of(winner.data(), winner.transaction())) {
                            String path = "/bucket/" + receipt.revision().objectKey();
                            var stored = wire.historicalObject(path, receipt.revision().versionId()).orElseThrow();
                            assertThat(stored.bytes()).isEqualTo(receipt.revision().sizeBytes());
                            assertThat(stored.sha256()).isEqualTo(receipt.sha256());
                        }
                    }
                    assertThat(wire.requests().stream().filter(r -> r.method().equals("PUT"))).hasSize(2);
                    wire.clearRequests();
                    var candidateRef = new java.util.concurrent.atomic.AtomicReference<org.pangrova.protocol.http.OrdinaryInitialCandidate>();
                    var resources = new ResourceManager(nativeWorker.arbitrator(),
                            new ThreadBudgetTracker(4, 2, 1), new SpillManager());
                    var memory = NativeRuntime.activeAllocationListener();
                    try (var manager = new TaskManager(new TaskManagerContext(control.reporter(), nativeWorker.executor(),
                            new MemoryRefs(resources, nativeWorker.nodePool(), null), nativeWorker.transports(),
                            java.util.concurrent.Executors.newSingleThreadExecutor()), worker.id(), 0.0,
                            nativeWorker.admissionIncarnation(), TaskLifecycleMetrics.disabled());
                            var publication = new OrdinaryPublicationControl(worker.id(), manager.workerExecutionIdentity().toProto(),
                                    () -> URI.create("http://worker:8081/v1/native-dataset/control"),
                                    control.reporter().ordinaryPublicationTransport().orElseThrow(), (request, envelope, local) -> {
                                        var actual = OrdinaryPublicationControl.nativeCandidate(request, envelope, local);
                                        assertThat(OrdinaryPublicationWire.requireCandidate(actual).getRows()).isEqualTo(fragment.getRowsWritten());
                                        assertThat(actual.getManifest().isEmpty()).isFalse();
                                        assertThat(actual.getTransaction().isEmpty()).isFalse();
                                        candidateRef.set(actual);
                                        var reads = wire.requests().stream().filter(r -> r.method().equals("GET")).toList();
                                        for (var winner : proof.publication().winners()) {
                                            for (var file : List.of(winner.data(), winner.transaction())) {
                                                assertThat(reads).anyMatch(r -> r.path().equals("/bucket/" + file.revision().objectKey())
                                                        && r.query().equals("versionId=" + file.revision().versionId()));
                                            }
                                        }
                                        assertThat(wire.requests().stream().filter(r -> r.method().equals("PUT"))).isEmpty();
                                        return actual;
                                    }, memory)) {
                        manager.requireControlEpochHandshake();
                        manager.observeControlEpoch(task.getAttempt().getControlEpoch());
                        manager.verifyExecutionOwnerForControl(task.getAttempt().getQueryOrJobId(), task.getAttempt().getExecutionOwner());
                        var service = new NativeDatasetControlService(manager, deployment.catalogs, memory, publication);
                        var command = org.pangrova.protocol.v2.RuntimeCommand.newBuilder()
                                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                                .setCommandType(org.pangrova.protocol.v2.RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE)
                                .setPayload(com.google.protobuf.Any.pack(prepared.request())).build();
                        var response = org.pangrova.protocol.v2.RuntimeCommandResponse.parseFrom(
                                service.execute(command.toByteString().newInput()));
                        assertThat(response.getSuccess()).isTrue();
                        var receipt = response.getPayload().unpack(PrepareDistributedWriteResult.class);
                        assertThat(receipt.getSdkJoined()).isTrue();
                        assertThat(receipt.getInvocationId()).isEqualTo(prepared.request().getInvocationId());
                        assertThat(receipt.getOutcome()).isEqualTo(
                                org.pangrova.protocol.v2.WritePreparationOutcome.WRITE_PREPARATION_OUTCOME_PREPARED);
                    }
                    var candidate = java.util.Objects.requireNonNull(candidateRef.get());
                    var reservation = proof.publication().reservation();
                    var sealed = original.catalog().preparedOrdinaryPublication(reservation).orElseThrow();
                    assertThat(sealed.rows()).isEqualTo(fragment.getRowsWritten());
                    assertThat(wire.requests().stream().filter(r -> r.method().equals("PUT"))).hasSize(2);
                    var accepted = org.pangrova.connector.lance.OrdinaryPublicationAcceptanceProbe.acceptAndReopen(
                            original.catalog(), original.output(), reservation, sealed, fragment.getRowsWritten());
                    assertThat(accepted.version()).isEqualTo(1L);
                    var finals = org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Candidate.from(candidate)
                            .outputs(proof.publication());
                    for (var output : finals) {
                        String objectPath = URI.create(reservation.base().datasetUri() + "/" + output.relativePath()).getPath();
                        var observed = wire.currentObjects().stream().filter(value -> value.path().equals("/bucket" + objectPath))
                                .findFirst().orElseThrow();
                        var stored = wire.historicalObject(observed.path(), observed.version()).orElseThrow();
                        assertThat(stored.bytes()).isEqualTo(output.bytes());
                        assertThat(stored.sha256()).isEqualTo(output.sha256());
                    }
                    assertThat(accepted.manifestSha256()).containsExactly(candidate.getManifestSha256().toByteArray());
                    assertThat(wire.requests().stream().filter(r -> r.method().equals("PUT"))).hasSize(2);
                    try (var provider = new org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider(
                            new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"), trust)) {
                        var members = proof.publication().winners().stream()
                                .map(org.pangrova.protocol.catalog.LanceOrdinaryPublication.Winner::data).toList();
                        OrdinaryAcceptedReadQualification.verify(original.catalog(), accepted, members,
                                original.location(), provider.accessor(original.location().profile()),
                                directory.resolve("accepted-read-oracle"));
                    }
                    // Private SDK observation only; no new provider object or publication is issued.
                    assertThat(wire.requests().stream().filter(r -> r.method().equals("PUT"))).hasSize(2);
                }
            }
        }
    }

    /** Trusted catalog deployment transport fixture; the Worker loads its actual registered connector and local lease. */
    private static final class Deployment implements AutoCloseable {
        private final HttpServer server;
        private final WorkerCatalogRuntime catalogs;

        Deployment(CatalogDescriptor descriptor) throws Exception {
            String token = UUID.randomUUID().toString();
            var response = new CatalogDeploymentResponse(descriptor.name(), descriptor.provider(),
                    descriptor.incarnationId(), descriptor.revision(), descriptor.properties(),
                    descriptor.allowedTenants(), descriptor.storageContract());
            byte[] body = JsonMapperFactory.create().writeValueAsBytes(response);
            server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/v1/internal/catalog-deployments/lake", exchange -> {
                try (exchange) {
                    if (!("Bearer " + token).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                        exchange.sendResponseHeaders(403, -1);
                        return;
                    }
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                }
            });
            server.start();
            try {
                catalogs = WorkerCatalogRuntime.discover("http://localhost:" + server.getAddress().getPort(), token,
                        getClass().getClassLoader(), Optional.empty(), true);
            } catch (RuntimeException | Error failure) {
                server.stop(0);
                throw failure;
            }
        }

        @Override public void close() {
            try {
                catalogs.close();
            } finally {
                server.stop(0);
            }
        }
    }
}
