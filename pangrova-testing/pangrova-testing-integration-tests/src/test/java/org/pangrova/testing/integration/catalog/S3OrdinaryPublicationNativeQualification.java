package org.pangrova.testing.integration.catalog;

import com.google.protobuf.Any;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.connector.lance.LanceColumn;
import org.pangrova.connector.lance.OrdinaryPublicationAcceptanceProbe;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.IntegerType;
import org.pangrova.types.primitive.BigIntType;
import org.pangrova.worker.dataset.NativeDatasetControlService;
import org.pangrova.worker.dataset.OrdinaryPublicationControl;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.pangrova.worker.jni.NativeLibraryLoader;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.task.TaskLifecycleMetrics;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.TaskManagerContext;
import org.pangrova.worker.task.memory.MemoryRefs;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual same Runner Worker Native → official S3 exact versions → original CAS and historical SDK reads. */
public final class S3OrdinaryPublicationNativeQualification {
    private static final long MIB = 1024 * 1024;
    private static final long NATIVE_MEMORY = 192 * MIB;

    private S3OrdinaryPublicationNativeQualification() {}

    /** Only the isolated child configured by the same Runner qualification may run this test. */
    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]).toRealPath();
        Path caFile = directory.resolve("s3-test-ca.pem");
        assertThat(System.getenv("PANGROVA_NATIVE_S3_CA_BUNDLE")).isEqualTo(caFile.toString());
        var hash = Sha256Digests.sha256();
        try (var resource = java.util.Objects.requireNonNull(NativeLibraryLoader.class.getClassLoader()
                    .getResourceAsStream(args[3]));
                var input = new java.security.DigestInputStream(resource, hash)) {
            input.transferTo(java.io.OutputStream.nullOutputStream());
        }
        assertThat(HexFormat.of().formatHex(hash.digest())).isEqualTo(args[1]);
        try (var authority = IndexQualificationAuthority.open(directory);
                var wire = new S3VersionedMultipartFixture(directory, "bucket", "123456789012")) {
            wire.copyTrustAnchor(caFile);
            try (var trust = wire.trustInIsolatedJvm();
                    var nativeWorker = new ActualNativeTaskFixture(NativeFunctionConfig.DISABLED,
                        directory.resolve("native-admission"),
                        Files.createDirectory(directory.resolve("native-spill")))) {
                if (args[2].startsWith("s3-official-")) {
                    verifyOfficialGenerations(authority, wire, nativeWorker, directory, args[2].equals("s3-official-vector"));
                } else {
                    int scalarSegments = switch (args[2]) {
                        case "s3-index" -> 1;
                        case "s3-index-sdk-three" -> 3;
                        case "s3-index-sdk-residual" -> 2;
                        default -> 0;
                    };
                    verifyGenerations(authority, wire, nativeWorker, directory, scalarSegments,
                            args[2].equals("s3-index-sdk-residual"));
                }
            }
        }
    }

    private static void verifyGenerations(IndexQualificationAuthority authority, S3VersionedMultipartFixture wire,
            ActualNativeTaskFixture nativeWorker, Path directory, int scalarSegments, boolean residual)
            throws Exception {
        boolean scalar = scalarSegments != 0;
        var process = nativeWorker.admissionIncarnation().identity();
        var worker = new LanceOrdinaryFileOwnerIntegrationTest.Worker("ordinary-s3-worker",
                WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(process.ownershipDomainId())
                        .setIncarnationId(process.incarnationId()).build());
        var enrollment = new WorkerRegistrationIdentity(worker.id(), process.ownershipDomainId(),
                process.incarnationId());
        authority.ordinary().enroll(enrollment);
        var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture"));
        var storage = new OrdinaryPublicationStorage(
                secret -> { throw new IllegalArgumentException("Unknown original S3 qualification secret"); },
                () -> new S3ObjectStoreAccessorProvider(credentials, Set.of(), Set.of(wire.endpoint())));
        var input = OrdinaryPublicationNativeProducer.INITIAL_ROWS;
        var columns = scalar
                ? List.of(new LanceColumn("id", PangrovaType.BIGINT, BigIntType.INSTANCE.getTypeSignature()))
                : List.of(new LanceColumn("id", PangrovaType.INTEGER, IntegerType.INSTANCE.getTypeSignature()));
        var original = LanceOrdinaryFileOwnerIntegrationTest.original(authority, wire.endpoint(), worker,
                scalar ? OrdinaryPublicationNativeProducer::i64PhysicalFence
                        : OrdinaryPublicationNativeProducer::physicalFence,
                inputPlan(input, scalar), NATIVE_MEMORY, storage, Duration.ofMinutes(10),
                new NativeDatasetFileLimits(MIB, MIB, 32 * 1024, 2), columns, StorageType.S3);
        try (var ca = new TestTlsAuthority(directory);
                var control = new OrdinaryFileCustodyTestTransport(ca, authority.registry(), enrollment,
                        original.exchange());
                var deployment = new OrdinaryPublicationNativeQualification.Deployment(original.descriptor())) {
            NativeRuntime.nativeRegisterWriter(deployment.writer());
            var resources = new ResourceManager(nativeWorker.arbitrator(),
                    new ThreadBudgetTracker(4, 2, 1), new SpillManager());
            try (var manager = new TaskManager(new TaskManagerContext(control.reporter(), nativeWorker.executor(),
                    new MemoryRefs(resources, nativeWorker.nodePool(), null), nativeWorker.transports(),
                    Executors.newSingleThreadExecutor()), worker.id(), nativeWorker.admissionIncarnation(),
                    TaskLifecycleMetrics.disabled())) {
                manager.requireControlEpochHandshake();
                var cohort = new Cohort(authority, wire, nativeWorker, deployment, manager, scalar);
                var first = publish(cohort, original, control, input, Optional.empty());
                assertThat(first.snapshot().version()).isOne();
                verifyRead(cohort, original, first, credentials, directory.resolve("first"));
                var nextInput = OrdinaryPublicationNativeProducer.APPENDED_ROWS;
                var append = LanceOrdinaryFileOwnerIntegrationTest.appendOriginal(authority, original, first.snapshot(),
                        worker, inputPlan(nextInput, scalar), NATIVE_MEMORY, storage);
                try (var nextCa = new TestTlsAuthority(directory);
                        var nextControl = new OrdinaryFileCustodyTestTransport(nextCa, authority.registry(),
                                enrollment, append.exchange())) {
                    var second = publish(cohort, append, nextControl, nextInput, Optional.of(first));
                    assertThat(second.snapshot().version()).isEqualTo(2);
                    assertThat(second.members()).containsAll(first.members()).hasSize(2);
                    verifyRead(cohort, append, second, credentials, directory.resolve("second"));
                    verifyRead(cohort, append, first, credentials, directory.resolve("history"));
                    if (scalarSegments == 3 || residual) {
                        var thirdInput = residual ? List.of(17, 100, 102) : List.of(100, 101, 102);
                        var thirdAppend = LanceOrdinaryFileOwnerIntegrationTest.appendOriginal(authority, append,
                                second.snapshot(), worker, inputPlan(thirdInput, true), NATIVE_MEMORY, storage);
                        try (var thirdCa = new TestTlsAuthority(directory);
                                var thirdControl = new OrdinaryFileCustodyTestTransport(thirdCa,
                                        authority.registry(), enrollment, thirdAppend.exchange())) {
                            var third = publish(cohort, thirdAppend, thirdControl, thirdInput, Optional.of(second));
                            assertThat(third.snapshot().version()).isEqualTo(3);
                            assertThat(third.members()).containsAll(second.members()).hasSize(3);
                            ScalarIndexSameRunnerQualification.verify(authority, wire, deployment, nativeWorker, manager,
                                    thirdAppend, third.members(), third.rows(), credentials, directory,
                                    scalarSegments, residual);
                        }
                    } else if (scalar) {
                        ScalarIndexSameRunnerQualification.verify(authority, wire, deployment, nativeWorker, manager, append,
                                second.members(), second.rows(), credentials, directory, scalarSegments, false);
                    }
                }
            }
        }
    }

    private static void verifyOfficialGenerations(IndexQualificationAuthority authority, S3VersionedMultipartFixture wire,
            ActualNativeTaskFixture nativeWorker, Path directory, boolean vector) throws Exception {
        var process = nativeWorker.admissionIncarnation().identity();
        var worker = new LanceOrdinaryFileOwnerIntegrationTest.Worker("ordinary-s3-worker",
                WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(process.ownershipDomainId())
                        .setIncarnationId(process.incarnationId()).build());
        var enrollment = new WorkerRegistrationIdentity(worker.id(), process.ownershipDomainId(),
                process.incarnationId());
        authority.ordinary().enroll(enrollment);
        var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture"));
        var storage = new OrdinaryPublicationStorage(
                secret -> { throw new IllegalArgumentException("Unknown original S3 qualification secret"); },
                () -> new S3ObjectStoreAccessorProvider(credentials, Set.of(), Set.of(wire.endpoint())));
        var firstInput = OfficialIndexTestSource.rows(0, OfficialIndexTestSource.MIDPOINT);
        var secondInput = OfficialIndexTestSource.rows(OfficialIndexTestSource.MIDPOINT, OfficialIndexTestSource.ROWS);
        var firstPlan = OfficialIndexTestSource.plan(firstInput, vector);
        var secondPlan = OfficialIndexTestSource.plan(secondInput, vector);
        var original = LanceOrdinaryFileOwnerIntegrationTest.original(authority, wire.endpoint(), worker,
                descriptor -> OfficialIndexTestSource.physicalFence(descriptor, vector), firstPlan,
                NATIVE_MEMORY, storage, Duration.ofMinutes(10),
                new NativeDatasetFileLimits(MIB, MIB, 32 * 1024, 2),
                OfficialIndexTestSource.columns(vector), StorageType.S3);
        try (var ca = new TestTlsAuthority(directory);
                var control = new OrdinaryFileCustodyTestTransport(ca, authority.registry(), enrollment,
                        original.exchange());
                var deployment = new OrdinaryPublicationNativeQualification.Deployment(original.descriptor())) {
            NativeRuntime.nativeRegisterWriter(deployment.writer());
            var resources = new ResourceManager(nativeWorker.arbitrator(),
                    new ThreadBudgetTracker(4, 2, 1), new SpillManager());
            try (var manager = new TaskManager(new TaskManagerContext(control.reporter(), nativeWorker.executor(),
                    new MemoryRefs(resources, nativeWorker.nodePool(), null), nativeWorker.transports(),
                    Executors.newSingleThreadExecutor()), worker.id(), nativeWorker.admissionIncarnation(),
                    TaskLifecycleMetrics.disabled())) {
                manager.requireControlEpochHandshake();
                var cohort = new Cohort(authority, wire, nativeWorker, deployment, manager, true);
                var first = publish(cohort, original, control, firstInput, Optional.empty(), firstPlan);
                assertThat(first.snapshot().version()).isOne();
                var append = LanceOrdinaryFileOwnerIntegrationTest.appendOriginal(authority, original, first.snapshot(),
                        worker, secondPlan, NATIVE_MEMORY, storage);
                try (var nextCa = new TestTlsAuthority(directory);
                        var nextControl = new OrdinaryFileCustodyTestTransport(nextCa, authority.registry(),
                                enrollment, append.exchange());
                        var provider = new S3ObjectStoreAccessorProvider(credentials)) {
                    var second = publish(cohort, append, nextControl, secondInput, Optional.of(first), secondPlan);
                    assertThat(second.snapshot().version()).isEqualTo(2);
                    assertThat(second.members()).containsAll(first.members()).hasSize(2);
                    var objects = provider.accessor(original.location().profile());
                    OfficialIndexTestSource.verifyOriginal(
                        (SourceExactClosureAuthority) original.catalog(), first.snapshot(), first.members(),
                            original.location(), objects, directory.resolve("official-first"), first.rows(), vector);
                    OfficialIndexSameRunnerQualification.verify(authority, wire, deployment, nativeWorker, manager, append,
                            second.snapshot(), second.members(), second.rows(), credentials, directory, vector);
                }
            }
        }
    }

    private static io.substrait.proto.Plan inputPlan(List<Integer> rows, boolean scalar) {
        return scalar ? OrdinaryPublicationNativeProducer.i64InputPlan(rows)
                : OrdinaryPublicationNativeProducer.inputPlan(rows);
    }

    private record Cohort(IndexQualificationAuthority authority, S3VersionedMultipartFixture wire, ActualNativeTaskFixture nativeWorker,
            OrdinaryPublicationNativeQualification.Deployment deployment, TaskManager manager,
            boolean scalar) {}

    private record Accepted(AcceptedSourceSnapshot snapshot, List<ExactReceipt> members, List<Integer> rows) {}

    private static Accepted publish(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            OrdinaryFileCustodyTestTransport control, List<Integer> input, Optional<Accepted> base)
            throws Exception {
        return publish(cohort, original, control, input, base, inputPlan(input, cohort.scalar()));
    }

    private static Accepted publish(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            OrdinaryFileCustodyTestTransport control, List<Integer> input, Optional<Accepted> base,
            io.substrait.proto.Plan actualPlan) throws Exception {
        int firstCall = cohort.wire().requests().size();
        var task = TaskRequest.parseFrom(original.task().task());
        var priorManifest = base.map(value -> ((SourceExactClosureAuthority) original.catalog()).acceptedExactClosure(value.snapshot())
                .orElseThrow().manifest());
        var fragment = OrdinaryPublicationNativeProducer.run(cohort.nativeWorker(), cohort.deployment().catalogs(),
                control.reporter(), cohort.deployment().writer(), task,
                actualPlan, input.size());
        priorManifest.ifPresent(manifest -> exactRead(cohort, manifest, firstCall));
        var prepared = LanceOrdinaryFileOwnerIntegrationTest.prepareOriginal(cohort.authority(), original, task,
                fragment, control);
        var publication = prepared.proof().publication();
        assertThat(publication.baseManifest()).isEqualTo(priorManifest);
        assertThat(publication.appendedRows()).isEqualTo(input.size());
        for (var winner : publication.winners()) {
            assertThat(winner.data()).hasSize(1);
            winner.data().forEach(data -> stored(cohort, data));
            stored(cohort, winner.transaction());
        }
        assertThat(puts(cohort, firstCall)).isEqualTo(2);
        int finalCall = cohort.wire().requests().size();
        var nativeCandidate = finalCandidate(cohort, control, prepared, task, finalCall);
        var reservation = publication.reservation();
        var sealed = original.files().preparedOrdinaryPublication(reservation).orElseThrow();
        var accepted = OrdinaryPublicationAcceptanceProbe.acceptAndReopen(original.catalog(), original.output(),
                reservation, sealed, fragment.getRowsWritten());
        assertThat(accepted.version()).isEqualTo(base.map(value -> value.snapshot().version() + 1).orElse(1L));
        for (var output : LanceOrdinaryFinalObjects.Candidate.from(nativeCandidate).outputs(publication)) {
            String key = URI.create(reservation.base().datasetUri() + "/" + output.relativePath()).getPath()
                    .substring(1);
            var observed = cohort.wire().currentObjects().stream().filter(value -> value.key().equals(key))
                    .findFirst().orElseThrow();
            var stored = cohort.wire().historicalObject(key, observed.version()).orElseThrow();
            assertThat(stored.bytes()).isEqualTo(output.bytes());
            assertThat(stored.sha256()).isEqualTo(output.sha256());
        }
        assertThat(accepted.manifestSha256()).containsExactly(nativeCandidate.getManifestSha256().toByteArray());
        assertThat(puts(cohort, finalCall)).isEqualTo(2);
        var members = new ArrayList<ExactReceipt>();
        var rows = new ArrayList<Integer>();
        base.ifPresent(prior -> {
            members.addAll(prior.members());
            rows.addAll(prior.rows());
        });
        members.addAll(publication.winners().stream().flatMap(winner -> winner.data().stream()).toList());
        rows.addAll(input);
        assertThat(publication.rows()).isEqualTo(rows.size());
        return new Accepted(accepted, List.copyOf(members), List.copyOf(rows));
    }

    private static OrdinaryInitialCandidate finalCandidate(Cohort cohort, OrdinaryFileCustodyTestTransport control,
            LanceOrdinaryFileOwnerIntegrationTest.Prepared prepared, TaskRequest task, int phase) throws Exception {
        var candidate = new AtomicReference<OrdinaryInitialCandidate>();
        var manager = cohort.manager();
        var original = prepared.proof().publication();
        var memory = NativeRuntime.activeAllocationListener();
        try (var owner = new OrdinaryPublicationControl(prepared.request().getOrdinaryTargetWorkerId(),
                manager.workerExecutionIdentity().toProto(),
                () -> URI.create("http://worker:8081/v1/native-dataset/control"),
                control.reporter().ordinaryPublicationTransport().orElseThrow(), (request, proof, local) -> {
                    var actual = OrdinaryPublicationControl.nativeCandidate(request, proof, local);
                    assertThat(actual.getRows()).isEqualTo(original.rows());
                    assertThat(actual.getManifest()).isNotEmpty();
                    assertThat(actual.getTransaction()).isNotEmpty();
                    for (var winner : original.winners()) {
                        winner.data().forEach(receipt -> exactRead(cohort, receipt, phase));
                        exactRead(cohort, winner.transaction(), phase);
                    }
                    original.baseManifest().ifPresent(receipt -> exactRead(cohort, receipt, phase));
                    assertThat(puts(cohort, phase)).isZero();
                    candidate.set(actual);
                    return actual;
                }, memory)) {
            manager.observeControlEpoch(task.getAttempt().getControlEpoch());
            manager.verifyExecutionOwnerForControl(task.getAttempt().getQueryOrJobId(),
                    task.getAttempt().getExecutionOwner());
            var service = new NativeDatasetControlService(manager, cohort.deployment().catalogs(), memory, owner);
            var command = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE)
                    .setPayload(Any.pack(prepared.request())).build();
            var response = RuntimeCommandResponse.parseFrom(service.execute(command.toByteString().newInput()));
            assertThat(response.getSuccess()).isTrue();
            var receipt = response.getPayload().unpack(PrepareDistributedWriteResult.class);
            assertThat(receipt.getSdkJoined()).isTrue();
            assertThat(receipt.getInvocationId()).isEqualTo(prepared.request().getInvocationId());
        }
        return java.util.Objects.requireNonNull(candidate.get());
    }

    private static void verifyRead(Cohort cohort, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            Accepted accepted, StaticCredentialsProvider credentials, Path path) throws Exception {
        int phase = cohort.wire().requests().size();
        try (var provider = new S3ObjectStoreAccessorProvider(credentials)) {
            var objects = provider.accessor(original.location().profile());
            if (cohort.scalar()) {
                OrdinaryAcceptedReadQualification.verifyI64(
                        (SourceExactClosureAuthority) original.catalog(), accepted.snapshot(), accepted.members(),
                        original.location(), objects, path, accepted.rows());
            } else {
                OrdinaryAcceptedReadQualification.verify(
                        (SourceExactClosureAuthority) original.catalog(), accepted.snapshot(), accepted.members(),
                        original.location(), objects, path, accepted.rows());
            }
        }
        assertThat(puts(cohort, phase)).isZero();
    }

    private static void stored(Cohort cohort, ExactReceipt receipt) {
        try {
            var actual = cohort.wire().historicalObject(receipt.revision().objectKey(),
                    receipt.revision().versionId()).orElseThrow();
            assertThat(actual.bytes()).isEqualTo(receipt.revision().sizeBytes());
            assertThat(actual.sha256()).isEqualTo(receipt.sha256());
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private static long puts(Cohort cohort, int first) {
        return requests(cohort, first).stream().filter(request -> request.method().equals("PUT")).count();
    }

    private static List<S3VersionedMultipartFixture.Request> requests(Cohort cohort, int first) {
        var all = cohort.wire().requests();
        return all.subList(first, all.size());
    }

    private static void exactRead(Cohort cohort, ExactReceipt expected, int first) {
        assertThat(requests(cohort, first)).anyMatch(request -> request.method().equals("GET")
                && request.path().equals("/bucket/" + expected.revision().objectKey())
                && request.query().contains("versionId=" + expected.revision().versionId()));
    }
}
