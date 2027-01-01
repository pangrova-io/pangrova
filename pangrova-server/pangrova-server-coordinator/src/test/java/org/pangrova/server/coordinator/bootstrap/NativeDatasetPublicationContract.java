package org.pangrova.server.coordinator.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryTerminalWinners.WinningSidecar;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.testing.testkit.runtime.PackagedRuntimeArtifacts;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * No SQL repository or stub Worker: each original write traverses the public SQL API and the
 * enrolled JNI runtime.
 */
public final class NativeDatasetPublicationContract {
    private static final String USER = "PANGROVA_NATIVE_DATASET_TEST_S3_USER";
    private static final String PASSWORD = "PANGROVA_NATIVE_DATASET_TEST_S3_SECRET";
    private static final Duration CALL = Duration.ofSeconds(8);

    private NativeDatasetPublicationContract() {}

    static void run(Path dir, boolean append) throws Exception {
        PackagedRuntimeArtifacts.fromRequiredProperties();
        var command =
                new ArrayList<>(
                        List.of(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-ea",
                                "-XX:ActiveProcessorCount=2",
                                "--add-opens=java.base/java.nio=ALL-UNNAMED"));
        for (String property :
                List.of(
                        "pangrova.e2e.local.lib-dir",
                        "pangrova.e2e.local.native-lib",
                        "pangrova.e2e.local.jar-manifest",
                        "pangrova.e2e.local.isolated-connector-candidate",
                        "pangrova.e2e.image-id",
                        "pangrova.e2e.local.image-provenance",
                        "pangrova.e2e.local.source-commit",
                        "pangrova.e2e.dataset.test-source",
                        "pangrova.meta.server.bin",
                        "pangrova.meta.fixture.classpath",
                        "pangrova.lance.fixture.tool",
                        "pangrova.test.minio-image")) {
            var value = System.getProperty(property);
            if (value != null) command.add("-D" + property + "=" + value);
        }
        command.addAll(
                List.of(
                        "-cp",
                        System.getProperty(
                                "surefire.test.class.path", System.getProperty("java.class.path")),
                        NativeDatasetPublicationContract.class.getName(),
                        dir.toRealPath().toString(),
                        append ? "append" : "create"));
        Path log =
                Files.createTempFile(
                        dir,
                        "native-dataset-",
                        ".log",
                        PosixFilePermissions.asFileAttribute(
                                PosixFilePermissions.fromString("rw-------")));
        var builder =
                new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
        // Ephemeral credentials belong solely to this fresh test warehouse and are never stored in
        // the catalog.
        builder.environment().put(USER, "dataset-" + UUID.randomUUID());
        builder.environment().put(PASSWORD, UUID.randomUUID().toString());
        var p = builder.start();
        try {
            if (!p.waitFor(12, TimeUnit.MINUTES) || p.exitValue() != 0)
                throw new IOException(
                        "Original Native Dataset contract failed; inspect the private test"
                                + " diagnostics: "
                                + log);
        } finally {
            if (p.isAlive()) {
                p.destroy();
                if (!p.waitFor(10, TimeUnit.SECONDS)) {
                    p.destroyForcibly();
                    p.waitFor(10, TimeUnit.SECONDS);
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !(args[1].equals("create") || args[1].equals("append")))
            throw new IllegalArgumentException();
        var dir = Path.of(args[0]).toRealPath();
        String u = java.util.Objects.requireNonNull(System.getenv(USER)),
                s = java.util.Objects.requireNonNull(System.getenv(PASSWORD));
        try (var server =
                MinioContainer.create()
                        .withEnv("MINIO_ROOT_USER", u)
                        .withEnv("MINIO_ROOT_PASSWORD", s)
                        .withCommand("server", "/data")) {
            server.start();
            var endpoint =
                    URI.create("http://" + server.getHost() + ":" + server.getMappedPort(9000));
            var bucket = "dataset-" + UUID.randomUUID();
            var transport = new CheckedPrepareTransport();
            try (var store =
                            S3Client.builder()
                                    .endpointOverride(endpoint)
                                    .region(Region.US_EAST_1)
                                    .credentialsProvider(
                                            StaticCredentialsProvider.create(
                                                    AwsBasicCredentials.create(u, s)))
                                    .serviceConfiguration(
                                            S3Configuration.builder()
                                                    .pathStyleAccessEnabled(true)
                                                    .build())
                                    .build();
                    var original = PackagedDatasetWorker.start(dir, transport);
                    var meta =
                            NativeCatalogFixtures.open(
                                    dir.resolve("native"),
                                    original.live(),
                                    original.roster(),
                                    () ->
                                            new NativeDatasetControlClient(
                                                    original.live().nativeControlSecret()));
                    var sql = new NativeDatasetPublicSql(original.live())) {
                store.createBucket(r -> r.bucket(bucket));
                store.putBucketVersioning(
                        r ->
                                r.bucket(bucket)
                                        .versioningConfiguration(
                                                c -> c.status(BucketVersioningStatus.ENABLED)));
                assertThat(store.getBucketVersioning(r -> r.bucket(bucket)).status())
                        .isEqualTo(BucketVersioningStatus.ENABLED);
                var descriptor =
                        original.live()
                                .deploy(
                                        new CatalogDescriptor(
                                                "lake",
                                                CatalogType.CONNECTOR,
                                                "lance",
                                                CatalogState.ACTIVE,
                                                Map.of(
                                                        "warehouse",
                                                        "s3://" + bucket + "/warehouse",
                                                        "native.storage.s3.endpoint",
                                                        endpoint.toString(),
                                                        "native.storage.s3.region",
                                                        "us-east-1",
                                                        "native.storage.s3.path-style-access",
                                                        "true",
                                                        "native.storage.s3.tls-enabled",
                                                        "false",
                                                        "native.storage.s3.access-key",
                                                        "${ENV:" + USER + "}",
                                                        "native.storage.s3.secret-key",
                                                        "${ENV:" + PASSWORD + "}"),
                                                "",
                                                Set.of("tenant")));
                sql.command("CREATE SCHEMA IF NOT EXISTS lake.db", UUID.randomUUID().toString());
                sql.command("CREATE TABLE lake.db.docs (id INTEGER)", UUID.randomUUID().toString());
                var declaration = read(original.live(), descriptor);
                assertThat(declaration.observed().version()).isZero();
                assertThat(declaration.observed().rows()).isZero();
                assertThat(declaration.observed().parent()).isEmpty();
                assertThat(declaration.observed().schema().toByteArray())
                        .containsExactly(NativeDatasetMetaSchemaCheck.fingerprint(dir));
                assertThat(inventory(store, bucket)).isEmpty();
                transport.storage = () -> inventory(store, bucket);
                var first =
                        write(
                                original,
                                sql,
                                meta,
                                descriptor,
                                store,
                                bucket,
                                declaration,
                                "INSERT INTO lake.db.docs VALUES (17)",
                                1);
                if (args[1].equals("append")) {
                    var next =
                            write(
                                    original,
                                    sql,
                                    meta,
                                    descriptor,
                                    store,
                                    bucket,
                                    first.selected(),
                                    "INSERT INTO lake.db.docs VALUES (31)",
                                    2);
                    assertThat(next.selected().observed().uuid())
                            .isEqualTo(first.selected().observed().uuid());
                    assertThat(next.data()).containsAll(first.data());
                    first.verifyOriginals(store, bucket);
                }
                assertThat(transport.missingOwners.get())
                        .isEqualTo(args[1].equals("append") ? 2 : 1);
                assertThat(transport.sent.size()).isEqualTo(transport.missingOwners.get());
                var originalHead = read(original.live(), descriptor);
                // New idempotency key: the issued request cannot inherit a prior valid publication.
                transport.malformed.set(true);
                var failed =
                        sql.expectFailed(
                                "INSERT INTO lake.db.docs VALUES (71)",
                                UUID.randomUUID().toString());
                assertThat(transport.rejectedExecution.get()).isEqualTo(failed);
                assertThat(transport.sent).doesNotContainKey(failed);
                assertThat(transport.duplicateIssues.get()).isZero();
                assertThat(transport.issued.size()).isEqualTo(transport.sent.size() + 1);
                assertThat(read(original.live(), descriptor)).isEqualTo(originalHead);
                assertThat(
                                meta.host()
                                        .runningQuery()
                                        .originalPublisher()
                                        .historicalLanceSidecars(
                                                meta.runtime(),
                                                originalHead.name(),
                                                originalHead.observed(),
                                                failed))
                        .isEmpty();
                var lastInventory = inventory(store, bucket);
                sql.close();
                meta.close();
                assertThatThrownBy(meta::client).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(meta::publication).isInstanceOf(IllegalStateException.class);
                first.verifyOriginals(store, bucket);
                assertThat(inventory(store, bucket)).isEqualTo(lastInventory);
            }
        }
    }

    /**
     * The fixture selects only its transport, not the issued request, endpoint, original
     * publication permit, Worker, credentials, or immutable object provider.
     */
    private static final class CheckedPrepareTransport
            implements MetaLancePublication.PrepareTransport {
        final java.util.concurrent.ConcurrentMap<String, String> issued =
                new java.util.concurrent.ConcurrentHashMap<>();
        final java.util.concurrent.ConcurrentMap<String, String> sent =
                new java.util.concurrent.ConcurrentHashMap<>();
        final java.util.concurrent.atomic.AtomicInteger duplicateIssues =
                new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicInteger missingOwners =
                new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicBoolean malformed =
                new java.util.concurrent.atomic.AtomicBoolean();
        final java.util.concurrent.atomic.AtomicReference<String> rejectedExecution =
                new java.util.concurrent.atomic.AtomicReference<>();
        volatile java.util.function.Supplier<Set<String>> storage;

        @Override
        public void send(
                org.pangrova.coordinator.metadata.OrdinaryPublicationDispatch dispatch,
                NativeDatasetControlClient client) {
            var issue = dispatch.invocation();
            if (issued.putIfAbsent(issue.executionId(), issue.invocationId()) != null) {
                duplicateIssues.incrementAndGet();
                throw new AssertionError("Original physical PREPARE cannot be reissued");
            }
            var before = storage.get();
            if (malformed.get()) {
                if (!rejectedExecution.compareAndSet(null, issue.executionId()))
                    throw new AssertionError("Repeated failed issuance");
                try {
                    org.pangrova.coordinator.metadata.IssuedDatasetPrepareFault
                            .unsealedMalformedReply(dispatch);
                    throw new AssertionError("Malformed Native marker was accepted");
                } catch (IllegalArgumentException invalid) {
                    assertThat(invalid).hasMessage("Ordinary worker marker is malformed");
                    assertThat(storage.get()).isEqualTo(before);
                    throw invalid;
                }
            }
            org.pangrova.coordinator.metadata.IssuedDatasetPrepareFault.rejectMissingOwner(
                    dispatch, client);
            assertThat(storage.get()).isEqualTo(before);
            missingOwners.incrementAndGet();
            assertThat(sent.putIfAbsent(issue.executionId(), issue.invocationId())).isNull();
            dispatch.send(client);
        }
    }

    private record Selection(
            LanceDeclarationClient.Name name, LanceDeclarationClient.Observed observed) {}

    private static Selection read(MetaOrdinaryFixture fixture, CatalogDescriptor descriptor) {
        var checked = fixture.access(descriptor);
        var name =
                new LanceDeclarationClient.Name(
                        checked.tenant(),
                        checked.principal(),
                        checked.revision(),
                        descriptor.name(),
                        descriptor.incarnationId(),
                        descriptor.revision(),
                        "db",
                        "docs");
        var end = MetaCallDeadline.absoluteAfter(CALL);
        var workflow = MetaCallDeadline.start(end, CALL);
        var observed =
                fixture.runtime()
                        .sourcePublicationAuthority()
                        .lanceDeclarations()
                        .read(fixture.runtime().sourceActor(end), name, end, workflow);
        checked.requireLive();
        return new Selection(name, observed);
    }

    private record Written(
            Selection selected,
            List<ExactReceipt> data,
            ExactReceipt manifest,
            ExactReceipt transaction,
            List<WinningSidecar> winners) {
        void verifyOriginals(S3Client store, String bucket) throws Exception {
            verify(store, bucket, manifest);
            verify(store, bucket, transaction);
            for (var member : data) verify(store, bucket, member);
            for (var winner : winners) verify(store, bucket, winner.object());
        }
    }

    private static Written write(
            PackagedDatasetWorker process,
            NativeDatasetPublicSql sql,
            NativeCatalogFixtures meta,
            CatalogDescriptor descriptor,
            S3Client store,
            String bucket,
            Selection prior,
            String text,
            int version)
            throws Exception {
        var key = UUID.randomUUID().toString();
        var before = inventory(store, bucket);
        sql.rejectAnonymous(text, key);
        assertThat(inventory(store, bucket)).isEqualTo(before);
        assertThat(read(process.live(), descriptor)).isEqualTo(prior);
        sql.dropOriginalReply(text, key);
        var q = sql.command(text, key);
        var live = process.live();
        var current = read(live, descriptor);
        var row = current.observed();
        assertThat(row.uuid()).isEqualTo(prior.observed().uuid());
        assertThat(row.version()).isEqualTo(version);
        assertThat(row.rows()).isEqualTo(version);
        assertThat(row.revision()).isEqualTo(prior.observed().revision() + 1);
        var parent = row.parent().orElseThrow();
        var receipt = meta.readOriginal(q, parent.fingerprint());
        assertThat(receipt.tableId()).isEqualTo(row.uuid());
        assertThat(receipt.headRevision()).isEqualTo(row.revision());
        assertThat(receipt.manifestSha256()).isEqualTo(parent.manifest().sha256());
        var end = MetaCallDeadline.absoluteAfter(CALL);
        var work = MetaCallDeadline.start(end, CALL);
        var members =
                live.runtime()
                        .sourcePublicationAuthority()
                        .lanceDeclarations()
                        .originalMembers(
                                live.runtime().sourceActor(end), current.name(), row, end, work);
        assertThat(members.data()).hasSize(version);
        var publisher = meta.host().runningQuery().originalPublisher();
        var proof =
                publisher
                        .historicalLanceSidecars(meta.runtime(), current.name(), row, q)
                        .orElseThrow();
        var winners = proof.winners();
        var join = proof.join();
        assertThat(join.invocation()).matches("[0-9a-f]{32}");
        assertThat(join.requestSha256()).matches("[0-9a-f]{64}").isNotEqualTo("0".repeat(64));
        assertThat(join.joinedSha256()).matches("[0-9a-f]{64}").isNotEqualTo("0".repeat(64));
        assertThat(join.winners()).hasSize(1);
        assertThat(join.baseVersion()).isEqualTo(prior.observed().version());
        assertThat(join.rows()).isEqualTo(row.rows());
        assertThat(join.worker()).isEqualTo(process.worker().workerId());
        assertThat(join.endpoint())
                .isEqualTo(
                        "http://"
                                + process.worker().host()
                                + ":"
                                + process.worker().httpPort()
                                + "/v1/native-dataset/control");
        assertThat(winners).hasSize(1);
        var attempt = winners.get(0).attempt();
        assertThat(attempt.getQueryOrJobId()).isEqualTo(q);
        assertThat(attempt.getExecutionOwner().getFencingToken()).isPositive();
        assertThat(attempt.getControlEpoch()).isPositive();
        var id = process.worker().registrationIdentity();
        assertThat(attempt.getWorkerExecutionIdentity().getIncarnationId())
                .isEqualTo(id.incarnationId());
        assertThat(attempt.getWorkerExecutionIdentity().getAdmissionDomainId())
                .isEqualTo(id.admissionDomainId());
        assertThat(join.incarnation()).isEqualTo(id.incarnationId());
        assertThat(join.domain()).isEqualTo(id.admissionDomainId());
        assertThat(join.winners().get(0).transactionSha256())
                .isEqualTo(winners.get(0).object().sha256());
        assertThat(join.winners().get(0).rows()).isEqualTo(winners.get(0).rows()).isEqualTo(1);
        var joinedTx = join.transaction();
        assertThat(joinedTx.revision().objectKey())
                .startsWith(URI.create(row.uri()).getRawPath().substring(1) + "/_transactions/");
        var transaction =
                new ExactReceipt(
                        "s3://" + bucket + "/" + joinedTx.revision().objectKey(),
                        joinedTx.revision(),
                        joinedTx.contentSha256());
        var evidence =
                new Written(
                        current,
                        members.data(),
                        parent.manifest(),
                        transaction,
                        List.copyOf(winners));
        evidence.verifyOriginals(store, bucket);
        var immutable = inventory(store, bucket);
        // Neither transport failure nor a different message type can stand in for the retained SDK
        // join.
        var malformed =
                org.pangrova.protocol.v2.RuntimeCommandResponse.newBuilder()
                        .setSuccess(true)
                        .setPayload(
                                com.google.protobuf.Any.pack(
                                        org.pangrova.protocol.v2.DatasetSchemaFingerprintResult
                                                .getDefaultInstance()))
                        .build();
        assertThatThrownBy(
                        () ->
                                org.pangrova.coordinator.metadata.OrdinaryPublicationDispatch
                                        .requireMarker(
                                                malformed, parent.fingerprint(), join.invocation()))
                .isInstanceOf(IllegalArgumentException.class);
        var failed =
                org.pangrova.protocol.v2.RuntimeCommandResponse.newBuilder()
                        .setError(
                                org.pangrova.protocol.v2.ExecutionError.newBuilder()
                                        .setErrorClass(
                                                org.pangrova.protocol.v2.ErrorClass
                                                        .ERROR_CLASS_INTERNAL))
                        .build();
        assertThatThrownBy(
                        () ->
                                org.pangrova.coordinator.metadata.OrdinaryPublicationDispatch
                                        .requireMarker(
                                                failed, parent.fingerprint(), join.invocation()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(inventory(store, bucket)).isEqualTo(immutable);
        assertThatThrownBy(() -> meta.readOriginal(q, "0".repeat(64)))
                .isInstanceOf(SecurityException.class);
        assertThat(
                        publisher.historicalLanceSidecars(
                                meta.runtime(), current.name(), row, UUID.randomUUID().toString()))
                .isEmpty();
        assertThat(sql.command(text, key)).isEqualTo(q);
        assertThat(sql.command(text, key)).isEqualTo(q);
        assertThat(read(live, descriptor)).isEqualTo(current);
        var reopened = meta.readOriginal(q, parent.fingerprint());
        assertThat(reopened.journal().redo()).isEqualTo(receipt.journal().redo());
        assertThat(reopened.journal().proposal()).isEqualTo(receipt.journal().proposal());
        assertThat(
                        publisher
                                .historicalLanceSidecars(meta.runtime(), current.name(), row, q)
                                .orElseThrow())
                .isEqualTo(proof);
        evidence.verifyOriginals(store, bucket);
        assertThat(inventory(store, bucket)).isEqualTo(immutable);
        return evidence;
    }

    private static void verify(S3Client store, String bucket, ExactReceipt receipt)
            throws Exception {
        var id = receipt.revision();
        var uri = URI.create(receipt.uri());
        assertThat(uri.getScheme()).isEqualTo("s3");
        assertThat(uri.getHost()).isEqualTo(bucket);
        assertThat(id.matchesLocation(receipt.uri(), id.sizeBytes())).isTrue();
        var sha = Sha256Digests.sha256();
        long count = 0;
        try (var input =
                store.getObject(
                        r -> r.bucket(bucket).key(id.objectKey()).versionId(id.versionId()))) {
            assertThat(input.response().versionId()).isEqualTo(id.versionId());
            assertThat(input.response().contentLength()).isEqualTo(id.sizeBytes());
            byte[] buf = new byte[65536];
            int n;
            while ((n = input.read(buf)) != -1) {
                count = Math.addExact(count, n);
                if (count > id.sizeBytes()) throw new IOException("Changed exact object length");
                sha.update(buf, 0, n);
            }
        }
        assertThat(count).isEqualTo(id.sizeBytes());
        assertThat(HexFormat.of().formatHex(sha.digest())).isEqualTo(receipt.sha256());
    }

    private static Set<String> inventory(S3Client store, String bucket) {
        var page = store.listObjectVersions(r -> r.bucket(bucket).maxKeys(128));
        assertThat(page.isTruncated()).isFalse();
        assertThat(page.deleteMarkers()).isEmpty();
        var versions = new TreeSet<String>();
        for (var v : page.versions())
            assertThat(versions.add(v.key() + "\0" + v.versionId())).isTrue();
        return Set.copyOf(versions);
    }
}
