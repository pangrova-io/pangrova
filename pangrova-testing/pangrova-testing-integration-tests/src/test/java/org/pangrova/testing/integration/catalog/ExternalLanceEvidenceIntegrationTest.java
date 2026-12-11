package org.pangrova.testing.integration.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.lance.LanceConnectorFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.ExternalLanceObservation;
import org.pangrova.persistence.catalog.postgresql.source.JdbcExternalLanceEvidence;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Isolated
class ExternalLanceEvidenceIntegrationTest {
    private static final String BUCKET = "lance-external";
    private static final String ROOT = "s3://" + BUCKET + "/external/source.lance";
    private static final String TENANT = "observer";
    private static final long BUDGET = 16 * 1024;
    @TempDir Path temporary;

    @Test
    void retainedObservationsSurviveRegistryAndStorageReplacementWithoutOwningExternalBytes() throws Exception {
        try (var minio = MinioContainer.create().withEnv("MINIO_ROOT_USER", "minioadmin")
                .withEnv("MINIO_ROOT_PASSWORD", "minioadmin").withCommand("server", "/data")) {
            minio.start();
            var endpoint = URI.create("http://" + minio.getHost() + ":" + minio.getMappedPort(9000));
            try (var s3 = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true).region(Region.US_EAST_1)
                    .credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
                s3.createBucket(b -> b.bucket(BUCKET));
                s3.putBucketVersioning(r -> r.bucket(BUCKET).versioningConfiguration(v ->
                        v.status(BucketVersioningStatus.ENABLED)));
                exercise(s3, endpoint);
            }
        }
    }

    @Test
    @Timeout(180)
    void observedRegistrationAtomicallyEnrollsOriginalEvidence() throws Exception {
        S3SdkWireFixture.exercise(temporary, BUCKET, fixture ->
                exerciseObservedRegistration(MigratedPostgres.create(), fixture));
    }

    @Test
    @Timeout(180)
    void observedOssRegistrationUsesDistinctExternalRootAndOfficialVersionedProvider() throws Exception {
        OssSdkWireFixture.exerciseMetadataDiscoveryDefaultTrust(temporary, "lance-observed", fixture ->
                exerciseObservedOssRegistration(MigratedPostgres.create(), fixture));
    }

    static void exerciseObservedRegistration(DataSource db, S3SdkWireFixture.Session fixture) throws Exception {
        exerciseObservedRegistration(db, new ObservedStorage(StorageType.S3, fixture.wire().endpoint(),
                fixture::provider, () -> fixture.wire().currentObjects().size(), () ->
                        fixture.wire().requests().stream().map(request ->
                        new ObservedRequest(request.method(), request.path(), request.query())).toList()));
    }

    static void exerciseObservedOssRegistration(DataSource db, OssSdkWireFixture.Session fixture) throws Exception {
        exerciseObservedRegistration(db, new ObservedStorage(StorageType.OSS, fixture.wire().endpoint(),
                fixture::provider, () -> fixture.wire().currentObjects().size(), () ->
                        fixture.wire().requests().stream().map(request ->
                        new ObservedRequest(request.method(), request.path(), request.query())).toList()));
    }

    private record ObservedRequest(String method, String path, String query) {}

    private record ObservedStorage(StorageType type, String endpoint,
            Supplier<ObjectStoreAccessorProvider> provider, IntSupplier objectCount,
            Supplier<List<ObservedRequest>> requests) {
        String region() { return type == StorageType.S3 ? "us-east-1" : "cn-hangzhou"; }

        String externalRoot() {
            return (type == StorageType.S3 ? "s3://" : "oss://") + BUCKET + "/external";
        }

        String datasetRoot() { return externalRoot() + "/source.lance"; }

        Map<String, String> catalogProperties() {
            String warehouse = type == StorageType.S3 ? "s3://" + BUCKET + "/managed"
                    : "file:///tmp/lance-observed-managed";
            String prefix = type == StorageType.S3 ? "native.storage.s3." : "external.storage.oss.";
            return Map.of("warehouse", warehouse, "external_read_root", externalRoot(),
                    prefix + "endpoint", endpoint, prefix + "region", region(),
                    prefix + "path-style-access", "true", prefix + "tls-enabled", "true");
        }

        ObjectLocation location() {
            return ObjectLocation.forRoot(ExternalLanceObservation.PROFILE, type, datasetRoot(), endpoint, region(),
                    Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                    Map.of("path-style-access", "true"));
        }
    }

    private static void exerciseObservedRegistration(DataSource db, ObservedStorage storage) throws Exception {
        var properties = storage.catalogProperties();
        new LanceConnectorFactory().validateConfiguration(properties);
        CatalogStorageRoutingContract.validateRaw("lance", properties);
        var descriptor = new CatalogDescriptor("external", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                properties, "", Set.of(TENANT));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision());
        var registry = registry(db, deployment);
        registry.createSchema(TENANT, "db");
        var location = storage.location();
        String root = storage.datasetRoot();
        var input = loadFixture();
        var receipts = new HashMap<String, Receipt>();
        try (var owner = storage.provider().get()) {
            var objects = owner.accessor(location.profile());
            var files = input.path("files").fields();
            while (files.hasNext()) {
                var file = files.next();
                byte[] bytes = file.getValue().binaryValue();
                var written = objects.put(location, file.getKey(), new ByteArrayInputStream(bytes),
                        bytes.length, "application/octet-stream");
                receipts.put(file.getKey(), new Receipt(location.revisionScopeSha256(),
                        root + "/" + file.getKey(), written.immutableVersionId(), bytes.length,
                        Sha256Digests.sha256Hex(bytes)));
            }
        }
        var old = observation(deployment, input, 1, root, receipts);
        var next = observation(deployment, input, 2, root, receipts);
        var first = SnapshotPinOwner.forTrainingDataset("1".repeat(64));
        var second = SnapshotPinOwner.forTrainingDataset("2".repeat(64));
        var evidence = registry.externalLanceEvidence();
        assertThat(registry.loadExternal(old.registration().key())).isEmpty();
        if (storage.type() == StorageType.OSS) {
            assertThatThrownBy(() -> registry.registerExternal(old.registration()))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThat(registry.loadExternal(old.registration().key())).isEmpty();
        }
        assertThatThrownBy(() -> evidence.registerObserved(old, location, 1)).hasMessageContaining("budget");
        assertThat(registry.loadExternal(old.registration().key())).isEmpty();
        var a = evidence.registerObserved(old, location, BUDGET);
        assertThat(registry.loadExternal(old.registration().key()).orElseThrow()
                .sameRegistration(old.registration())).isTrue();
        assertThat(evidence.registerObserved(old, location, BUDGET)).isEqualTo(a);
        assertThat(evidence.record(old, location, BUDGET)).isEqualTo(a);
        evidence.pin(a, first);
        registry.unregisterExternal(old.registration());
        assertThat(registry.loadExternal(old.registration().key())).isEmpty();
        var b = evidence.registerObserved(next, location, BUDGET);
        assertThat(registry.loadExternal(next.registration().key()).orElseThrow()
                .sameRegistration(next.registration())).isTrue();
        evidence.pin(b, second);
        var reopened = registry(db, deployment).externalLanceEvidence();
        assertThat(reopened.verifyAvailable(a, first, location, BUDGET).objects()).isEqualTo(old.objects());
        assertThat(reopened.verifyAvailable(b, second, location, BUDGET).objects()).isEqualTo(next.objects());
        registry.unregisterExternal(next.registration());
        reopened.revoke(a, first);
        reopened.revoke(b, second);
        assertThat(registry.loadExternal(next.registration().key())).isEmpty();
        assertThat(storage.objectCount().getAsInt()).isEqualTo(receipts.size());
        exerciseNativeObservationJoin(db, deployment, storage, input, receipts);
    }

    /** Positive provider/DB contract using the original official SDK captured manifest/member inventory.
     * Full execution of the official Native parser has its own Rust fixture. */
    private static void exerciseNativeObservationJoin(DataSource db, SourceCatalogDeployment deployment,
            ObservedStorage storage, JsonNode input, Map<String, Receipt> receipts) throws Exception {
        var anchors = new JdbcExecutionAnchorStore(db);
        var owner = anchors.tryAcquire(UUID.randomUUID().toString(), "fixture-coordinator", "fixture-instance",
                Duration.ofMinutes(2)).orElseThrow();
        var registry = registry(db, deployment, new JdbcExecutionTransactionFence());
        var original = observation(deployment, input, 1, storage.datasetRoot(), receipts);
        var registration = original.registration();
        long deadline = System.currentTimeMillis() + 60_000;
        long observedBytes = original.objects().stream().mapToLong(Receipt::bytes).reduce(0L, Math::addExact);
        long totalBudget = Math.multiplyExact(2L, observedBytes);
        var intent = new JdbcExternalLanceEvidence.ObservationIntent(registration.key(),
                UUID.randomUUID().toString(), registration.datasetUri(), registration.version(), storage.location(),
                totalBudget, deadline);
        var currentChecks = new java.util.concurrent.atomic.AtomicInteger();
        var localChecks = new java.util.concurrent.atomic.AtomicInteger();
        JdbcExternalLanceEvidence.ManifestObserver observer = (path, bytes, version, end) -> {
            var selected = input.path("snapshots").path("1");
            assertThat(path).isEqualTo(selected.path("manifest").asText());
            try {
                assertThat(bytes).isEqualTo(input.path("files").path(path).binaryValue());
            } catch (IOException failure) {
                throw new IllegalStateException(failure);
            }
            var digest = org.pangrova.protocol.checksum.ProtocolChecksums.sha256(bytes);
            var request = org.pangrova.protocol.v2.LanceExternalManifestObservationRequest.newBuilder()
                    .setCatalog(org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                            .setCatalogName(deployment.catalog()).setCatalogIncarnationId(deployment.incarnation())
                            .setCatalogRevision(deployment.revision()))
                    .setSecurity(org.pangrova.protocol.v2.SecurityContext.newBuilder()
                            .setTenantId(TENANT).setPrincipal("observer"))
                    .setVersion(version).setManifestRelativePath(path)
                    .setManifestBytes(com.google.protobuf.ByteString.copyFrom(bytes)).setManifestSha256(digest)
                    .setMetadataBudgetBytes(bytes.length).setDeadlineEpochMs(end).build();
            var result = org.pangrova.protocol.v2.LanceExternalManifestObservationResult.newBuilder()
                    .setVersion(version).setManifestRelativePath(path).setManifestSha256(digest)
                    .setPhysicalSchemaSha256(org.pangrova.protocol.v2.Checksum.newBuilder()
                            .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(com.google.protobuf.ByteString.copyFrom(registration.schemaSha256())))
                    .setRowCount(selected.path("rows").size());
            selected.path("paths").forEach(value -> result.addRequiredRelativePaths(value.asText()));
            return org.pangrova.protocol.catalog.LanceExternalManifestCodec.observed(request, result.build());
        };
        var verified = registry.externalLanceEvidence().observeAndRegister(intent, observer,
                currentChecks::incrementAndGet,
                new JdbcExternalLanceEvidence.OriginalRegistrationOwner(owner, localChecks::incrementAndGet));
        assertThat(currentChecks.get()).isGreaterThan(10);
        assertThat(localChecks.get()).isEqualTo(2);
        assertThat(registry.loadExternal(verified.key()).orElseThrow().sameRegistration(verified)).isTrue();
        assertThat(verified.version()).isEqualTo(registration.version());
        assertThat(verified.manifestSha256()).isEqualTo(registration.manifestSha256());
        assertThat(anchors.release(owner)).isTrue();
        var replay = new ReplayFixture(storage, registry, anchors, verified, observer, totalBudget);
        replayExactOriginalVersion(replay, input, receipts);
        var retirement = anchors.tryAcquire(UUID.randomUUID().toString(), "fixture-coordinator", "fixture-instance",
                Duration.ofMinutes(2)).orElseThrow();
        var retirementChecks = new java.util.concurrent.atomic.AtomicInteger();
        int beforeRetirement = storage.requests().get().size();
        registry.unregisterExternal(verified, retirement, retirementChecks::incrementAndGet);
        assertThat(storage.requests().get()).hasSize(beforeRetirement);
        assertThat(retirementChecks.get()).isEqualTo(2);
        assertThat(anchors.release(retirement)).isTrue();
        assertThat(registry.loadExternal(verified.key())).isEmpty();
        assertThat(storage.objectCount().getAsInt()).isEqualTo(receipts.size());
    }

    private record ReplayFixture(ObservedStorage storage, JdbcManagedSourceCatalog registry,
            JdbcExecutionAnchorStore anchors, ExternalSourceRegistration registration,
            JdbcExternalLanceEvidence.ManifestObserver observer, long totalBudget) {}

    private static void replayExactOriginalVersion(ReplayFixture replay, JsonNode input, Map<String, Receipt> receipts)
            throws Exception {
        var storage = replay.storage();
        var selected = input.path("snapshots").path("1").path("manifest").asText();
        byte[] sameBytes = input.path("files").path(selected).binaryValue();
        var firstVersion = receipts.get(selected).version();
        try (var provider = storage.provider().get()) {
            var stored = provider.accessor(storage.location().profile()).put(storage.location(), selected,
                    new ByteArrayInputStream(sameBytes), sameBytes.length, "application/octet-stream");
            assertThat(stored.immutableVersionId()).isNotEqualTo(firstVersion);
        }
        verifyExactReplay(replay, selected, firstVersion);
    }

    private static void verifyExactReplay(ReplayFixture replay, String manifestPath, String firstVersion)
            throws Exception {
        var owner = replay.anchors().tryAcquire(UUID.randomUUID().toString(), "fixture-coordinator", "fixture-instance",
                Duration.ofMinutes(2)).orElseThrow();
        var registration = replay.registration();
        var storage = replay.storage();
        var intent = new JdbcExternalLanceEvidence.ObservationIntent(registration.key(), registration.registrationId(),
                registration.datasetUri(), registration.version(), storage.location(), replay.totalBudget(),
                System.currentTimeMillis() + 60_000);
        var checkpoints = new java.util.concurrent.atomic.AtomicInteger();
        var local = new java.util.concurrent.atomic.AtomicInteger();
        int requests = storage.requests().get().size();
        var reopened = replay.registry().externalLanceEvidence().observeAndRegister(intent, replay.observer(),
                checkpoints::incrementAndGet,
                new JdbcExternalLanceEvidence.OriginalRegistrationOwner(owner, local::incrementAndGet));
        assertThat(reopened.sameRegistration(registration)).isTrue();
        assertThat(local.get()).isEqualTo(2);
        assertThat(checkpoints.get()).isGreaterThan(10);
        var recorded = storage.requests().get();
        var exact = recorded.subList(requests, recorded.size()).stream()
                .filter(request -> request.path().contains("/external/source.lance/")).toList();
        assertThat(exact).isNotEmpty().allSatisfy(request -> {
            assertThat(request.method()).isIn("HEAD", "GET");
            assertThat(request.query()).contains("versionId=");
        });
        assertThat(exact.stream().filter(request -> request.path().endsWith("/" + manifestPath)).toList())
                .isNotEmpty().allSatisfy(request -> assertThat(request.query()).contains(firstVersion));
        assertThat(replay.anchors().release(owner)).isTrue();
    }

    private static JsonNode loadFixture() throws IOException {
        try (var input = ExternalLanceEvidenceIntegrationTest.class.getResourceAsStream(
                "/lance/external-observations-14.json")) {
            return JsonMapperFactory.shared().readTree(input);
        }
    }

    private void exercise(S3Client s3, URI endpoint) throws Exception {
        var db = MigratedPostgres.create();
        var descriptor = new CatalogDescriptor("external", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE, Map.of(
                "warehouse", "s3://" + BUCKET + "/managed", "external_read_root", "s3://" + BUCKET + "/external",
                "native.storage.s3.endpoint", endpoint.toString(), "native.storage.s3.region", "us-east-1",
                "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "false"),
                "", Set.of(TENANT));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision());
        var registry = registry(db, deployment);
        registry.createSchema(TENANT, "db");
        var store = registry.externalLanceEvidence();
        var location = ObjectLocation.forRoot(ExternalLanceObservation.PROFILE, StorageType.S3, ROOT,
                endpoint.toString(), "us-east-1", Map.of("access-key-id", "minioadmin",
                        "secret-access-key", "minioadmin"), Map.of("path-style-access", "true"));
        JsonNode fixture = loadFixture();
        var receipts = new HashMap<String, Receipt>();
        var files = fixture.path("files").fields();
        while (files.hasNext()) {
            var file = files.next();
            var bytes = file.getValue().binaryValue();
            var key = location.key(file.getKey());
            var put = s3.putObject(r -> r.bucket(BUCKET).key(key), RequestBody.fromBytes(bytes));
            receipts.put(file.getKey(), new Receipt(location.revisionScopeSha256(), ROOT + "/" + file.getKey(),
                    put.versionId(), bytes.length, Sha256Digests.sha256Hex(bytes)));
        }
        var old = observation(deployment, fixture, 1, ROOT, receipts);
        var next = observation(deployment, fixture, 2, ROOT, receipts);
        var first = SnapshotPinOwner.forTrainingDataset("1".repeat(64));
        var second = SnapshotPinOwner.forTrainingDataset("2".repeat(64));
        registry.registerExternal(old.registration());
        assertThatThrownBy(() -> store.record(old, location, 1)).hasMessageContaining("budget");
        var wrongObjects = new ArrayList<>(old.objects());
        var dataFile = wrongObjects.get(wrongObjects.size() - 1);
        wrongObjects.set(wrongObjects.size() - 1, new Receipt(dataFile.namespaceId(), dataFile.uri(),
                dataFile.version(), dataFile.bytes(), "0".repeat(64)));
        var wrongDigest = new ExternalLanceObservation(deployment, old.registration(), old.manifestUri(), wrongObjects);
        assertThatThrownBy(() -> store.record(wrongDigest, location, BUDGET)).hasMessageContaining("digest");
        var a = store.record(old, location, BUDGET);
        store.pin(a, first);
        store.pin(a, first);
        registry.unregisterExternal(old.registration());
        try (var c = db.getConnection(); var sql = c.prepareStatement("INSERT INTO external_lance_evidence_owners "
                + "(tenant_id,owner_id,evidence_sha256) VALUES (?,?,?)")) {
            sql.setString(1, TENANT);
            sql.setString(2, SnapshotPinOwner.forTrainingDataset("4".repeat(64)).id());
            sql.setString(3, a.sha256());
            assertThatThrownBy(sql::executeUpdate).hasMessageContaining("requires the active registration");
        }
        registry.registerExternal(next.registration());
        var b = store.record(next, location, BUDGET);
        store.pin(b, second);
        assertThatThrownBy(() -> store.pin(a, second)).hasMessageContaining("registration changed");
        assertThatThrownBy(() -> store.revoke(a, second)).hasMessageContaining("owner is unavailable");
        assertThatThrownBy(() -> store.restore(a, new SnapshotPinOwner("query", 0, "read")))
                .isInstanceOf(IllegalArgumentException.class);
        receipts.forEach((path, receipt) -> {
            var overwrite = s3.putObject(r -> r.bucket(BUCKET).key(location.key(path)),
                    RequestBody.fromBytes(new byte[Math.toIntExact(receipt.bytes())]));
            assertThat(overwrite.versionId()).isNotEqualTo(receipt.version());
        });
        var reopened = registry(db, deployment).externalLanceEvidence();
        var historical = reopened.verifyAvailable(a, first, location, BUDGET);
        assertThat(historical.registration().sameRegistration(old.registration())).isTrue();
        var current = reopened.verifyAvailable(b, second, location, BUDGET);
        assertThat(current.registration().sameRegistration(next.registration())).isTrue();
        restoreFiles(s3, fixture, historical);
        restoreFiles(s3, fixture, current);
        var wrong = new JdbcExternalLanceEvidence.Reference(deployment, "other-tenant", a.registrationId(), a.sha256());
        assertThatThrownBy(() -> reopened.restore(wrong, first)).hasMessageContaining("unavailable");
        var original = receipts.get(fixture.path("snapshots").path("1").path("manifest").asText());
        var oldKey = URI.create(original.uri()).getPath().substring(1);
        s3.deleteObject(r -> r.bucket(BUCKET).key(oldKey).versionId(original.version()));
        assertThat(s3.headObject(r -> r.bucket(BUCKET).key(oldKey)).versionId()).isNotEqualTo(original.version());
        assertThatThrownBy(() -> reopened.verifyAvailable(a, first, location, BUDGET))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
        assertThat(reopened.restore(a, first).objects()).isEqualTo(historical.objects());
        reopened.revoke(a, first);
        reopened.revoke(a, first);
        assertThatThrownBy(() -> reopened.restore(a, first)).hasMessageContaining("owner is unavailable");
        assertThat(reopened.restore(b, second).objects()).isEqualTo(current.objects());
        assertThat(reopened.verifyAvailable(b, second, location, BUDGET).objects()).isEqualTo(current.objects());
        var late = SnapshotPinOwner.forTrainingDataset("3".repeat(64));
        reopened.revoke(b, late);
        assertThatThrownBy(() -> reopened.pin(b, late)).hasMessageContaining("owner is unavailable");
        assertThatThrownBy(() -> reopened.restore(b, late)).hasMessageContaining("owner is unavailable");
        registry.unregisterExternal(next.registration());
        reopened.revoke(b, second);
    }

    private void restoreFiles(S3Client s3, JsonNode fixture, ExternalLanceObservation evidence) throws Exception {
        var directory = temporary.resolve("restored-external-lance")
                .resolve(Long.toString(evidence.registration().version()));
        for (var receipt : evidence.objects()) {
            String relative = receipt.uri().substring(ROOT.length() + 1);
            var bytes = s3.getObjectAsBytes(r -> r.bucket(BUCKET).key(URI.create(receipt.uri()).getPath().substring(1))
                    .versionId(receipt.version())).asByteArray();
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(receipt.sha256());
            assertThat(bytes).isEqualTo(fixture.path("files").path(relative).binaryValue());
            var path = directory.resolve(relative);
            Files.createDirectories(path.getParent());
            Files.write(path, bytes);
        }
    }

    private static ExternalLanceObservation observation(SourceCatalogDeployment deployment, JsonNode fixture,
            int version, String root, Map<String, Receipt> receipts) throws Exception {
        var selected = fixture.path("snapshots").path(Integer.toString(version));
        String manifest = selected.path("manifest").asText();
        var objects = new ArrayList<Receipt>();
        selected.path("paths").forEach(path -> objects.add(receipts.get(path.asText())));
        byte[] schema = fixture.path("schema").binaryValue();
        var key = new SourceTableKey(TENANT, new SchemaTableName("db", "source"));
        var registration = new ExternalSourceRegistration(key, UUID.randomUUID().toString(), root, version,
                HexFormat.of().parseHex(Sha256Digests.sha256Hex(schema)),
                HexFormat.of().parseHex(receipts.get(manifest).sha256()), schema, deployment.revision());
        return new ExternalLanceObservation(deployment, registration, root + "/" + manifest, objects);
    }

    private static JdbcManagedSourceCatalog registry(DataSource db, SourceCatalogDeployment deployment) {
        return registry(db, deployment, (c, execution, owner, incarnation, fence) -> { throw new AssertionError(); });
    }

    private static JdbcManagedSourceCatalog registry(DataSource db, SourceCatalogDeployment deployment,
            ExecutionTransactionFence fence) {
        return new JdbcManagedSourceCatalog(db, deployment, ignored -> { throw new AssertionError(); }, fence,
                new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection c, String user, Set<String> names) {
                        throw new AssertionError();
                    }
                    @Override public void requireCurrent(Connection c, String user, List<ModelSnapshot> expected) {
                        throw new AssertionError();
                    }
                }, (c, user, scope) -> { throw new AssertionError(); });
    }
}
