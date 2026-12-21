package org.pangrova.worker.catalog;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonMergePolicy;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.pangrova.protocol.v2.SchemaEvolution;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OssExecutionSettings;
import org.pangrova.protocol.v2.PrefetchArtifactsRequest;
import org.pangrova.protocol.v2.S3ExecutionSettings;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.jni.NativeCommandBuilder;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual shared S3 and OSS V4 SDK protocol range proof, not full Native or cloud qualification. */
class ExactSourceFileReaderTest {
    private static final long SIZE = 100L * 1024 * 1024 * 1024;
    private static final long OFFSET = (1L << 33) + 123;
    private static final int COUNT = 128 * 1024 + 3;
    private static final String CNAME_HOST = "worker-exact.example.test";
    @TempDir Path directory;

    @Test
    void sharedS3ReaderChargesHistoricalRangesBeforeIoAndNeverWarmsLatestPath() throws Exception {
        try (var fixture = new Fixture(StorageType.S3, directory)) {
            exercise(fixture);
            assertThat(fixture.auth).allSatisfy(value -> assertThat(value).startsWith("AWS4-HMAC-SHA256"));
            var stripped = fixture.split.toBuilder().clearExactSourceRevision().build();
            for (DataSplit split : List.of(fixture.split, stripped)) {
                assertThatThrownBy(() -> WorkerNativeStorageTasks.prepare(
                        TaskRequest.newBuilder().addSplits(split).build(), null))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> NativeCommandBuilder.prefetchArtifacts(
                        PrefetchArtifactsRequest.newBuilder().addSplits(split).build()))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void retainedIcebergMemberUsesItsOriginalTableRouteWithinTheAdmittedWarehouse() throws Exception {
        try (var fixture = new Fixture(StorageType.S3, directory)) {
            var route = ObjectLocation.forRoot(ExactSourceReadContract.ICEBERG_REVISION_PROFILE, StorageType.S3,
                    fixture.root, fixture.endpoint, "us-east-1", Map.of(), Map.of("path-style-access", "true"));
            var builder = fixture.split.toBuilder().clearExactSourceRevision();
            builder.setSplitId(DataSplitProtoCodec.stableSplitId(builder.getConnectorId(), builder.getSourceId(),
                    builder.getSourceSnapshot(), builder.getDataObjectId(), builder.getOpaqueLocation(), 0, SIZE));
            var split = ExactSourceReadContract.attachIceberg(builder.build(),
                    route.exactRevision("file.parquet", "original", SIZE), fixture.root);
            var binding = fixture.storage.toBuilder().setWarehouseUri("s3://bucket/").build();
            assertThat(WorkerStorageRevisionScope.sourceFileLocation(split, binding).revisionScopeSha256())
                    .isEqualTo(route.revisionScopeSha256());
            assertThatThrownBy(() -> WorkerStorageRevisionScope.sourceFileLocation(split,
                    binding.toBuilder().setWarehouseUri("s3://bucket/sibling").build()))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> WorkerStorageRevisionScope.sourceFileLocation(split,
                    binding.toBuilder().setS3(binding.getS3().toBuilder().setRegion("us-west-1")).build()))
                    .hasMessageContaining("different storage authority");
            assertThat(fixture.calls).isEmpty();
        }
    }

    @Test
    void sharedOssReaderUsesItsOwnV4SdkAndHistoricalRangeWithoutS3Alias() throws Exception {
        try (var fixture = new Fixture(StorageType.OSS, directory)) {
            exercise(fixture);
            assertThat(fixture.auth).allSatisfy(value -> assertThat(value).startsWith("OSS4-HMAC-SHA256"));
            var wrong = fixture.storage.toBuilder().clearOss().setS3(S3ExecutionSettings.newBuilder()
                    .setAccessKey("fixture").setSecretKey("fixture-secret").setEndpoint(fixture.endpoint)
                    .setRegion("cn-hangzhou").setTlsEnabled(true).setPathStyleAccess(true)).build();
            int requests = fixture.calls.size();
            assertThatThrownBy(() -> ExactSourceFileReader.open(fixture.task(wrong), 0, size -> {}, () -> {},
                            fixture.providers(), System::currentTimeMillis))
                    .isInstanceOf(RuntimeException.class);
            assertThat(fixture.calls).hasSize(requests);
        }
    }

    @Test
    void retainedPaimonTableRootUsesActualS3ExactRangeTransport() throws Exception {
        try (var fixture = new Fixture(StorageType.S3, directory)) {
            exercisePaimon(fixture);
            assertThat(fixture.auth).allSatisfy(value -> assertThat(value).startsWith("AWS4-HMAC-SHA256"));
        }
    }

    @Test
    void retainedPaimonTableRootUsesActualOssExactRangeTransport() throws Exception {
        try (var fixture = new Fixture(StorageType.OSS, directory)) {
            exercisePaimon(fixture);
            assertThat(fixture.auth).allSatisfy(value -> assertThat(value).startsWith("OSS4-HMAC-SHA256"));
        }
    }

    /** Actual provider transport; independent from the PG/SDK integration's accepted membership fixture. */
    private static void exercisePaimon(Fixture fixture) throws Exception {
        var file = paimonFile(fixture);
        var split = file.candidate().descriptor();
        // This fixture's original /warehouse is the Paimon table root, not the catalog warehouse.
        var storage = fixture.storage.toBuilder().setCatalog(split.getCatalog())
                .setWarehouseUri(fixture.type.name().toLowerCase(java.util.Locale.ROOT) + "://bucket/").build();
        var task = fixture.task(storage).toBuilder().setSplits(0, split).build();
        var charged = new AtomicLong();
        assertThatThrownBy(() -> ExactSourceFileReader.open(task, 0, charged::addAndGet, () -> {},
                fixture.providers(), System::currentTimeMillis)).hasMessageContaining("retained publication route");
        assertThat(fixture.calls).isEmpty();
        try (var reader = ExactSourceFileReader.openRetainedPaimon(task, 0, file, charged::addAndGet, () -> {},
                fixture.providers(), System::currentTimeMillis)) {
            var target = ByteBuffer.allocateDirect(COUNT);
            reader.readAt(OFFSET, COUNT, target);
            byte[] actual = new byte[COUNT];
            target.flip().get(actual);
            byte[] expected = new byte[COUNT];
            for (int i = 0; i < COUNT; i++) expected[i] = pattern(OFFSET + i);
            assertThat(actual).containsExactly(expected);
            assertThat(charged).hasValue(COUNT);
            assertThat(fixture.calls).containsExactly("HEAD versionId=original null",
                    "GET versionId=original bytes=" + OFFSET + "-" + (OFFSET + COUNT - 1));
            assertThat(fixture.otherTouched).isFalse();
        }
        assertThatThrownBy(() -> WorkerNativeStorageTasks.prepare(
                TaskRequest.newBuilder().addSplits(split).build(), null)).isInstanceOf(IllegalArgumentException.class);
    }

    private static PaimonRetainedFileRead paimonFile(Fixture fixture) {
        var catalog = fixture.split.getCatalog().toBuilder().setConnectorProvider("paimon").build();
        String region = fixture.type == StorageType.S3 ? fixture.storage.getS3().getRegion()
                : fixture.storage.getOss().getRegion();
        var route = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, fixture.type,
                fixture.root, fixture.endpoint, region, Map.of(), Map.of("path-style-access", "true"));
        String uri = fixture.split.getOpaqueLocation();
        var scan = PhysicalFileScanDetail.newBuilder().setPhysicalRows(1).setRowEnd(1)
                .setSchemaEvolution(SchemaEvolution.getDefaultInstance()).build();
        var raw = PhysicalFileReference.newBuilder().setOpaqueLocation(uri).setFileSize(SIZE)
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setScan(scan);
        var paimon = PaimonSplitDetail.newBuilder().setReadMode(PaimonReadMode.PAIMON_READ_MODE_APPEND)
                .setSnapshotId(1).setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                .setMergePolicy(PaimonMergePolicy.getDefaultInstance())
                .addLsmLevels(LsmLevelDetail.newBuilder().setTotalRecordCount(1).addFiles(raw));
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setPaimon(paimon).setPhysicalFileScan(scan).build();
        var ordinary = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "paimon", "lake.db.records", "1", uri, uri, 0, SIZE, Map.of(), detail))
                .toBuilder().setCatalog(catalog).build();
        var revision = route.exactRevision("file.parquet", "original", SIZE);
        var descriptor = ExactSourceReadContract.attach(ordinary, revision);
        var scope = new CatalogObjectMembership.Scope(route.revisionScopeSha256(), fixture.root);
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "instance", 1),
                "tenant", java.util.UUID.randomUUID(), "main", "db", "records", scope, 0, "a".repeat(64));
        var publication = new PaimonRetainedPublication(root, java.util.UUID.randomUUID(), 1,
                "a".repeat(64), "b".repeat(64), "c".repeat(64), 1);
        return new PaimonRetainedFileRead(publication, new PaimonRetainedFileRead.Candidate(0, descriptor),
                new CatalogObjectMembership.Receipt(scope.namespaceId(), uri, "original", SIZE, "d".repeat(64)));
    }

    @Test
    void cancellationAfterReservationOrDuringActualRangeCannotPublishPartialBytes() throws Exception {
        cancellationAfterReservationOrDuringRange(StorageType.S3);
    }

    @Test
    void ossCancellationAfterReservationOrDuringActualRangeCannotPublishPartialBytes() throws Exception {
        cancellationAfterReservationOrDuringRange(StorageType.OSS);
    }

    private void cancellationAfterReservationOrDuringRange(StorageType type) throws Exception {
        try (var fixture = new Fixture(type, directory)) {
            var cancelled = new java.util.concurrent.atomic.AtomicBoolean();
            Runnable checkpoint = () -> {
                if (cancelled.get()) throw new IllegalStateException("owner cancelled");
            };
            try (var first = ExactSourceFileReader.open(fixture.task(), 0,
                    count -> cancelled.set(true), checkpoint, fixture.providers(), System::currentTimeMillis)) {
                var output = ByteBuffer.allocate(10);
                assertThatThrownBy(() -> first.readAt(0, 10, output)).hasMessageContaining("owner cancelled");
                assertThat(output.position()).isZero();
                assertThat(fixture.calls).containsExactly("HEAD versionId=original null");
            }
            // Cancel after the real version-specific GET reached the provider, before publishing the range.
            int afterFirst = fixture.calls.size();
            var charged = new AtomicLong();
            try (var second = ExactSourceFileReader.open(fixture.task(), 0, charged::addAndGet,
                    () -> {
                        if (fixture.calls.size() > afterFirst + 1) {
                            throw new IllegalStateException("owner cancelled");
                        }
                    }, fixture.providers(), System::currentTimeMillis)) {
                var output = ByteBuffer.allocateDirect(32);
                assertThatThrownBy(() -> second.readAt(100, 32, output)).hasMessageContaining("owner cancelled");
                assertThat(output.position()).isZero();
                assertThat(charged).hasValue(32);
                assertThat(fixture.calls).containsExactly("HEAD versionId=original null",
                        "HEAD versionId=original null", "GET versionId=original bytes=100-131");
            }
        }
    }

    @Test
    void exactTaskRequiresItsOwnUniqueLocalAuthorityAndDeadlineBeforeAnyProviderIo() throws Exception {
        try (var fixture = new Fixture(StorageType.S3, directory)) {
            var clock = new AtomicLong(1000);
            var task = fixture.task(fixture.storage, 2000);
            var selected = new AtomicInteger();
            Function<StorageType, ObjectStoreAccessorProvider> providers = type -> {
                selected.incrementAndGet();
                return fixture.providers().apply(type);
            };
            var duplicates = task.toBuilder().addWorkerLocalStorageBindings(fixture.storage).build();
            var unconfigured = task.toBuilder().clearWorkerLocalStorageBindings().build();
            var stale = task.toBuilder().setDeadlineEpochMs(1000).build();
            var incomplete = task.toBuilder().clearAttempt().build();
            for (var invalid : List.of(duplicates, unconfigured, stale, incomplete)) {
                assertThatThrownBy(() -> ExactSourceFileReader.open(invalid, 0, bytes -> {}, () -> {},
                        providers, clock::get)).isInstanceOf(RuntimeException.class);
            }
            assertThat(selected).hasValue(0);
            assertThat(fixture.calls).isEmpty();

            try (var reader = ExactSourceFileReader.open(task, 0, bytes -> {}, () -> {}, providers, clock::get)) {
                assertThat(selected).hasValue(1);
                assertThat(fixture.calls).containsExactly("HEAD versionId=original null");
                clock.set(2000);
                var destination = ByteBuffer.allocate(16);
                assertThatThrownBy(() -> reader.readAt(0, 16, destination)).hasMessageContaining("deadline expired");
                assertThat(destination.position()).isZero();
                assertThat(fixture.calls).containsExactly("HEAD versionId=original null");
            }
        }
    }

    @Test
    void expiryDuringProviderSelectionDoesNotEnterHistoricalStat() throws Exception {
        try (var fixture = new Fixture(StorageType.S3, directory)) {
            var clock = new AtomicLong(1000);
            var task = fixture.task(fixture.storage, 2000);
            var actual = fixture.providers().apply(StorageType.S3);
            var closes = new AtomicInteger();
            ObjectStoreAccessorProvider owner = new ObjectStoreAccessorProvider() {
                @Override public StorageType storageType() { return actual.storageType(); }
                @Override public org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor(
                        org.pangrova.filesystem.api.profile.StorageProfile profile) {
                    var accessor = actual.accessor(profile);
                    clock.set(2000);
                    return accessor;
                }
                @Override public void close() {
                    closes.incrementAndGet();
                    actual.close();
                }
            };
            assertThatThrownBy(() -> ExactSourceFileReader.open(task, 0, bytes -> {}, () -> {}, type -> owner,
                    clock::get)).hasMessageContaining("deadline expired");
            assertThat(closes).hasValue(1);
            assertThat(fixture.calls).isEmpty();
        }
    }

    @Test
    void expiryDuringActualProviderRangeNeverPublishesOrRefundsTheAdmittedWindow() throws Exception {
        try (var fixture = new Fixture(StorageType.OSS, directory)) {
            var task = fixture.task(fixture.storage, 2000);
            var charged = new AtomicLong();
            try (var reader = ExactSourceFileReader.open(task, 0, charged::addAndGet, () -> {},
                    fixture.providers(), () -> fixture.calls.size() > 1 ? 2000 : 1000)) {
                var destination = ByteBuffer.allocateDirect(32);
                assertThatThrownBy(() -> reader.readAt(100, 32, destination)).hasMessageContaining("deadline expired");
                assertThat(destination.position()).isZero();
                assertThat(charged).hasValue(32);
                assertThat(fixture.calls).containsExactly("HEAD versionId=original null",
                        "GET versionId=original bytes=100-131");
            }
        }
    }

    @Test
    void repeatedClosePreservesUnsuccessfulProviderCleanupInsteadOfAFalseSuccess() throws Exception {
        try (var fixture = new Fixture(StorageType.S3, directory)) {
            var actual = fixture.providers().apply(StorageType.S3);
            var closes = new AtomicInteger();
            var cleanupFailure = new IllegalStateException("observed provider cleanup failure");
            ObjectStoreAccessorProvider owner = new ObjectStoreAccessorProvider() {
                @Override public StorageType storageType() { return actual.storageType(); }
                @Override public org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor(
                        org.pangrova.filesystem.api.profile.StorageProfile profile) {
                    return actual.accessor(profile);
                }
                @Override public void close() {
                    closes.incrementAndGet();
                    actual.close();
                    throw cleanupFailure;
                }
            };
            var reader = ExactSourceFileReader.open(fixture.task(), 0, bytes -> {}, () -> {}, type -> owner,
                    System::currentTimeMillis);
            assertThatThrownBy(reader::close).isSameAs(cleanupFailure);
            assertThatThrownBy(reader::close).hasCause(cleanupFailure);
            assertThat(closes).hasValue(1);
            assertThatThrownBy(() -> reader.readAt(0, 1, ByteBuffer.allocate(1))).hasMessageContaining("closed");
            assertThat(fixture.calls).containsExactly("HEAD versionId=original null");
        }
    }

    @Test
    void cnameWorkerTaskUsesActualCustomDnsOriginAndHistoricalProvider() throws Exception {
        Path hosts = directory.resolve("hosts");
        Files.writeString(hosts, "127.0.0.1 localhost " + CNAME_HOST + "\n");
        Path output = directory.resolve("cname-child.log");
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var child = new ProcessBuilder(java, "-Xmx96m", "-Djdk.net.hosts.file=" + hosts, "-cp", cp,
                ExactSourceFileReaderTest.class.getName(), directory.toString()).redirectErrorStream(true)
                .redirectOutput(output.toFile()).start();
        try {
            assertThat(child.waitFor(45, TimeUnit.SECONDS)).as("CNAME Worker component exits").isTrue();
            assertThat(child.exitValue()).as("CNAME Worker result: %s", Files.readString(output)).isZero();
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    /** Dedicated local DNS/TLS test process; no native route is enabled. */
    public static void main(String[] args) throws Exception {
        try (var fixture = new Fixture(StorageType.OSS, Path.of(args[0]), true)) {
            exercise(fixture);
            assertThat(fixture.auth).allSatisfy(value -> assertThat(value).startsWith("OSS4-HMAC-SHA256"));
            assertThat(fixture.otherTouched).isFalse();
        }
    }

    private static void exercise(Fixture fixture) throws Exception {
        var charged = new AtomicLong();
        var budget = new AtomicLong(COUNT + 25);
        java.util.function.LongConsumer reserve = bytes -> {
            if (bytes > budget.get() - charged.get()) throw new IllegalStateException("grant exhausted");
            charged.addAndGet(bytes);
        };
        var reader = fixture.type == StorageType.S3
                ? ExactSourceFileReader.open(fixture.task(), 0, reserve, () -> {})
                : ExactSourceFileReader.open(fixture.task(), 0, reserve, () -> {}, fixture.providers(), System::currentTimeMillis);
        try (reader) {
            assertThat(reader.size()).isEqualTo(SIZE);
            var body = ByteBuffer.allocateDirect(COUNT + 7);
            body.position(7);
            reader.readAt(OFFSET, COUNT, body);
            assertThat(body.position()).isEqualTo(COUNT + 7);
            byte[] expected = new byte[COUNT];
            for (int i = 0; i < COUNT; i++) expected[i] = pattern(OFFSET + i);
            byte[] actual = new byte[COUNT];
            body.duplicate().position(7).get(actual);
            assertThat(actual).isEqualTo(expected);
            assertThat(charged).hasValue(COUNT);
            assertThat(fixture.calls).containsExactly("HEAD versionId=original null",
                    "GET versionId=original bytes=" + OFFSET + "-" + (OFFSET + COUNT - 1));

            int before = fixture.calls.size();
            assertThatThrownBy(() -> reader.readAt(SIZE - 1, 2, ByteBuffer.allocate(2)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> reader.readAt(0, ExactObjectRangeTransfer.MAX_RANGE_BYTES + 1,
                    ByteBuffer.allocate(1))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> reader.readAt(0, 26, ByteBuffer.allocate(26)))
                    .hasMessageContaining("grant exhausted");
            assertThat(fixture.calls).hasSize(before);
            assertThat(charged).hasValue(COUNT);

            fixture.badRangeStatus = true;
            var denied = ByteBuffer.allocate(5);
            assertThatThrownBy(() -> reader.readAt(7, 5, denied)).isInstanceOf(Exception.class);
            assertThat(denied.position()).isZero();
            assertThat(charged).hasValue(COUNT + 5);
            fixture.badRangeStatus = false;
            fixture.badRangeVersion = true;
            assertThatThrownBy(() -> reader.readAt(7, 5, denied)).isInstanceOf(Exception.class);
            assertThat(denied.position()).isZero();
            assertThat(charged).hasValue(COUNT + 10);
            fixture.badRangeVersion = false;
            fixture.unavailableRange = true;
            before = fixture.calls.size();
            assertThatThrownBy(() -> reader.readAt(7, 5, denied)).isInstanceOf(Exception.class);
            assertThat(fixture.calls).hasSize(before + 1);
            assertThat(charged).hasValue(COUNT + 15);
            fixture.unavailableRange = false;
            fixture.truncatedRange = true;
            assertThatThrownBy(() -> reader.readAt(7, 5, denied)).isInstanceOf(Exception.class);
            assertThat(denied.position()).isZero();
            assertThat(charged).hasValue(COUNT + 20);
            fixture.truncatedRange = false;
            fixture.overlongRange = true;
            assertThatThrownBy(() -> reader.readAt(7, 5, denied)).isInstanceOf(Exception.class);
            assertThat(denied.position()).isZero();
            assertThat(charged).hasValue(COUNT + 25);
            assertThat(fixture.otherTouched).isFalse();
        }
        assertThatThrownBy(() -> reader.readAt(0, 1, ByteBuffer.allocate(1)))
                .isInstanceOf(IllegalStateException.class);
        int requests = fixture.calls.size();
        var drift = fixture.storage.toBuilder().setWarehouseUri(fixture.root + "-other").build();
        assertThatThrownBy(() -> ExactSourceFileReader.open(fixture.task(drift), 0, reserve, () -> {},
                fixture.providers(), System::currentTimeMillis)).isInstanceOf(RuntimeException.class);
        assertThat(fixture.calls).hasSize(requests);
    }

    private static byte pattern(long position) {
        return (byte) (position % 251);
    }

    private static final class Fixture implements AutoCloseable {
        final StorageType type;
        final boolean cname;
        final HttpServer server;
        final TestTlsAuthority tls;
        final SSLContext trust;
        final String endpoint;
        final String root;
        final DataSplit split;
        final ObjectStoreExecutionBinding storage;
        final List<String> calls = java.util.Collections.synchronizedList(new ArrayList<>());
        final List<String> auth = java.util.Collections.synchronizedList(new ArrayList<>());
        volatile boolean badRangeStatus;
        volatile boolean badRangeVersion;
        volatile boolean unavailableRange;
        volatile boolean truncatedRange;
        volatile boolean overlongRange;
        volatile boolean otherTouched;

        Fixture(StorageType type, Path directory) throws Exception {
            this(type, directory, false);
        }

        Fixture(StorageType type, Path directory, boolean cname) throws Exception {
            this.type = type;
            this.cname = cname;
            if (type == StorageType.OSS) {
                tls = new TestTlsAuthority(directory);
                String host = cname ? CNAME_HOST : "localhost";
                var identity = tls.issue("exact-source", host, false);
                var https = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
                https.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(tls.root(), identity)));
                server = https;
                trust = trustContext(directory, tls);
                endpoint = "https://" + host + ":" + server.getAddress().getPort();
            } else {
                tls = null;
                trust = null;
                server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            }
            server.createContext("/", this::serve);
            server.start();
            String scheme = type.name().toLowerCase(java.util.Locale.ROOT);
            root = scheme + "://bucket/warehouse";
            String file = root + "/file.parquet";
            String region = type == StorageType.S3 ? "us-east-1" : "cn-hangzhou";
            var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                    .setCatalogIncarnationId("instance").setCatalogRevision(1)
                    .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
            var settings = ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog).setTenantId("tenant")
                    .setWarehouseUri(root);
            if (type == StorageType.S3) {
                settings.setS3(S3ExecutionSettings.newBuilder().setEndpoint(endpoint).setRegion(region)
                        .setPathStyleAccess(true).setAccessKey("fixture").setSecretKey("fixture-secret"));
            } else {
                var oss = OssExecutionSettings.newBuilder().setEndpoint(endpoint).setRegion(region)
                        .setPathStyleAccess(!cname).setTlsEnabled(true).setAccessKey("fixture").setSecretKey("fixture-secret");
                if (cname) oss.setAddressingMode(OssExecutionSettings.AddressingMode.ADDRESSING_MODE_CNAME);
                settings.setOss(oss);
            }
            storage = settings.build();
            var route = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE, type, root,
                    endpoint, region, Map.of(), cname
                            ? Map.of("path-style-access", "false", StorageAddressingMode.OPTION, "cname")
                            : Map.of("path-style-access", "true"));
            var ordinary = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                    "iceberg", "lake.db.records", "1", file, file, 0, SIZE, Map.of(),
                    FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                            .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(
                                    IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT).setSnapshotId(1)
                                    .setDataFileSizeBytes(SIZE)).build())).toBuilder().setCatalog(catalog).build();
            split = ExactSourceReadContract.attach(ordinary, route.exactRevision("file.parquet", "original", SIZE));
        }

        TaskRequest task() { return task(storage); }

        TaskRequest task(ObjectStoreExecutionBinding selected) {
            return task(selected, System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(2));
        }

        TaskRequest task(ObjectStoreExecutionBinding selected, long deadline) {
            return TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                    .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId("fixture-query").setTaskId("fixture-task")
                            .setControlEpoch(1).setPlanEpoch(1).setFencingToken(1)
                            .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("fixture-owner")
                                    .setOwnerIncarnation("fixture-incarnation").setFencingToken(1)))
                    .setTaskKind(TaskKind.TASK_KIND_READ)
                    .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("fixture-reader"))
                    .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("fixture-grant").setCpuSlots(1)
                            .setNativeMemoryBytes(64L * 1024 * 1024).setObjectStoreReadBytes(SIZE))
                    .setDeadlineEpochMs(deadline).addSplits(split).addWorkerLocalStorageBindings(selected).build();
        }

        Function<StorageType, ObjectStoreAccessorProvider> providers() {
            return requested -> {
                if (requested != type) throw new AssertionError("Provider alias attempted");
                return type == StorageType.OSS
                        ? new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture-secret"),
                                trust)
                        : ObjectStoreProviders.open(type, ExactSourceFileReader.class.getClassLoader());
            };
        }

        private void serve(HttpExchange exchange) throws IOException {
            try (exchange) {
                String method = exchange.getRequestMethod();
                String query = exchange.getRequestURI().getRawQuery();
                String range = exchange.getRequestHeaders().getFirst("Range");
                calls.add(method + " " + query + " " + range);
                auth.add(exchange.getRequestHeaders().getFirst("Authorization"));
                String path = cname ? "/warehouse/file.parquet" : "/bucket/warehouse/file.parquet";
                if (!"versionId=original".equals(query) || !path.equals(exchange.getRequestURI().getPath())) {
                    otherTouched = true;
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                String header = type == StorageType.S3 ? "x-amz-version-id" : "x-oss-version-id";
                exchange.getResponseHeaders().set(header, badRangeVersion ? "replacement" : "original");
                exchange.getResponseHeaders().set("ETag", "\"receipt\"");
                exchange.getResponseHeaders().set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
                if ("HEAD".equals(method)) {
                    exchange.getResponseHeaders().set("Content-Length", Long.toString(SIZE));
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                if (unavailableRange) {
                    byte[] error = "<Error><Code>SlowDown</Code></Error>".getBytes(
                            java.nio.charset.StandardCharsets.US_ASCII);
                    exchange.sendResponseHeaders(503, error.length);
                    exchange.getResponseBody().write(error);
                    return;
                }
                if (!"GET".equals(method) || range == null || !range.startsWith("bytes=")) {
                    otherTouched = true;
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                String[] limits = range.substring(6).split("-", -1);
                long start = Long.parseLong(limits[0]);
                long end = Long.parseLong(limits[1]);
                int count = Math.toIntExact(end - start + 1);
                exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + SIZE);
                int transmitted = truncatedRange ? count - 1 : overlongRange ? count + 1 : count;
                exchange.sendResponseHeaders(badRangeStatus ? 200 : 206, overlongRange ? count + 1 : count);
                byte[] chunk = new byte[Math.min(count, 64 * 1024)];
                for (int sent = 0; sent < transmitted;) {
                    int bytes = Math.min(chunk.length, transmitted - sent);
                    for (int i = 0; i < bytes; i++) chunk[i] = pattern(start + sent + i);
                    exchange.getResponseBody().write(chunk, 0, bytes);
                    sent += bytes;
                }
            }
        }

        @Override public void close() throws Exception {
            server.stop(0);
            if (tls != null) tls.close();
        }
    }

    private static SSLContext trustContext(Path directory, TestTlsAuthority tls) throws Exception {
        char[] password = "fixture".toCharArray();
        Path file = Files.createTempFile(directory, "trust-", ".jks");
        TestHttpsEndpoint.writeTrustStore(file, tls.root(), password);
        var store = KeyStore.getInstance("JKS");
        try (var input = Files.newInputStream(file)) {
            store.load(input, password);
        }
        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(store);
        var context = SSLContext.getInstance("TLS");
        context.init(null, trust.getTrustManagers(), null);
        return context;
    }
}
