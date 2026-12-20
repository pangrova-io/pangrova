package org.pangrova.testing.integration.e2e.jni;

import com.google.protobuf.ByteString;
import io.substrait.proto.Plan;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.RuntimeInitConfig;
import org.pangrova.protocol.v2.S3ExecutionSettings;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.worker.exception.JniCallException;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.memory.NativeMemoryCoordinator;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Reads an actual MinIO Parquet object through the pinned SDK in a fresh Native process. */
@E2ETest
@org.junit.jupiter.api.Tag("native-required")
class NativeS3ReadEvidenceE2ETest extends ContainerTestBase {
    private static final Logger LOG = LoggerFactory.getLogger(NativeS3ReadEvidenceE2ETest.class);
    private static final String BUCKET = "native-scan-evidence";
    private static final String OBJECT = "warehouse/table/scan.parquet";
    private static final String ACCESS_KEY = "test-native-s3";
    private static final String SECRET_KEY = "test-native-s3-secret";
    private static final long MEMORY = 256L * 1024 * 1024;
    private static final int ROWS = 8192;

    @TempDir Path directory;

    @Test
    void pinnedIcebergLengthEliminatesOneRealS3HeadAndRetainsTheReadEvidence() throws Exception {
        try (var minio = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", ACCESS_KEY).withEnv("MINIO_ROOT_PASSWORD", SECRET_KEY)
                .withCommand("server", "/data")) {
            minio.start();
            var endpoint = new URI("http", null, minio.getHost(), minio.getMappedPort(9000), null, null, null);
            Path file = writeParquet("scan", ROWS);
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY))).build()) {
                objects.createBucket(request -> request.bucket(BUCKET));
                objects.putObject(request -> request.bucket(BUCKET).key(OBJECT), RequestBody.fromFile(file));
            }
            runNative(endpoint, Files.size(file), "");

            var measured = report("unqualified");
            var pinned = report("pinned");
            assertThat(measured.getReturnedBytes()).isPositive().isEqualTo(pinned.getReturnedBytes());
            assertThat(measured.getS3ResponseBodyBytes()).isPositive().isEqualTo(pinned.getS3ResponseBodyBytes());
            assertThat(measured.getS3SdkAttempts()).isEqualTo(pinned.getS3SdkAttempts() + 1);
            assertThat(measured.getS3SdkRetries()).isZero();
            assertThat(pinned.getS3SdkRetries()).isZero();
            var rejected = TaskReport.parseFrom(Files.readAllBytes(directory.resolve("rejected.report")));
            assertThat(rejected.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);
            assertThat(rejected.getNativeObjectReads().getS3SdkAttempts()).isPositive();
            var cacheFill = report("cache-fill");
            var warm = report("warm");
            var differentTenant = report("different-tenant");
            var differentRevision = report("different-revision");
            var rejectedWithCache = TaskReport.parseFrom(
                    Files.readAllBytes(directory.resolve("rejected-with-cache.report")));
            // A pinned file length saves a HEAD, but cannot authorize reusing an unversioned object.
            assertThat(cacheFill.getS3SdkAttempts()).isPositive();
            assertThat(warm.getS3SdkAttempts()).isEqualTo(cacheFill.getS3SdkAttempts());
            assertThat(warm.getS3ResponseBodyBytes()).isEqualTo(cacheFill.getS3ResponseBodyBytes()).isPositive();
            assertThat(cacheFill.getParquetRangeFillBytes()).isZero();
            assertThat(warm.getParquetRangeHitBytes()).isZero();
            assertThat(differentTenant.getS3SdkAttempts()).isEqualTo(cacheFill.getS3SdkAttempts());
            assertThat(differentRevision.getS3SdkAttempts()).isEqualTo(cacheFill.getS3SdkAttempts());
            assertThat(rejectedWithCache.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);
            assertThat(rejectedWithCache.getNativeObjectReads().getS3SdkAttempts()).isPositive();
            LOG.info("event=native_s3_cache_authority fill={} warm={} otherTenant={} otherRevision={} rejected={}",
                    cacheFill.getS3SdkAttempts(), warm.getS3SdkAttempts(), differentTenant.getS3SdkAttempts(),
                    differentRevision.getS3SdkAttempts(), rejectedWithCache.getNativeObjectReads().getS3SdkAttempts());
            LOG.info("event=native_s3_read_evidence measuredAttempts={} pinnedAttempts={} returnedBytes={} "
                            + "responseBodyBytes={} rejectedAttempts={}",
                    measured.getS3SdkAttempts(), pinned.getS3SdkAttempts(), pinned.getReturnedBytes(),
                    pinned.getS3ResponseBodyBytes(), rejected.getNativeObjectReads().getS3SdkAttempts());
        }
    }

    @Test
    void requiresTheOriginalVersionAndCurrentAuthorityForWarmParquetReads() throws Exception {
        try (var minio = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", ACCESS_KEY).withEnv("MINIO_ROOT_PASSWORD", SECRET_KEY)
                .withCommand("server", "/data")) {
            minio.start();
            var endpoint = new URI("http", null, minio.getHost(), minio.getMappedPort(9000), null, null, null);
            byte[] old = Files.readAllBytes(writeParquet("original", ROWS / 2));
            byte[] current = Files.readAllBytes(writeParquet("current", ROWS));
            int size = Math.max(old.length, current.length);
            String version;
            String replacement;
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY))).build()) {
                objects.createBucket(request -> request.bucket(BUCKET));
                objects.putBucketVersioning(request -> request.bucket(BUCKET).versioningConfiguration(
                        configuration -> configuration.status(BucketVersioningStatus.ENABLED)));
                version = objects.putObject(request -> request.bucket(BUCKET).key(OBJECT),
                        RequestBody.fromBytes(padBeforeFooter(old, size))).versionId();
                assertThat(version).isNotBlank();
                replacement = objects.putObject(request -> request.bucket(BUCKET).key(OBJECT),
                        RequestBody.fromBytes(padBeforeFooter(current, size))).versionId();
                assertThat(replacement).isNotBlank().isNotEqualTo(version);
            }
            runNative(endpoint, size, version);
            report("current", ROWS);
            var original = report("original", ROWS / 2);
            var repeated = report("original-warm", ROWS / 2);
            assertThat(original.getReturnedBytes()).isPositive();
            assertThat(original.getParquetRangeFillBytes()).isPositive();
            assertThat(repeated.getParquetRangeHitBytes()).isGreaterThanOrEqualTo(original.getParquetRangeFillBytes());
            assertThat(repeated.getPayloadCalls()).isLessThan(original.getPayloadCalls());
            assertThat(repeated.getMetadataCalls()).isGreaterThan(original.getMetadataCalls());
            for (String other : java.util.List.of("original-tenant", "original-revision")) {
                var isolated = report(other, ROWS / 2);
                assertThat(isolated.getParquetRangeFillBytes()).isEqualTo(original.getParquetRangeFillBytes());
                assertThat(isolated.getPayloadCalls()).isEqualTo(original.getPayloadCalls());
            }
            var denied = TaskReport.parseFrom(Files.readAllBytes(directory.resolve("original-denied.report")));
            assertThat(denied.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);
            assertThat(denied.getNativeObjectReads().getParquetRangeHitBytes()).isZero();
            assertThat(denied.getNativeObjectReads().getFailedCalls()).isPositive();
            LOG.info("event=exact_parquet_scope fillBytes={} hitBytes={} coldCalls={} warmCalls={} checks={}",
                    original.getParquetRangeFillBytes(), repeated.getParquetRangeHitBytes(),
                    original.getPayloadCalls(), repeated.getPayloadCalls(), repeated.getMetadataCalls());
            var missing = TaskReport.parseFrom(Files.readAllBytes(directory.resolve("missing.report")));
            assertThat(missing.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);

            // The first process has exited. No in-process RAM or credentials survive this boundary.
            var pages = directory.resolve("data-pages/pages-0");
            assertThat(Files.size(pages)).isPositive();
            assertThat(Files.size(pages.resolveSibling("pages-0.cpt"))).isPositive();
            // Compare two reopenings of the same checkpoint. The restore process fills
            // additional scopes and may evict the original run before its own shutdown.
            var damagedPages = Files.createDirectory(directory.resolve("corrupt-pages"),
                    java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                            java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")));
            try (var files = Files.list(pages.getParent())) {
                for (var source : files.filter(f -> f.getFileName().toString().startsWith("pages-")).toList()) {
                    var copy = damagedPages.resolve(source.getFileName());
                    Files.copy(source, copy);
                    assertThat(Files.mismatch(source, copy)).isEqualTo(-1);
                }
            }
            runNative(endpoint, size, version, "restore", replacement);
            var deniedRestore = rejected("restore-denied");
            assertThat(deniedRestore.getFailedCalls()).isPositive();
            var exhausted = rejected("restore-exhausted");
            assertThat(exhausted.getRequestedBytes()).isLessThanOrEqualTo(1);
            assertThat(exhausted.getPayloadCalls()).isZero();
            var restored = report("restored", ROWS / 2);
            assertThat(restored.getParquetRangeFillBytes()).isZero();
            assertThat(restored.getParquetRangeHitBytes()).isEqualTo(repeated.getParquetRangeHitBytes()).isPositive();
            assertThat(restored.getRequestedBytes()).isEqualTo(repeated.getRequestedBytes())
                    .isGreaterThanOrEqualTo(restored.getParquetRangeHitBytes());
            assertThat(restored.getMetadataCalls()).isEqualTo(repeated.getMetadataCalls()).isPositive();
            assertThat(restored.getPayloadCalls()).isEqualTo(repeated.getPayloadCalls());
            for (String other : java.util.List.of("restore-tenant", "restore-revision", "restore-version")) {
                var isolated = report(other, other.equals("restore-version") ? ROWS : ROWS / 2);
                assertThat(isolated.getParquetRangeFillBytes()).isPositive();
                assertThat(isolated.getPayloadCalls()).isGreaterThan(restored.getPayloadCalls());
            }
            LOG.info("event=exact_parquet_restored hitBytes={} checks={} payloadCalls={}",
                    restored.getParquetRangeHitBytes(), restored.getMetadataCalls(), restored.getPayloadCalls());

            // Corrupt the isolated shard, leaving its index and the authorized original intact.
            // Reading the original as a fallback here would turn this into a false success.
            try (var file = FileChannel.open(damagedPages.resolve("pages-0"), StandardOpenOption.WRITE)) {
                var damaged = ByteBuffer.allocate(1024 * 1024);
                while (file.position() < file.size()) {
                    damaged.clear();
                    damaged.limit((int) Math.min(damaged.capacity(), file.size() - file.position()));
                    while (damaged.hasRemaining()) {
                        file.write(damaged);
                    }
                }
            }
            runNative(endpoint, size, version, "corrupt", "");
            var corrupt = rejected("corrupt");
            assertThat(corrupt.getMetadataCalls()).isPositive();
            assertThat(corrupt.getFailedCalls()).isZero();
        }
    }

    // Parquet data-page offsets remain unchanged when padding precedes the footer metadata.
    private static byte[] padBeforeFooter(byte[] parquet, int length) {
        int footerLength = ByteBuffer.wrap(parquet, parquet.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        int footerStart = parquet.length - 8 - footerLength;
        byte[] padded = new byte[length];
        System.arraycopy(parquet, 0, padded, 0, footerStart);
        System.arraycopy(parquet, footerStart, padded, length - 8 - footerLength, footerLength + 8);
        return padded;
    }

    private Path writeParquet(String name, int rows) throws Exception {
        Path file = directory.resolve(name + ".parquet");
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        try (var writer = Parquet.writeData(org.apache.iceberg.Files.localOutput(file.toFile())).schema(schema)
                .withSpec(PartitionSpec.unpartitioned()).createWriterFunc(GenericParquetWriter::create).build()) {
            for (long id = 0; id < rows; id++) {
                var row = GenericRecord.create(schema);
                row.setField("id", id);
                writer.write(row);
            }
        }
        return file;
    }

    private void runNative(URI endpoint, long size, String version) throws Exception {
        runNative(endpoint, size, version, "initial", "");
    }

    private void runNative(URI endpoint, long size, String version, String phase, String replacement) throws Exception {
        var java = Path.of(System.getProperty("java.home"), "bin", "java");
        var log = directory.resolve("native-s3-" + phase + ".log");
        var process = new ProcessBuilder(java.toString(), "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                NativeProbe.class.getName(), directory.toString(), endpoint.toString(), Long.toString(size),
                version, phase, replacement)
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertThat(process.waitFor(70, TimeUnit.SECONDS)).as("Native S3 process finished").isTrue();
            assertThat(process.exitValue()).as("Native S3 log %s", Files.readString(log)).isZero();
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(10, TimeUnit.SECONDS);
            }
        }
    }

    private org.pangrova.protocol.v2.NativeObjectReadStats rejected(String label) throws Exception {
        var report = TaskReport.parseFrom(Files.readAllBytes(directory.resolve(label + ".report")));
        assertThat(report.getState()).as("%s", label).isEqualTo(TaskState.TASK_STATE_FAILED);
        assertThat(report.hasNativeObjectReads()).isTrue();
        var reads = report.getNativeObjectReads();
        assertThat(reads.getParquetRangeHitBytes()).isZero();
        assertThat(reads.getParquetRangeFillBytes()).isZero();
        return reads;
    }

    private org.pangrova.protocol.v2.NativeObjectReadStats report(String label) throws Exception {
        return report(label, ROWS);
    }

    private org.pangrova.protocol.v2.NativeObjectReadStats report(String label, int expectedRows) throws Exception {
        var report = TaskReport.parseFrom(Files.readAllBytes(directory.resolve(label + ".report")));
        assertThat(report.getState()).as("%s", report.getError()).isEqualTo(TaskState.TASK_STATE_FINISHED);
        assertThat(report.getNativeTaskStats().getOperatorStatsList()).anySatisfy(operator -> {
            assertThat(operator.getOperatorType()).isEqualTo("TableScan");
            assertThat(operator.getOutputRows()).isEqualTo(expectedRows);
        });
        assertThat(report.hasNativeObjectReads()).isTrue();
        return report.getNativeObjectReads();
    }

    /** Uses the production JNI-only catalog binding in a fresh Native process. */
    public static final class NativeProbe {
        private NativeProbe() {}

        public static void main(String[] args) throws Exception {
            var directory = Path.of(args[0]);
            long bytes = Long.parseLong(args[2]);
            var configuration = RuntimeInitConfig.newBuilder().setMaxMemoryBytes(MEMORY).setIoThreadCount(2).build();
            // A Velox SSD shard owns whole 64 MiB regions and a private directory.
            var cached = configuration.toBuilder().setCacheEnabled(true).setRamCacheBytes(64L * 1024 * 1024)
                    .setSsdShards(1).setSsdCacheBytes(64L * 1024 * 1024)
                    .setCheckpointIntervalBytes(4L * 1024 * 1024)
                    .setSsdCachePath(directory.resolve(args[4].equals("corrupt") ? "corrupt-pages" : "data-pages")
                            .toAbsolutePath().toString())
                    .setArtifactCachePath(directory.resolve("artifact-cache").toString())
                    .setArtifactCacheBytes(64L * 1024 * 1024)
                    .setArtifactIndexMemoryBytes(8L * 1024 * 1024).build();
            try {
                if (!args[3].isEmpty()) {
                    startRuntime(cached);
                    if (args[4].equals("restore")) {
                        scan(directory.resolve("restore-denied.report"), bytes, bytes, args[1],
                                "denied-native-fixture", "e2e", 1, args[3]);
                        scan(directory.resolve("restore-exhausted.report"), bytes, bytes, args[1],
                                ACCESS_KEY, "e2e", 1, args[3], 1);
                        scan(directory.resolve("restored.report"), bytes, bytes, args[1],
                                ACCESS_KEY, "e2e", 1, args[3]);
                        scan(directory.resolve("restore-tenant.report"), bytes, bytes, args[1],
                                ACCESS_KEY, "restart-peer", 1, args[3]);
                        scan(directory.resolve("restore-revision.report"), bytes, bytes, args[1],
                                ACCESS_KEY, "e2e", 3, args[3]);
                        scan(directory.resolve("restore-version.report"), bytes, bytes, args[1],
                                ACCESS_KEY, "e2e", 1, args[5]);
                        return;
                    }
                    if (args[4].equals("corrupt")) {
                        scan(directory.resolve("corrupt.report"), bytes, bytes, args[1],
                                ACCESS_KEY, "e2e", 1, args[3]);
                        return;
                    }
                    scan(directory.resolve("current.report"), bytes, bytes, args[1], ACCESS_KEY);
                    scan(directory.resolve("original.report"), bytes, bytes, args[1], ACCESS_KEY, "e2e", 1, args[3]);
                    scan(directory.resolve("original-warm.report"), bytes, bytes, args[1], ACCESS_KEY, "e2e", 1, args[3]);
                    scan(directory.resolve("original-tenant.report"), bytes, bytes, args[1],
                            ACCESS_KEY, "peer", 1, args[3]);
                    scan(directory.resolve("original-revision.report"), bytes, bytes, args[1],
                            ACCESS_KEY, "e2e", 2, args[3]);
                    scan(directory.resolve("original-denied.report"), bytes, bytes, args[1],
                            "denied-native-fixture", "e2e", 1, args[3]);
                    scan(directory.resolve("missing.report"), bytes, bytes, args[1], ACCESS_KEY, "e2e", 1,
                            java.util.UUID.randomUUID().toString());
                    return;
                }
                startRuntime(configuration);
                assertThatThrownBy(NativeRuntime::finalizeNativeProcess)
                        .isInstanceOf(JniCallException.class).hasMessageContaining("must shut down");
                scan(directory.resolve("unqualified.report"), bytes, 0, args[1], ACCESS_KEY);
                NativeRuntime.shutdownNativeRuntime();

                startRuntime(configuration);
                scan(directory.resolve("pinned.report"), bytes, bytes, args[1], ACCESS_KEY);
                scan(directory.resolve("rejected.report"), bytes, bytes, args[1], "denied-native-fixture");
                NativeRuntime.shutdownNativeRuntime();

                startRuntime(cached);
                scan(directory.resolve("cache-fill.report"), bytes, bytes, args[1], ACCESS_KEY);
                scan(directory.resolve("warm.report"), bytes, bytes, args[1], ACCESS_KEY);
                scan(directory.resolve("different-tenant.report"), bytes, bytes, args[1], ACCESS_KEY, "peer", 1);
                scan(directory.resolve("different-revision.report"), bytes, bytes, args[1], ACCESS_KEY, "e2e", 2);
                scan(directory.resolve("rejected-with-cache.report"), bytes, bytes, args[1], "denied-native-fixture");
            } finally {
                NativeRuntime.shutdownNativeRuntime();
                NativeRuntime.finalizeNativeProcess();
            }
            NativeRuntime.finalizeNativeProcess();
            assertThatThrownBy(() -> startRuntime(configuration))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("have been finalized");
        }

        private static void startRuntime(RuntimeInitConfig configuration) {
            NativeRuntime.initNativeRuntime(configuration.toByteArray(),
                    new NativeMemoryCoordinator(MEMORY, new MemoryArbitrator(MEMORY, 0)));
            NativeCapabilityLoader.finalizeStartup();
        }

        private static void scan(Path receipt, long bytes, long pinnedBytes, String endpoint, String accessKey)
                throws Exception {
            scan(receipt, bytes, pinnedBytes, endpoint, accessKey, "e2e", 1);
        }

        private static void scan(Path receipt, long bytes, long pinnedBytes, String endpoint, String accessKey,
                String tenantId, long catalogRevision) throws Exception {
            scan(receipt, bytes, pinnedBytes, endpoint, accessKey, tenantId, catalogRevision, null);
        }

        private static void scan(Path receipt, long bytes, long pinnedBytes, String endpoint, String accessKey,
                String tenantId, long catalogRevision, String version) throws Exception {
            scan(receipt, bytes, pinnedBytes, endpoint, accessKey, tenantId, catalogRevision, version, 16 * bytes);
        }

        private static void scan(Path receipt, long bytes, long pinnedBytes, String endpoint, String accessKey,
                String tenantId, long catalogRevision, String version, long readBytes) throws Exception {
            var plan = Plan.newBuilder();
            org.pangrova.protocol.substrait.SubstraitProtocolVersion.stamp(plan);
            var read = plan.addRelationsBuilder().getRootBuilder().addNames("id").getInputBuilder().getReadBuilder();
            read.getBaseSchemaBuilder().addNames("id").getStructBuilder().addTypesBuilder()
                    .getI64Builder().setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED);
            read.getNamedTableBuilder().addNames("scan");
            byte[] substrait = plan.build().toByteArray();
            var uri = "s3://" + BUCKET + "/" + OBJECT;
            var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("s3-test")
                    .setCatalogRevision(catalogRevision).setConnectorProvider("iceberg")
                    .setConfigurationFingerprint(ProtocolChecksums.sha256(endpoint.getBytes(StandardCharsets.UTF_8)))
                    .build();
            var request = TaskRequest.parseFrom(CanonicalNativeTask.valuesRequest()).toBuilder()
                    .setSubstraitPlan(ByteString.copyFrom(substrait))
                    .setSubstraitPlanChecksum(ProtocolChecksums.sha256(substrait))
                    .addWorkerLocalStorageBindings(ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog)
                            .setTenantId(tenantId).setWarehouseUri("s3://" + BUCKET + "/warehouse")
                            .setS3(S3ExecutionSettings.newBuilder().setEndpoint(endpoint).setRegion(Region.US_EAST_1.id())
                                    .setAccessKey(accessKey).setSecretKey(SECRET_KEY).setPathStyleAccess(true)))
                    .addSplits(DataSplit.newBuilder().setSplitId(receipt.getFileName().toString())
                            .setConnectorId("iceberg").setSourceId("scan").setSourceSnapshot("1")
                            .setDataObjectId(uri).setOpaqueLocation(uri).setLength(bytes).setCatalog(catalog)
                            .setFileDetail(FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                    .setIceberg(IcebergSplitDetail.newBuilder().setSnapshotId(1)
                                            .setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                                            .setDataFileSizeBytes(pinnedBytes))));
            if (version != null) {
                String tableRoot = "s3://" + BUCKET + "/warehouse/table";
                var route = ObjectLocation.forRoot(ExactSourceReadContract.ICEBERG_REVISION_PROFILE, StorageType.S3, tableRoot, endpoint,
                        Region.US_EAST_1.id(), Map.of(), Map.of("path-style-access", "true"));
                var ordinary = request.getSplits(0).toBuilder().setSplitId(
                        DataSplitProtoCodec.stableSplitId("iceberg", "scan", "1", uri, uri, 0, bytes)).build();
                request.setSplits(0, ExactSourceReadContract.attachIceberg(ordinary,
                        route.exactRevision("scan.parquet", version, bytes), tableRoot));
            }
            request.getSecurityBuilder().setTenantId(tenantId);
            request.getResourceGrantBuilder().setObjectStoreReadBytes(readBytes);
            long handle = NativeRuntime.nativeCreateTaskExecutor(request.build().toByteArray());
            byte[] report;
            try {
                NativeRuntime.nativeStartTask(handle);
                await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                    var terminal = TaskReport.parseFrom(NativeRuntime.nativeGetTaskStatus(handle));
                    assertThat(terminal.getState()).isIn(TaskState.TASK_STATE_FAILED, TaskState.TASK_STATE_FINISHED);
                });
            } finally {
                report = NativeRuntime.nativeReleaseExecutor(handle);
            }
            Files.write(receipt, report);
        }
    }
}
