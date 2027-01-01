package org.pangrova.server.meta.backup;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.function.IntSupplier;
import java.util.function.Consumer;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Actual pinned provider SDKs on independent TLS fixtures, not live cloud or durable root authority. */
class ExactRetentionExtensionSdkTest {
    private static final Duration IO = Duration.ofSeconds(5);
    private static final String OWNER = "123456789012";

    @Test void exactS3VersionExtensionNeverRepeatsUnknown(@TempDir Path dir) throws Exception {
        try (var fixture = new S3VersionedMultipartFixture(dir, "bucket", OWNER);
                var trust = fixture.trustInIsolatedJvm();
                var sdk = new S3ObjectStoreAccessorProvider(
                        software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider.create())) {
            var profile = profile(StorageType.S3, fixture.endpoint());
            var location = new ObjectLocation(profile, "root");
            exercise(sdk.accessor(profile), location,
                    (version, until) -> fixture.protectComplianceVersion("root/item", version, until),
                    fixture::loseRetentionAcknowledgement,
                    () -> (int) fixture.calls().stream().filter("retention-put"::equals).count(),
                    () -> (int) fixture.calls().stream().filter("put"::equals).count(), () -> fixture.requests().size());
            assertTrue(fixture.requests().stream().filter(r -> r.method().equals("PUT")
                    && String.valueOf(r.query()).contains("retention"))
                    .allMatch(r -> r.query().contains("versionId=") && r.authorization() != null));
            assertEquals(1, fixture.currentObjects().size());
        }
    }

    @Test void exactOssVersionExtensionNeverRepeatsUnknown(@TempDir Path dir) throws Exception {
        try (var ca = new TestTlsAuthority(dir)) {
            var leaf = ca.issue("oss-storage", "localhost", false);
            try (var fixture = OssVersionedObjectFixture.exactRetirement(
                    TestHttpsEndpoint.serverContext(ca.root(), leaf), bytes -> {
                        var crc = new com.aliyun.sdk.service.oss2.hash.CRC64();
                        crc.update(bytes, 0, bytes.length);
                        return crc.getValue();
                    });
                    var sdk = new OssObjectStoreAccessorProvider(
                            new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"),
                            TestHttpsEndpoint.trustContext(ca.root()))) {
                var profile = profile(StorageType.OSS, fixture.endpoint());
                var location = new ObjectLocation(profile, "root");
                exercise(sdk.accessor(profile), location,
                        (version, until) -> fixture.protectComplianceVersion("/bucket/root/item", version, until),
                        fixture::loseRetentionAcknowledgement,
                        () -> (int) fixture.requests().stream().filter(r -> r.method().equals("PUT")
                                && String.valueOf(r.query()).contains("retention")).count(),
                        () -> (int) fixture.requests().stream().filter(r -> r.method().equals("PUT")
                                && !String.valueOf(r.query()).contains("retention")).count(), () -> fixture.requests().size());
                assertTrue(fixture.requests().stream().filter(r -> r.method().equals("PUT")
                        && String.valueOf(r.query()).contains("retention"))
                        .allMatch(r -> r.query().contains("versionId=") && r.authorization() != null));
                assertEquals(1, fixture.currentObjects().size());
            }
        }
    }

    @Test void defaultAndSingleExplicitS3CompliancePut(@TempDir Path dir) throws Exception {
        try (var fixture = new S3VersionedMultipartFixture(dir, "bucket", OWNER);
                var trust = fixture.trustInIsolatedJvm();
                var sdk = new S3ObjectStoreAccessorProvider(
                        software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider.create())) {
            var profile = profile(StorageType.S3, fixture.endpoint());
            var location = new ObjectLocation(profile, "root");
            verifyDefaultAndRetainedPut(sdk.accessor(profile), location, fixture::defaultRetentionXml,
                    fixture::loseRetainedPutAcknowledgement,
                    () -> (int) fixture.calls().stream().filter("put"::equals).count(),
                    () -> fixture.requests().size(), "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>",
                    "</ObjectLockConfiguration>");
            assertTrue(fixture.observedSignedOwner());
            assertEquals(2, fixture.completedObjects());
        }
    }

    @Test void defaultAndSingleExplicitOssCompliancePut(@TempDir Path dir) throws Exception {
        try (var ca = new TestTlsAuthority(dir)) {
            var leaf = ca.issue("oss-storage", "localhost", false);
            try (var fixture = OssVersionedObjectFixture.exactRetirement(
                    TestHttpsEndpoint.serverContext(ca.root(), leaf), bytes -> {
                        var crc = new com.aliyun.sdk.service.oss2.hash.CRC64();
                        crc.update(bytes, 0, bytes.length);
                        return crc.getValue();
                    });
                    var sdk = new OssObjectStoreAccessorProvider(
                            new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"),
                            TestHttpsEndpoint.trustContext(ca.root()))) {
                var profile = profile(StorageType.OSS, fixture.endpoint());
                var location = new ObjectLocation(profile, "root");
                verifyDefaultAndRetainedPut(sdk.accessor(profile), location, fixture::defaultRetentionXml,
                        fixture::loseRetainedPutAcknowledgement,
                        () -> (int) fixture.requests().stream().filter(r -> r.method().equals("PUT")
                                && !String.valueOf(r.query()).contains("retention")).count(),
                        () -> fixture.requests().size(), "<ObjectWormConfiguration><ObjectWormEnabled>Enabled</ObjectWormEnabled>",
                        "</ObjectWormConfiguration>");
                assertEquals(2, fixture.currentObjects().size());
            }
        }
    }

    private static void verifyDefaultAndRetainedPut(ObjectStoreAccessor accessor, ObjectLocation location,
            Consumer<String> setDefault, Consumer<Boolean> lose, IntSupplier puts, IntSupplier requests,
            String open, String close) throws Exception {
        Instant required = Instant.now().truncatedTo(ChronoUnit.SECONDS).plusSeconds(3600);
        setDefault.accept(open + "<Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days>"
                + "</DefaultRetention></Rule>" + close);
        int before = requests.getAsInt();
        assertThrows(RuntimeException.class, () -> accessor.requireDefaultComplianceRetention(
                location, required, Duration.ZERO));
        assertEquals(before, requests.getAsInt());
        var observed = accessor.requireDefaultComplianceRetention(location, required, IO);
        assertEquals(Duration.ofDays(1), Duration.between(observed.observedAt(), observed.availableThrough()));
        assertEquals(Duration.ofDays(1), observed.maximumDefaultDuration());
        assertEquals(0, puts.getAsInt());
        setDefault.accept(open + "<Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>1</Days>"
                + "</DefaultRetention></Rule>" + close);
        assertThrows(RuntimeException.class, () -> accessor.requireDefaultComplianceRetention(location, required, IO));
        setDefault.accept(open + "<Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days><Years>1</Years>"
                + "</DefaultRetention></Rule>" + close);
        assertThrows(RuntimeException.class, () -> accessor.requireDefaultComplianceRetention(location, required, IO));
        setDefault.accept(open + "<Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Years>1</Years>"
                + "</DefaultRetention></Rule>" + close);
        var year = accessor.requireDefaultComplianceRetention(location, required, IO);
        assertEquals(Duration.ofDays(365), Duration.between(year.observedAt(), year.availableThrough()));
        assertEquals(Duration.ofDays(366), year.maximumDefaultDuration());
        setDefault.accept(open + "<Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days>"
                + "</DefaultRetention></Rule>" + close);
        assertThrows(RuntimeException.class, () -> accessor.requireDefaultComplianceRetention(
                location, required.plusSeconds(3 * 86_400), IO));
        assertEquals(0, puts.getAsInt());
        // Exact SDK retention header is on the same one newly authored PUT;
        // fixture independently stores it for version-scoped readback.
        byte[] data = {2, 4, 6};
        var receipt = accessor.putReservedComplianceRevision(location, "retained", new ByteArrayInputStream(data),
                data.length, "application/octet-stream", required, IO);
        assertEquals(1, puts.getAsInt());
        assertEquals(required, accessor.requireImmutableRetentionThrough(location, receipt, required, IO));
        try (var read = accessor.openRevisionRange(location, receipt, 0, data.length, IO)) {
            assertArrayEquals(data, read.readAllBytes());
        }
        lose.accept(true);
        assertThrows(RuntimeException.class, () -> accessor.putReservedComplianceRevision(location, "unknown",
                new ByteArrayInputStream(data), data.length, "application/octet-stream", required, IO));
        assertEquals(2, puts.getAsInt());
        // Missing ACK cannot manufacture a receipt or retry the original key.
        lose.accept(false);
    }

    private static StorageProfile profile(StorageType type, String endpoint) {
        return new StorageProfile("meta", type, "bucket", "root", endpoint,
                type == StorageType.S3 ? "us-east-1" : "cn-hangzhou",
                Map.of("access-key-id", "fixture-key", "secret-access-key", "fixture-secret"),
                type == StorageType.S3 ? Map.of("path-style-access", "true", StorageProfile.EXPECTED_BUCKET_OWNER, OWNER)
                        : Map.of("path-style-access", "true", "sse-type", "AES256"));
    }

    private static void exercise(ObjectStoreAccessor accessor, ObjectLocation location,
            BiConsumer<String, Instant> protect, Consumer<Boolean> lose, IntSupplier retentionPuts,
            IntSupplier contentPuts, IntSupplier requests) throws Exception {
        byte[] original = {1, 2, 3};
        var old = accessor.putReservedRevision(location, "item", new ByteArrayInputStream(original),
                original.length, "application/octet-stream", IO);
        byte[] next = {4, 5};
        var current = accessor.putReservedRevision(location, "item", new ByteArrayInputStream(next),
                next.length, "application/octet-stream", IO);
        assertNotEquals(old.versionId(), current.versionId());
        Instant prior = Instant.now().truncatedTo(ChronoUnit.SECONDS).plusSeconds(300);
        Instant first = prior.plusSeconds(300);
        Instant second = first.plusSeconds(300);
        protect.accept(old.versionId(), prior);
        int beforeInvalid = requests.getAsInt();
        assertThrows(IllegalArgumentException.class,
                () -> accessor.extendImmutableRetentionThrough(location, old, prior, prior, IO));
        assertThrows(RuntimeException.class,
                () -> accessor.extendImmutableRetentionThrough(location, old, prior, first, Duration.ZERO));
        assertThrows(RuntimeException.class,
                () -> accessor.extendImmutableRetentionThrough(new ObjectLocation(location.profile(), "other"),
                        old, prior, first, IO));
        assertEquals(beforeInvalid, requests.getAsInt());
        assertThrows(RuntimeException.class,
                () -> accessor.extendImmutableRetentionThrough(location, current, prior, first, IO));
        assertEquals(0, retentionPuts.getAsInt());
        assertEquals(first, accessor.extendImmutableRetentionThrough(location, old, prior, first, IO));
        assertEquals(1, retentionPuts.getAsInt());
        assertEquals(first, accessor.extendImmutableRetentionThrough(location, old, prior, first, IO));
        assertEquals(1, retentionPuts.getAsInt());
        lose.accept(true);
        assertThrows(RuntimeException.class,
                () -> accessor.extendImmutableRetentionThrough(location, old, first, second, IO));
        assertEquals(2, retentionPuts.getAsInt());
        lose.accept(false);
        // Read-only recovery of irreversible provider state, not a second extension.
        assertEquals(second, accessor.requireImmutableRetentionThrough(location, old, second, IO));
        assertEquals(2, retentionPuts.getAsInt());
        assertEquals(2, contentPuts.getAsInt());
        assertThrows(RuntimeException.class,
                () -> accessor.requireImmutableRetentionThrough(location, current, prior, IO));
        try (var read = accessor.openRevisionRange(location, old, 0, original.length, IO)) {
            assertArrayEquals(original, read.readAllBytes());
        }
        try (var read = accessor.openRevisionRange(location, current, 0, next.length, IO)) {
            assertArrayEquals(next, read.readAllBytes());
        }
    }
}
