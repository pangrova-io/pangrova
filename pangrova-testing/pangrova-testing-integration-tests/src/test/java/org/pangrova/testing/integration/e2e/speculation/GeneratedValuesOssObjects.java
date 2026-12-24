package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Real official OSS SDK against local TLS protocol server; the wire fixture does not verify cloud IAM. */
final class GeneratedValuesOssObjects implements AutoCloseable {
    static final String WRITE = "fixture-generated-write";
    static final String WRITE_SECRET = "fixture-generated-write-secret";
    private static final String READ = "fixture-generated-ordinary";
    private static final String READ_SECRET = "fixture-generated-ordinary-secret";
    private static final String PRIVATE = "fixture-generated-private";
    private static final String PRIVATE_SECRET = "fixture-generated-private-secret";
    private static final String BUCKET = "generated-fixture";
    private final TestTlsAuthority ca;
    private final OssVersionedObjectFixture wire;
    private final List<Original> originals = new ArrayList<>();

    GeneratedValuesOssObjects(Path scratch) throws Exception {
        ca = new TestTlsAuthority(scratch);
        try {
            wire = OssVersionedObjectFixture.nativeArtifacts(TestHttpsEndpoint.serverContext(
                    ca.root(), ca.issue("generated-oss", "localhost", false)),
                    GeneratedValuesOssObjects::crc64, Md5Utils::md5AsBase64);
        } catch (Exception | Error failure) {
            ca.close();
            throw failure;
        }
    }

    Path ca() { return ca.root(); }
    String endpoint() { return wire.endpoint(); }
    String root() { return "oss://" + BUCKET + "/" + GeneratedValuesVersionedFixture.PREFIX; }

    String ordinaryCredential() { return credentials(READ, READ_SECRET); }
    String privateCredential() { return credentials(PRIVATE, PRIVATE_SECRET); }

    String probeOriginal() throws Exception {
        byte[] first = {1, 2, 3, 4};
        String path = "private-role-probe";
        var location = location();
        try (var writer = provider(WRITE, WRITE_SECRET); var reader = provider(READ, READ_SECRET);
                var proving = provider(PRIVATE, PRIVATE_SECRET)) {
            var writerAccessor = writer.accessor(location.profile());
            var original = writerAccessor.put(location, path, new ByteArrayInputStream(first), first.length, null);
            var replaced = writerAccessor.put(location, path, new ByteArrayInputStream(new byte[]{9}), 1, null);
            var revision = location.exactRevision(path, original.immutableVersionId(), original.size());
            assertThat(replaced.immutableVersionId()).isNotEqualTo(revision.versionId());
            for (var selected : List.of(reader, proving)) {
                try (var input = selected.accessor(location.profile()).openRevisionRange(
                        location, revision, 0, first.length)) {
                    assertThat(input.readAllBytes()).isEqualTo(first);
                }
            }
            assertThat(wire.historicalObject("/" + BUCKET + "/" + GeneratedValuesVersionedFixture.PREFIX + "/" + path,
                    revision.versionId())).contains(new OssVersionedObjectFixture.StoredObject(first.length,
                            Sha256Digests.sha256Hex(first)));
            return revision.versionId();
        }
    }

    /** Independently read the exact earlier OSS version and replace only its current key. */
    byte[] readOriginalThenReplaceLatest(String uri, long size, String sha, String provider, String key,
            String version) throws Exception {
        assertThat(provider).isEqualTo("OSS");
        assertThat(size).isBetween(1L, 4L * 1024 * 1024);
        assertThat(version).isNotBlank().isNotEqualTo("null");
        String prefix = GeneratedValuesVersionedFixture.PREFIX + "/";
        assertThat(key).startsWith(prefix + "v2/tenants/");
        assertThat(uri).isEqualTo("oss://" + BUCKET + "/" + key);
        String path = key.substring(prefix.length());
        var location = location();
        var revision = location.exactRevision(path, version, size);
        try (var reader = provider(PRIVATE, PRIVATE_SECRET); var writer = provider(WRITE, WRITE_SECRET)) {
            byte[] bytes;
            try (var input = reader.accessor(location.profile()).openRevisionRange(
                    location, revision, 0, Math.toIntExact(size))) {
                bytes = input.readNBytes(Math.toIntExact(size + 1));
            }
            assertThat(bytes).hasSize(Math.toIntExact(size));
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(sha);
            assertThat(wire.historicalObject("/" + BUCKET + "/" + key, version))
                    .contains(new OssVersionedObjectFixture.StoredObject(bytes.length, sha));
            var latest = writer.accessor(location.profile()).put(location, path,
                    new ByteArrayInputStream(new byte[]{9}), 1, null);
            assertThat(latest.immutableVersionId()).isNotEqualTo(version);
            originals.add(new Original("/" + BUCKET + "/" + key, version));
            return bytes;
        }
    }

    /** Observe only fresh Native original-version traffic after the independent latest-key replacement. */
    void clearRequestsAfterReplacement() {
        if (originals.isEmpty()) throw new IllegalStateException("No original generated OSS objects observed");
        wire.clearRequests();
    }

    void requireOriginalNativeReads() {
        var reads = wire.requests().stream().filter(request -> "NATIVE_OSS_PRESIGNED".equals(request.authorization())
                && "GET".equals(request.method())).toList();
        assertThat(reads).isNotEmpty().allSatisfy(request -> {
            assertThat(request.query()).startsWith("versionId=");
            assertThat(request.bytes()).isPositive();
        });
        assertThat(originals).isNotEmpty().allSatisfy(original ->
                assertThat(reads).anySatisfy(request -> {
                    assertThat(request.path()).isEqualTo(original.path);
                    assertThat(request.query()).isEqualTo("versionId=" + original.version);
                }));
    }

    private record Original(String path, String version) {}

    private ObjectLocation location() {
        return ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, StorageType.OSS,
                root(), endpoint(), "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
    }

    private OssObjectStoreAccessorProvider provider(String key, String secret) throws Exception {
        return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider(key, secret),
                TestHttpsEndpoint.trustContext(ca.root()));
    }

    private static String credentials(String key, String secret) {
        return JsonMapperFactory.shared().valueToTree(Map.of("access-key-id", key, "secret-access-key", secret))
                .toString();
    }

    private static long crc64(byte[] bytes) {
        var crc = new com.aliyun.sdk.service.oss2.hash.CRC64();
        crc.update(bytes, 0, bytes.length);
        return crc.getValue();
    }

    @Override
    public void close() throws Exception {
        try (ca; wire) {
            // Both are fixture-owned and close in reverse order.
        }
    }
}
