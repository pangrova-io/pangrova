package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Compare the format SDK inventory with immutable versions served by the real AWS SDK provider. */
@Isolated
class S3FormatSdkWireIntegrationTest {
    private static final String PAIMON_REGION = "us-west-1";

    @TempDir Path directory;

    @Test
    @Timeout(300)
    void originalIcebergMembershipCrossesTheSdkSplitBatchBoundary() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture -> {
            new IcebergSdkHistory(StorageType.S3, fixture.wire().endpoint(), fixture::provider)
                    .verify(257, false, false);
            assertExactWire(fixture.wire(), "fixture-bucket", "us-west-1");
        });
    }

    @Test
    @Timeout(180)
    void exactIcebergSplitsReopenOriginalSnapshotAfterReplacingEveryMember() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture -> {
            new IcebergSdkHistory(StorageType.S3, fixture.wire().endpoint(), fixture::provider)
                    .verify(2, true, true);
            assertExactWire(fixture.wire(), "fixture-bucket", "us-west-1");
        });
    }

    @Test
    @Timeout(180)
    void originalSdkIcebergWholeOverwriteAndHistoricalRowsUseActualS3Versions() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture -> {
            new IcebergSdkHistory(StorageType.S3, fixture.wire().endpoint(), fixture::provider)
                    .verify(4, true, false);
            var writes = fixture.wire().requests().stream().filter(request -> "PUT".equals(request.method())).toList();
            assertThat(writes.stream().filter(request -> request.path().contains("/data/attempt-")))
                    .hasSize(5).extracting(S3VersionedMultipartFixture.Request::path).doesNotHaveDuplicates();
            assertThat(writes.stream().filter(request -> request.path().endsWith(".metadata.json"))).hasSize(3);
            assertExactWire(fixture.wire(), "fixture-bucket", "us-west-1");
        });
    }

    @Test
    @Timeout(180)
    void originalPaimonThreeGenerationsUseActualS3VersionsAfterReplacement() throws Exception {
        S3SdkWireFixture.exercise(directory, "session-test", fixture -> {
            var storage = new OfficialS3(fixture);
            var originals = PaimonSdkSessionTests.exerciseOfficialProvider(
                    directory, storage, fixture.wire().endpoint(), PAIMON_REGION);
            assertExactWire(fixture.wire(), "session-test", PAIMON_REGION);
            assertThat(storage.puts()).isGreaterThan(12);
            assertThat(storage.ranges()).isPositive();
            verifyOriginalVersions(originals, fixture.wire());
        });
    }

    private static void assertExactWire(S3VersionedMultipartFixture wire, String bucket, String region) {
        assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
            assertThat(request.authorization()).startsWith("AWS4-HMAC-SHA256").contains("/" + region + "/s3/");
            assertThat(request.path()).startsWith("/" + bucket);
            if ("PUT".equals(request.method())) return;
            assertThat(request.method()).isIn("GET", "HEAD");
            if ("GET".equals(request.method()) && request.query() != null
                    && request.query().startsWith("versioning")) return;
            assertThat(request.query()).startsWith("versionId=original-version");
            if ("GET".equals(request.method())) {
                assertThat(request.rangeBytes()).isBetween(1L, 8L * 1024 * 1024);
            }
        });
    }

    private static void verifyOriginalVersions(List<PaimonSdkSessionTests.PublishedObject> originals,
            S3VersionedMultipartFixture wire) throws Exception {
        var current = wire.currentObjects().stream().collect(Collectors.toMap(
                S3VersionedMultipartFixture.CurrentObject::key, Function.identity()));
        assertThat(originals).isNotEmpty().extracting(PaimonSdkSessionTests.PublishedObject::revision)
                .doesNotHaveDuplicates();
        for (var original : originals) {
            var revision = original.revision();
            assertThat(revision.provider()).isEqualTo(StorageType.S3);
            var stored = wire.historicalObject(revision.objectKey(), revision.versionId()).orElseThrow();
            assertThat(stored.bytes()).isEqualTo(revision.sizeBytes());
            assertThat(stored.sha256()).isEqualTo(original.sha256());
            assertThat(current).containsKey(revision.objectKey());
            assertThat(current.get(revision.objectKey()).version()).isNotEqualTo(revision.versionId());
        }
    }

    record OfficialS3(S3SdkWireFixture.Session fixture) implements PaimonSdkStorageProbe {
        @Override public StorageType storageType() { return StorageType.S3; }

        @Override public ObjectStoreAccessorProvider provider() { return fixture.provider(); }

        @Override public void replaceCurrent(ObjectLocation location) throws Exception {
            try (var owner = provider()) {
                var store = owner.accessor(location.profile());
                for (var current : fixture.wire().currentObjects()) {
                    var old = new ExactObjectRevision(StorageType.S3, location.revisionScopeSha256(),
                            current.key(), current.version(), current.bytes());
                    String relative = location.requireRevisionPath(StorageType.S3, old);
                    var retained = fixture.wire().historicalObject(old.objectKey(), old.versionId()).orElseThrow();
                    assertThat(retained.bytes()).isEqualTo(old.sizeBytes());
                    // Existing small table-fixture objects, never a general large-file allocation path.
                    byte[] newer = new byte[Math.toIntExact(current.bytes())];
                    var replacement = store.put(location, relative, new ByteArrayInputStream(newer),
                            newer.length, "application/octet-stream");
                    assertThat(replacement.immutableVersionId()).isNotEqualTo(old.versionId());
                    assertThat(fixture.wire().historicalObject(old.objectKey(), old.versionId()))
                            .contains(retained);
                }
            }
        }

        @Override
        public AutoCloseable withdrawRevision(ObjectLocation location, ExactObjectRevision receipt) {
            location.requireRevisionPath(StorageType.S3, receipt);
            return fixture.wire().withdraw(receipt.objectKey(), receipt.versionId());
        }

        @Override public int puts() {
            return Math.toIntExact(fixture.wire().requests().stream()
                    .filter(request -> "PUT".equals(request.method())).count());
        }

        @Override public int ranges() {
            return Math.toIntExact(fixture.wire().requests().stream().filter(request -> "GET".equals(request.method())
                    && request.query() != null && request.query().startsWith("versionId=")).count());
        }
    }
}
