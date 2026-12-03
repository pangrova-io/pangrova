package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual OSS V2 SDK and official Paimon SDK, joined to the existing PG authority on loopback. */
class PaimonOssSdkWireTest {
    private static final String REGION = "cn-hangzhou";
    private static final Logger LOG = LoggerFactory.getLogger(PaimonOssSdkWireTest.class);

    @TempDir Path directory;

    @Test
    @Timeout(180)
    void officialOssReceiptsDriveThreeHistoricalPaimonGenerations() throws Exception {
        exercise(MigratedPostgres.create(), directory);
    }

    static void exercise(DataSource db, Path scratch) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        OssSdkWireFixture.exercise(scratch, "paimon-wire", fixture -> {
            var wire = fixture.wire();
            var storage = new OfficialOss(fixture);
            PaimonSdkSessionTests.exerciseOfficialProvider(db, scratch, storage, wire.endpoint(), REGION);

            // Actual provider requests, including deliberately written later same-key versions.
            // No logical delete, latest lookup or provider listing is part of the original receipt route.
            assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
                assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256").contains(REGION);
                assertThat(request.path()).startsWith("/session-test");
                if ("PUT".equals(request.method())) return;
                assertThat(request.method()).isIn("GET", "HEAD");
                if ("GET".equals(request.method()) && request.query() != null
                        && request.query().startsWith("versioning")) return;
                assertThat(request.query()).startsWith("versionId=v");
                if ("GET".equals(request.method())) {
                    assertThat(request.bytes()).isBetween(1, 8 * 1024 * 1024);
                }
            });
            assertThat(storage.puts()).isGreaterThan(12);
            assertThat(storage.ranges()).isPositive();
            verifyDurableOriginalVersions(db, wire);
        });
    }

    private static void verifyDurableOriginalVersions(DataSource db, OssVersionedObjectFixture wire) throws Exception {
        var current = wire.currentObjects().stream().collect(java.util.stream.Collectors.toMap(
                OssVersionedObjectFixture.CurrentObject::path, java.util.function.Function.identity()));
        int verified = 0;
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT provider,object_key,object_version,bytes,sha256,state
                FROM paimon_reserved_append_objects
                """); var rows = statement.executeQuery()) {
            while (rows.next()) {
                assertThat(rows.getString("provider")).isEqualTo("OSS");
                assertThat(rows.getString("state")).isEqualTo("VERIFIED");
                String path = "/session-test/" + rows.getString("object_key");
                String version = rows.getString("object_version");
                var stored = wire.historicalObject(path, version).orElseThrow();
                assertThat((long) stored.bytes()).isEqualTo(rows.getLong("bytes"));
                assertThat(stored.sha256()).isEqualTo(java.util.HexFormat.of().formatHex(rows.getBytes("sha256")));
                assertThat(current.get(path).version()).isNotEqualTo(version);
                verified++;
            }
        }
        assertThat(verified).isPositive().isEqualTo(current.size());
        LOG.info("event=paimon_oss_wire_qualified verified_versions={} observed_requests={}",
                verified, wire.requests().size());
    }

    private record OfficialOss(OssSdkWireFixture.Session fixture) implements PaimonSdkStorageProbe {
        @Override public StorageType storageType() { return StorageType.OSS; }

        @Override public ObjectStoreAccessorProvider provider() {
            return fixture.provider();
        }

        @Override public void replaceCurrent(ObjectLocation location) throws Exception {
            String bucket = "/" + location.profile().bucket() + "/";
            try (var owner = provider()) {
                var store = owner.accessor(location.profile());
                for (var current : fixture.wire().currentObjects()) {
                    assertThat(current.path()).startsWith(bucket);
                    var old = new ExactObjectRevision(StorageType.OSS, location.revisionScopeSha256(),
                            current.path().substring(bucket.length()), current.version(), current.bytes());
                    String relative = location.requireRevisionPath(StorageType.OSS, old);
                    byte[] newer = new byte[current.bytes()];
                    var replacement = store.put(location, relative, new ByteArrayInputStream(newer),
                            newer.length, "application/octet-stream");
                    assertThat(replacement.immutableVersionId()).isNotEqualTo(old.versionId());
                }
            }
        }

        @Override public AutoCloseable withdrawRevision(ObjectLocation location, ExactObjectRevision receipt) {
            location.requireRevisionPath(StorageType.OSS, receipt);
            return fixture.wire().withdraw("/" + location.profile().bucket() + "/" + receipt.objectKey(), receipt.versionId());
        }

        @Override public int puts() {
            return Math.toIntExact(fixture.wire().requests().stream().filter(req -> "PUT".equals(req.method())).count());
        }

        @Override public int ranges() {
            return Math.toIntExact(fixture.wire().requests().stream().filter(req -> "GET".equals(req.method())
                    && req.query() != null && req.query().startsWith("versionId=")).count());
        }
    }
}
