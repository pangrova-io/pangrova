package org.pangrova.filesystem.oss.http;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Qualification of the existing exact object SPI with actual PostgreSQL selection and official OSS SDK/TLS.
 * The isolated test ledger is not a production publication authority, schema, provider qualification, or GC route.
 */
class OssManagedRevisionAuthorityTest {
    private static final byte[] CONTENT = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    private static final byte[] REPLACEMENT = {10, 11, 12, 13, 14, 15, 16, 17, 18, 19};
    private static final long RANGE_BYTES = 4;

    @TempDir
    Path directory;

    @Test
    void originalAcknowledgementsSelectOneHistoricalContentRevisionWhileUnobservedWritesStayReserved()
            throws Exception {
        var ledger = new TestLedger(SharedPostgres.isolatedDataSource());
        try (var http = new OssHttpFixture(directory)) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            var incoming = profile(http, "incoming");
            var managed = profile(http, "managed");
            var sourceLocation = new ObjectLocation(incoming, "incoming");
            var destination = new ObjectLocation(managed, "managed");
            try (var sourceOwner = provider(http); var firstOwner = provider(http); var secondOwner = provider(http)) {
                var source = sourceOwner.accessor(incoming);
                var first = firstOwner.accessor(managed);
                var second = secondOwner.accessor(managed);
                var draft = stageHistoricalSource(http, source, sourceLocation);

                var left = reserve(ledger, destination, draft.identity());
                var right = reserve(ledger, destination, draft.identity());
                var unknownIdentity = new BlobObjectId(draft.identity().tenantScope(),
                        Sha256Digests.sha256Hex(REPLACEMENT), REPLACEMENT.length);
                var unknown = reserve(ledger, destination, unknownIdentity);
                assertThat(ledger.accept(left.id())).isFalse();

                publishVerified(http, ledger, first, destination, draft, left, "original-one");
                publishVerified(http, ledger, second, destination, draft, right, "original-two");

                // Two independently verified original write receipts contend on the logical content identity.
                assertSingleAccepted(ledger, left, right);
                var selected = ledger.selected(draft.identity(), destination.revisionScopeSha256());
                assertThat(selected.provider()).isEqualTo(StorageType.OSS);
                assertThat(selected.versionId()).isIn("original-one", "original-two");

                // A provider write succeeded, but its original acknowledgement was not durably observed.
                // Simulate process loss at that ordinary boundary, not an inferred acknowledgement via HEAD.
                http.putVersion = "unrecorded";
                first.putReservedRevision(destination, unknown.path(), new ByteArrayInputStream(REPLACEMENT),
                        unknownIdentity.size(), null);
                assertThat(first.head(destination, unknown.path()).immutableVersionId()).isEqualTo("unrecorded");
                assertThat(ledger.accept(unknown.id())).isFalse();
                assertThat(ledger.state(unknown.id())).isEqualTo("RESERVED");
                assertThat(ledger.findSelected(unknownIdentity, destination.revisionScopeSha256())).isEmpty();
                assertThat(ledger.selected(draft.identity(), destination.revisionScopeSha256())).isEqualTo(selected);

                // Independently rotate the fixture's current object after selection, proving that the
                // selected historical version and bytes do not depend on that latest object.
                String selectedPath = destination.requireRevisionPath(StorageType.OSS, selected);
                http.putVersion = "later-current";
                first.putReservedRevision(destination, selectedPath, new ByteArrayInputStream(REPLACEMENT),
                        REPLACEMENT.length, null);
                assertThat(first.head(destination, selectedPath).immutableVersionId()).isEqualTo("later-current");
                var restored = new TestLedger(ledger.source(), false)
                        .selected(draft.identity(), destination.revisionScopeSha256());
                assertThat(restored).isEqualTo(selected);
                try (var output = new java.io.ByteArrayOutputStream()) {
                    assertThat(readExact(first, destination, restored, output))
                            .isEqualTo(draft.identity().checksum());
                    assertThat(output.toByteArray()).isEqualTo(CONTENT);
                }
                assertThat(http.lastHeadVersion).isEqualTo(selected.versionId());
                assertThat(http.deletes).hasValue(0);
            }
        }
    }

    private Draft stageHistoricalSource(OssHttpFixture http, ObjectStoreAccessor source, ObjectLocation location)
            throws IOException {
        http.putVersion = "external-original";
        var sourceReceipt = source.putReservedRevision(location, "asset", new ByteArrayInputStream(CONTENT),
                CONTENT.length, null);
        http.putVersion = "external-later";
        source.putReservedRevision(location, "asset", new ByteArrayInputStream(REPLACEMENT), REPLACEMENT.length, null);
        Path draft = directory.resolve("staged");
        String checksum;
        try (var output = Files.newOutputStream(draft)) {
            checksum = readExact(source, location, sourceReceipt, output);
        }
        assertThat(checksum).isEqualTo(Sha256Digests.sha256Hex(CONTENT));
        return new Draft(draft, new BlobObjectId(Sha256Digests.sha256Hex("tenant"), checksum, CONTENT.length));
    }

    private static Attempt reserve(TestLedger ledger, ObjectLocation destination, BlobObjectId object)
            throws SQLException {
        UUID id = UUID.randomUUID();
        String path = "publication/" + id;
        ledger.reserve(id, object, destination.exactTarget(path, object.size()));
        return new Attempt(id, path);
    }

    private static void publishVerified(OssHttpFixture http, TestLedger ledger, ObjectStoreAccessor accessor,
            ObjectLocation location, Draft draft, Attempt attempt, String version) throws Exception {
        http.putVersion = version;
        ExactObjectRevision acknowledged;
        try (var input = Files.newInputStream(draft.path())) {
            acknowledged = accessor.putReservedRevision(location, attempt.path(), input, draft.identity().size(), null);
        }
        // The acknowledgement is durably retained before verification; metadata cannot invent it.
        ledger.acknowledge(attempt.id(), acknowledged);
        assertThat(ledger.state(attempt.id())).isEqualTo("ACKNOWLEDGED");
        assertThat(ledger.accept(attempt.id())).isFalse();
        String actual = readExact(accessor, location, acknowledged, OutputStream.nullOutputStream());
        assertThat(actual).isEqualTo(draft.identity().checksum());
        ledger.verify(attempt.id(), acknowledged, actual);
        assertThat(ledger.state(attempt.id())).isEqualTo("VERIFIED");
    }

    private static void assertSingleAccepted(TestLedger ledger, Attempt left, Attempt right) throws Exception {
        var start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> {
                start.await();
                return ledger.accept(left.id());
            });
            var second = executor.submit(() -> {
                start.await();
                return ledger.accept(right.id());
            });
            start.countDown();
            assertThat(java.util.List.of(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(true, false);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static String readExact(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision receipt, OutputStream output) throws IOException {
        var observed = accessor.statRevision(location, receipt);
        assertThat(observed.immutableVersionId()).isEqualTo(receipt.versionId());
        assertThat(observed.size()).isEqualTo(receipt.sizeBytes());
        var digest = Sha256Digests.sha256();
        for (long offset = 0; offset < receipt.sizeBytes();) {
            long count = Math.min(RANGE_BYTES, receipt.sizeBytes() - offset);
            try (InputStream input = accessor.openRevisionRange(location, receipt, offset, count)) {
                byte[] buffer = new byte[(int) RANGE_BYTES];
                long consumed = 0;
                for (int read; (read = input.read(buffer)) != -1;) {
                    if (read <= 0 || read > count - consumed) throw new IOException("Invalid exact test range");
                    digest.update(buffer, 0, read);
                    output.write(buffer, 0, read);
                    consumed += read;
                }
                assertThat(consumed).isEqualTo(count);
            }
            offset += count;
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static StorageProfile profile(OssHttpFixture http, String prefix) {
        return new StorageProfile(prefix, StorageType.OSS, "test-bucket", prefix, http.endpoint.toString(),
                "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
    }

    private static OssObjectStoreAccessorProvider provider(OssHttpFixture http) throws Exception {
        return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                http.trustContext());
    }

    private record Draft(Path path, BlobObjectId identity) {}

    private record Attempt(UUID id, String path) {}

    /** Minimal, explicitly test-local SQL to validate transaction ordering before a production migration is designed. */
    private static final class TestLedger {
        private final DataSource source;

        TestLedger(DataSource source, boolean initialize) throws SQLException {
            this.source = source;
            if (!initialize) return;
            try (var connection = source.getConnection(); var statement = connection.createStatement()) {
                statement.execute("""
                        CREATE TABLE fixture_attempt (
                            id UUID PRIMARY KEY, tenant_scope TEXT NOT NULL, content_sha256 TEXT NOT NULL,
                            content_bytes BIGINT NOT NULL, provider TEXT NOT NULL, scope_sha256 TEXT NOT NULL,
                            object_key TEXT NOT NULL, version_id TEXT, verified_sha256 TEXT,
                            UNIQUE(provider,scope_sha256,object_key),
                            CHECK(verified_sha256 IS NULL OR
                                    (version_id IS NOT NULL AND verified_sha256=content_sha256))
                        );
                        CREATE TABLE fixture_selected (
                            tenant_scope TEXT NOT NULL, content_sha256 TEXT NOT NULL,
                            content_bytes BIGINT NOT NULL, scope_sha256 TEXT NOT NULL,
                            attempt_id UUID NOT NULL REFERENCES fixture_attempt(id),
                            PRIMARY KEY(tenant_scope,content_sha256,content_bytes,scope_sha256)
                        )
                        """);
            }
        }

        TestLedger(DataSource source) throws SQLException {
            this(source, true);
        }

        DataSource source() { return source; }

        void reserve(UUID id, BlobObjectId object, ExactObjectRevision.Target target) throws SQLException {
            try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                    INSERT INTO fixture_attempt(id,tenant_scope,content_sha256,content_bytes,
                        provider,scope_sha256,object_key) VALUES (?,?,?,?,?,?,?)
                    """)) {
                statement.setObject(1, id);
                statement.setString(2, object.tenantScope());
                statement.setString(3, object.checksum());
                statement.setLong(4, object.size());
                statement.setString(5, target.provider().name());
                statement.setString(6, target.scopeSha256());
                statement.setString(7, target.objectKey());
                assertThat(statement.executeUpdate()).isEqualTo(1);
            }
        }

        void acknowledge(UUID id, ExactObjectRevision receipt) throws SQLException {
            try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                    UPDATE fixture_attempt SET version_id=? WHERE id=? AND version_id IS NULL
                        AND provider=? AND scope_sha256=? AND object_key=? AND content_bytes=?
                    """)) {
                statement.setString(1, receipt.versionId());
                bindReceipt(statement, id, receipt);
                assertThat(statement.executeUpdate()).isEqualTo(1);
            }
        }

        void verify(UUID id, ExactObjectRevision receipt, String checksum) throws SQLException {
            try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                    UPDATE fixture_attempt SET verified_sha256=? WHERE id=? AND verified_sha256 IS NULL
                        AND provider=? AND scope_sha256=? AND object_key=? AND content_bytes=?
                        AND version_id=?
                    """)) {
                statement.setString(1, checksum);
                bindReceipt(statement, id, receipt);
                statement.setString(7, receipt.versionId());
                assertThat(statement.executeUpdate()).isEqualTo(1);
            }
        }

        private static void bindReceipt(java.sql.PreparedStatement statement, UUID id, ExactObjectRevision receipt)
                throws SQLException {
            statement.setObject(2, id);
            statement.setString(3, receipt.provider().name());
            statement.setString(4, receipt.scopeSha256());
            statement.setString(5, receipt.objectKey());
            statement.setLong(6, receipt.sizeBytes());
        }

        boolean accept(UUID id) throws SQLException {
            try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                    INSERT INTO fixture_selected(tenant_scope,content_sha256,content_bytes,scope_sha256,attempt_id)
                    SELECT tenant_scope,content_sha256,content_bytes,scope_sha256,id FROM fixture_attempt
                    WHERE id=? AND version_id IS NOT NULL AND verified_sha256=content_sha256
                    ON CONFLICT DO NOTHING
                    """)) {
                statement.setObject(1, id);
                return statement.executeUpdate() == 1;
            }
        }

        ExactObjectRevision selected(BlobObjectId object, String scope) throws SQLException {
            return findSelected(object, scope).orElseThrow();
        }

        Optional<ExactObjectRevision> findSelected(BlobObjectId object, String scope) throws SQLException {
            try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                    SELECT a.provider,a.scope_sha256,a.object_key,a.version_id,a.content_bytes
                    FROM fixture_selected s JOIN fixture_attempt a ON a.id=s.attempt_id
                    WHERE s.tenant_scope=? AND s.content_sha256=? AND s.content_bytes=? AND s.scope_sha256=?
                    """)) {
                statement.setString(1, object.tenantScope());
                statement.setString(2, object.checksum());
                statement.setLong(3, object.size());
                statement.setString(4, scope);
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    var receipt = ExactObjectRevision.restore(rows.getString(1), rows.getString(2),
                            rows.getString(3), rows.getString(4), rows.getLong(5)).orElseThrow();
                    assertThat(rows.next()).isFalse();
                    return Optional.of(receipt);
                }
            }
        }

        String state(UUID id) throws SQLException {
            try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                    SELECT CASE WHEN verified_sha256 IS NOT NULL THEN 'VERIFIED'
                                WHEN version_id IS NOT NULL THEN 'ACKNOWLEDGED' ELSE 'RESERVED' END
                    FROM fixture_attempt WHERE id=?
                    """)) {
                statement.setObject(1, id);
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    return rows.getString(1);
                }
            }
        }
    }
}
