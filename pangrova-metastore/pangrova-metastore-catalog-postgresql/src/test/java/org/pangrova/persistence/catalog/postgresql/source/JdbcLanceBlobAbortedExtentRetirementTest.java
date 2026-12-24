package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.protocol.catalog.LanceBlobRetention.Claim;
import org.pangrova.protocol.catalog.LanceBlobRetention.Member;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcLanceBlobAbortedExtentRetirementTest {
    @Test
    void onlyOriginalAbortedExtentPackCanQualify() throws Exception {
        verify(MigratedPostgres.create());
    }

    static void verify(DataSource source) throws Exception {
        var legacy = JdbcSourceJoinedPreparationIntegrationTest.createAcceptedLegacyBlobFixture(source, false);
        try (var c = source.getConnection()) {
            var old = JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(c, legacy);
            var first = JdbcLanceBlobExtentClosureMigrationTest.reserve(c, legacy, "a".repeat(64), "gc-current", 3);
            var reservation = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, old, first.id(), first.execution());
            c.setAutoCommit(false);
            var prior = JdbcLanceBlobExtentParents.originalLegacyOrigins(c, reservation).prior();
            c.commit();
            c.setAutoCommit(true);
            JdbcLanceBlobExtentClosureMigrationTest.enroll(c, first, 2);
            var memberRoot = ByteString.copyFrom(Sha256Digests.sha256().digest(new byte[]{42}));
            JdbcLanceBlobExtentClosureMigrationTest.prepareTyped(c, first, reservation, prior,
                    memberRoot, Sha256Digests.sha256Hex(new byte[]{43}), true);
            var current = JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(c, first.id());
            var next = JdbcLanceBlobExtentClosureMigrationTest.reserve(c, first.id(), "b".repeat(64), "gc-aborted", 3);
            var nextReservation = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, current,
                    next.id(), next.execution());
            c.setAutoCommit(false);
            var nextPrior = JdbcLanceBlobExtentParents.original(c, nextReservation).prior();
            c.commit();
            c.setAutoCommit(true);
            JdbcLanceBlobExtentClosureMigrationTest.enroll(c, next, 2);
            JdbcLanceBlobExtentClosureMigrationTest.prepareTyped(c, next, nextReservation, nextPrior,
                    memberRoot, Sha256Digests.sha256Hex(new byte[]{44}), false);
            var original = pack(c, next.id());
            var accepted = pack(c, first.id());
            assertThat(proof(c, next.id())).isTrue();
            assertThat(proof(c, first.id())).isFalse();
            assertThat(count(c, "SELECT count(*) FROM managed_lance_blob_expirable_members WHERE fingerprint=?", next.id())).isOne();
            assertThat(count(c, "SELECT count(*) FROM managed_lance_blob_retirable WHERE fingerprint=?", next.id())).isZero();
            c.setAutoCommit(false);
            JdbcLanceBlobExtentRetirement.requireHead(c, current);
            JdbcLanceBlobExtentRetirement.requireOriginal(c, current, new Claim(next.id(), List.of(original)));
            assertThatThrownBy(() -> JdbcLanceBlobExtentRetirement.requireOriginal(c, current,
                    new Claim(first.id(), List.of(accepted)))).isInstanceOf(SecurityException.class);
            var version = original.revision();
            var wrong = new Member(original.path(), new ExactObjectRevision(StorageType.S3,
                    version.scopeSha256(), version.objectKey(), version.versionId() + "-different", version.sizeBytes()), original.sha256());
            assertThatThrownBy(() -> JdbcLanceBlobExtentRetirement.requireOriginal(c, current,
                    new Claim(next.id(), List.of(wrong)))).isInstanceOf(SecurityException.class);
            c.rollback();
            // Independent synthetic alias inputs in a private connection. Original schema,
            // terminal owner, stage receipts and proof stay real and unchanged.
            try (var alias = source.getConnection()) {
                alias.setAutoCommit(false);
                try (var create = alias.createStatement()) {
                    create.execute("""
                            CREATE TEMP TABLE scalar_index_object_revisions(
                                provider TEXT,object_key TEXT,version_id TEXT)
                            """);
                }
                aliasCase(alias, next.id(), original, original.revision().versionId(), false);
                aliasCase(alias, next.id(), original, null, false);
                aliasCase(alias, next.id(), original, original.revision().versionId() + "-other", true);
                try (var create = alias.createStatement()) {
                    create.execute("""
                            CREATE TEMP TABLE artifact_build_outputs(exact_revision_provider TEXT,
                                exact_revision_key TEXT,exact_revision_version TEXT,opaque_uri TEXT,s3_version_id TEXT)
                            """);
                }
                opaqueAliasCase(alias, next.id(), original, null, false);
                opaqueAliasCase(alias, next.id(), original, "", false);
                opaqueAliasCase(alias, next.id(), original, original.revision().versionId(), false);
                opaqueAliasCase(alias, next.id(), original, original.revision().versionId() + "-other", true);
                alias.rollback();
            }
            verifySharedKeyFence(source, next.id(), original);
        }
    }

    private static void verifySharedKeyFence(DataSource source, String candidate, Member original) throws Exception {
        var revision = original.revision();
        var exact = new PackRegistration(revision.provider().name(), revision.objectKey(), revision.versionId());
        var unknown = new PackRegistration(revision.provider().name(), revision.objectKey(), null);
        var distinct = new PackRegistration(revision.provider().name(), revision.objectKey(), revision.versionId() + "-other");
        assertThat(exact.reservedExtentPath()).isTrue();
        assertThat(PackRegistration.fromUri("s3://bucket/" + revision.objectKey(), revision.versionId(),
                uri -> org.pangrova.common.file.StorageObjectScope.canonical("s3", uri))).contains(exact);
        assertThatThrownBy(() -> PackRegistration.fromUri("s3://bucket/old%20opaque/object", null,
                uri -> org.pangrova.common.file.StorageObjectScope.canonical("s3", uri)))
                .isInstanceOf(IllegalArgumentException.class);
        var prefix = "extent_fence_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String real;
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            try (var row = statement.executeQuery("SELECT current_schema()")) {
                assertThat(row.next()).isTrue();
                real = row.getString(1);
            }
            // These are independent synthetic aliases for the locking oracle only, not new
            // production relations or an aged/retired provider object. Real proof above
            // used the actual migrated stage and candidate, not these fixtures.
            statement.execute("CREATE SCHEMA " + prefix);
            statement.execute("CREATE TABLE " + prefix + ".managed_lance_blob_stage_members"
                    + "(fingerprint TEXT,provider TEXT,object_key TEXT,version_id TEXT,role TEXT,state TEXT)");
            statement.execute("CREATE TABLE " + prefix + ".managed_lance_blob_retention"
                    + "(fingerprint TEXT,terminal_state TEXT,retired_at TIMESTAMPTZ)");
            try (var insert = connection.prepareStatement("INSERT INTO " + prefix
                    + ".managed_lance_blob_stage_members VALUES(?,?,?,?,'EXTENT_PACK','VERIFIED')")) {
                insert.setString(1, candidate);
                insert.setString(2, revision.provider().name());
                insert.setString(3, revision.objectKey());
                insert.setString(4, revision.versionId());
                insert.executeUpdate();
            }
            statement.execute("CREATE SCHEMA " + prefix + "_owner");
            statement.execute("CREATE TABLE " + prefix + "_owner.scalar_index_object_revisions"
                    + "(provider TEXT,object_key TEXT,version_id TEXT)");
        }
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var retirement = source.getConnection(); var registration = source.getConnection();
                var inspector = source.getConnection()) {
            retirement.setSchema(prefix);
            registration.setSchema(prefix);
            retirement.setAutoCommit(false);
            registration.setAutoCommit(false);
            JdbcObjectVersionCustodyFence.lockExtentPackPaths(retirement, List.of(exact), true);
            int registrationPid = backend(registration);
            var late = executor.submit(() -> {
                try {
                    JdbcObjectVersionCustodyFence.requireExtentPackAvailable(registration, List.of(unknown));
                    return false;
                } catch (IllegalStateException expected) {
                    return true;
                }
            });
            waitForAdvisory(inspector, registrationPid);
            try (var insert = retirement.prepareStatement(
                    "INSERT INTO managed_lance_blob_retention VALUES(?,'ABORTED',clock_timestamp())")) {
                insert.setString(1, candidate);
                insert.executeUpdate();
            }
            retirement.commit();
            assertThat(late.get(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> JdbcObjectVersionCustodyFence.requireExtentPackAvailable(registration, List.of(exact)))
                    .isInstanceOf(IllegalStateException.class);
            JdbcObjectVersionCustodyFence.requireExtentPackAvailable(registration, List.of(distinct));
            registration.rollback();
            // Opposite order: a new unknown owner commits its original durable fact while
            // the retirement transaction waits. The next original SQL statement must see it.
            registration.setAutoCommit(true);
            retirement.setAutoCommit(true);
            var search = prefix + "_owner," + real;
            try (var statement = registration.createStatement()) {
                statement.execute("SET search_path TO " + search);
            }
            try (var statement = retirement.createStatement()) {
                statement.execute("SET search_path TO " + search);
            }
            registration.setAutoCommit(false);
            retirement.setAutoCommit(false);
            JdbcObjectVersionCustodyFence.requireExtentPackAvailable(registration, List.of(unknown));
            try (var insert = registration.prepareStatement("INSERT INTO scalar_index_object_revisions VALUES(?,?,NULL)")) {
                insert.setString(1, revision.provider().name());
                insert.setString(2, revision.objectKey());
                insert.executeUpdate();
            }
            int retirementPid = backend(retirement);
            var blocked = executor.submit(() -> {
                JdbcObjectVersionCustodyFence.lockExtentPackPaths(retirement, List.of(exact), true);
                return proof(retirement, candidate);
            });
            waitForAdvisory(inspector, retirementPid);
            registration.commit();
            assertThat(blocked.get(5, java.util.concurrent.TimeUnit.SECONDS)).isFalse();
            retirement.rollback();
        } finally {
            executor.shutdownNow();
        }
    }

    private static int backend(Connection connection) throws SQLException {
        try (var query = connection.createStatement(); var row = query.executeQuery("SELECT pg_backend_pid()")) {
            assertThat(row.next()).isTrue();
            return row.getInt(1);
        }
    }

    private static void waitForAdvisory(Connection inspector, int pid) throws Exception {
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5))
                .pollInterval(java.time.Duration.ofMillis(10)).until(() -> {
                    try (var query = inspector.prepareStatement("""
                            SELECT wait_event_type='Lock' AND wait_event='advisory'
                            FROM pg_stat_activity WHERE pid=?
                            """)) {
                        query.setInt(1, pid);
                        try (var row = query.executeQuery()) {
                            return row.next() && row.getBoolean(1);
                        }
                    }
                });
    }

    private static void opaqueAliasCase(Connection c, String id, Member original, String version, boolean expected)
            throws SQLException {
        // Historical opaque URI lacks a canonical original object identity. It
        // must not establish independent ownership from its spelling alone.
        try (var insert = c.prepareStatement("INSERT INTO pg_temp.artifact_build_outputs VALUES(NULL,NULL,NULL,?,?)")) {
            insert.setString(1, "s3://bucket/old%20opaque/object");
            insert.setString(2, version);
            insert.executeUpdate();
        }
        assertThat(proof(c, id)).isEqualTo(expected);
        try (var delete = c.createStatement()) {
            delete.executeUpdate("DELETE FROM pg_temp.artifact_build_outputs");
        }
    }

    private static void aliasCase(Connection c, String id, Member original, String version, boolean expected)
            throws SQLException {
        try (var insert = c.prepareStatement("INSERT INTO pg_temp.scalar_index_object_revisions VALUES(?,?,?)")) {
            insert.setString(1, original.revision().provider().name());
            insert.setString(2, original.revision().objectKey());
            insert.setString(3, version);
            insert.executeUpdate();
        }
        assertThat(proof(c, id)).isEqualTo(expected);
        try (var delete = c.createStatement()) {
            delete.executeUpdate("DELETE FROM pg_temp.scalar_index_object_revisions");
        }
    }

    private static Member pack(Connection c, String id) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT relative_path,provider,scope_sha256,object_key,version_id,bytes,sha256
                FROM managed_lance_blob_stage_members WHERE fingerprint=? AND role='EXTENT_PACK'
                """)) {
            query.setString(1, id);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                return new Member(row.getString("relative_path"), new ExactObjectRevision(
                        StorageType.valueOf(row.getString("provider")), row.getString("scope_sha256"),
                        row.getString("object_key"), row.getString("version_id"), row.getLong("bytes")),
                        row.getString("sha256"));
            }
        }
    }

    private static boolean proof(Connection c, String id) throws SQLException {
        return count(c, "SELECT managed_lance_blob_aborted_extent_pack_proof(?)::int", id) == 1;
    }

    private static long count(Connection c, String sql, String id) throws SQLException {
        try (var query = c.prepareStatement(sql)) {
            query.setString(1, id);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                return row.getLong(1);
            }
        }
    }
}
