package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonFrozenMemberPages;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL ordinal and point reads under the original immutable membership seal. */
@Tag("integration")
class JdbcPaimonFrozenMembershipRestartTest extends ContainerTestBase {
    private static final int COUNT = PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS
            + PaimonRetainedFileRead.MAX_BATCH + 9;
    private static final UUID TABLE = UUID.fromString("267c0b45-f7c1-445d-92e5-ce01b7c723e5");
    private static final UUID PARENT = UUID.fromString("ccc6b2df-b698-4eb5-85a2-e2638b48ccf8");
    private static final UUID REVISION = UUID.fromString("a986ba36-1697-4d80-8092-70bbddf7e472");
    private static final String INCARNATION = "99234ed0-4182-4ab0-b633-65fd6bfd7235";
    private static final String FINGERPRINT = "a".repeat(64);
    private static final String ROOT = "oss://bucket/warehouse/events";
    private static final String NAMESPACE = "c".repeat(64);
    private static final String SCHEMA = "e".repeat(64);

    @Test
    void interruptedReaderReopensOriginalSealedPagesThroughFreshDatabaseConnections() throws Exception {
        var db = MigratedPostgres.create();
        installAndInterrupt(db);
        verifyColdReplay(db);
    }

    static void installAndInterrupt(DataSource db) throws Exception {
        var expected = expected();
        try (var c = db.getConnection(); var sql = c.createStatement();
                var migration = JdbcPaimonFrozenMembershipRestartTest.class.getResourceAsStream(
                        "/db/migration/V178__paimon_catalog_publication.sql")) {
            if (migration == null) throw new java.io.IOException("Original Paimon migration is not installed");
            sql.execute("CREATE SCHEMA b07_original_fixture");
            sql.execute("SET search_path TO b07_original_fixture");
            // The real Paimon migration needs only these identity columns of its two unrelated FK parents.
            sql.execute("""
                    CREATE TABLE catalog_descriptor_revisions(name varchar(255), incarnation_id varchar(36),
                        revision bigint, PRIMARY KEY(name,incarnation_id,revision));
                    CREATE TABLE write_commit_receipts(commit_fingerprint varchar(64) PRIMARY KEY)
                    """);
            sql.execute(new String(migration.readAllBytes(), StandardCharsets.UTF_8));
            sql.execute("CREATE INDEX paimon_member_canonical_uri ON paimon_catalog_members(md5(uri))");
            sql.execute("""
                    INSERT INTO catalog_descriptor_revisions VALUES ('lake','%s',1);
                    INSERT INTO write_commit_receipts VALUES ('%s');
                    INSERT INTO paimon_catalog_heads
                      (table_uuid,branch,catalog_name,catalog_incarnation,catalog_revision,tenant_id,schema_name,
                       table_name,storage_namespace,table_root,schema_id,schema_fingerprint,reference_revision)
                      VALUES('%s','main','lake','%s',1,'tenant','db','events','%s','%s',0,'%s','%s');
                    INSERT INTO paimon_catalog_preparations VALUES
                      ('%s','%s','main','%s',0,decode(repeat('d',64),'hex'),decode('10','hex'),decode('%s','hex'));
                    INSERT INTO paimon_catalog_members
                      SELECT '%s', ordinal, '%s/files/' || lpad(ordinal::text,8,'0'),
                             'exact-' || ordinal, 1, decode(repeat('b',64),'hex')
                      FROM generate_series(0,%d) AS ordinal;
                    INSERT INTO paimon_catalog_membership_seals VALUES ('%s',%d);
                    INSERT INTO paimon_catalog_publications
                      (fingerprint,table_uuid,branch,parent_revision,parent_snapshot,reference_revision,snapshot_id)
                      VALUES('%s','%s','main','%s',0,'%s',1);
                    UPDATE paimon_catalog_heads SET snapshot_id=1,reference_revision='%s',accepted_revision='%s'
                    """.formatted(INCARNATION, FINGERPRINT, TABLE, INCARNATION, NAMESPACE, ROOT, SCHEMA, PARENT,
                            FINGERPRINT, TABLE, PARENT, expected.membershipSha256(), FINGERPRINT, ROOT,
                            COUNT - 1, FINGERPRINT, COUNT, FINGERPRINT, TABLE, PARENT, REVISION, REVISION, REVISION));
        }
        var calls = new AtomicInteger();
        try (var c = connection(db)) {
            var interrupted = PaimonFrozenMemberPages.open(COUNT, (start, limit) -> {
                calls.incrementAndGet();
                return fetch(c, expected, start, limit);
            }, () -> {}, () -> {
                if (calls.get() == 3) throw new CancellationException("first owner stopped before third-page delivery");
            });
            assertThatThrownBy(() -> CatalogObjectMembership.retained(expected.root().scope(), interrupted))
                    .isInstanceOf(CancellationException.class);
            assertThatThrownBy(interrupted::next).isInstanceOf(IllegalStateException.class);
            assertThat(calls.get()).isEqualTo(3);
            try (var statement = c.prepareStatement("""
                    INSERT INTO paimon_catalog_members(fingerprint,ordinal,uri,object_version,bytes,sha256)
                    VALUES(?,?,?,'reissued',1,decode(repeat('b',64),'hex'))
                    """)) {
                statement.setString(1, FINGERPRINT);
                statement.setInt(2, COUNT);
                statement.setString(3, ROOT + "/files/unexpected");
                assertThatThrownBy(statement::executeUpdate).isInstanceOf(SQLException.class)
                        .hasMessageContaining("membership is already sealed");
            }
        }
    }

    static void verifyColdReplay(DataSource db) throws Exception {
        var expected = expected();
        try (var c = connection(db)) {
            var requests = new AtomicInteger();
            var original = PaimonFrozenMemberPages.open(COUNT, (start, limit) -> {
                assertThat(start).isEqualTo((long) requests.getAndIncrement() * PaimonRetainedFileRead.MAX_BATCH);
                return fetch(c, expected, start, limit);
            }, () -> {});
            var streamed = CatalogObjectMembership.retained(expected.root().scope(), original);
            assertThat(streamed.digest(expected.root().scope())).isEqualTo(expected.membershipSha256());
            assertThat(streamed.objectCount(expected.root().scope())).isEqualTo(COUNT);
            assertThat(requests.get()).isEqualTo((COUNT - 1) / PaimonRetainedFileRead.MAX_BATCH + 1);
            var tail = receipt(expected.root().scope(), COUNT - 1);
            assertThat(JdbcPaimonAcceptedRequests.memberByUri(c, expected, tail.uri())).contains(tail);
            assertThat(JdbcPaimonAcceptedRequests.members(c, expected, COUNT - 1L, PaimonRetainedFileRead.MAX_BATCH))
                    .containsExactly(tail);
            var window = JdbcPaimonAcceptedRequests.memberWindow(
                    c, expected, tail.uri(), PaimonRetainedFileRead.MAX_BATCH);
            assertThat(window.get(window.size() - 1)).isEqualTo(tail);
            System.out.printf("Verified %,d immutable receipts in %d pages.%n", COUNT, requests.get());
        }
    }

    private static Connection connection(DataSource db) throws SQLException {
        var c = db.getConnection();
        try (var sql = c.createStatement()) {
            sql.execute("SET search_path TO b07_original_fixture");
            return c;
        } catch (SQLException failure) {
            try {
                c.close();
            } catch (SQLException close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    private static List<CatalogObjectMembership.Receipt> fetch(Connection c, PaimonRetainedPublication expected,
            long start, int limit) {
        try {
            return JdbcPaimonAcceptedRequests.members(c, expected, start, limit);
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot read frozen membership page", failure);
        }
    }

    private static PaimonRetainedPublication expected() {
        var scope = new CatalogObjectMembership.Scope(NAMESPACE, ROOT);
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", INCARNATION, 1),
                "tenant", TABLE, "main", "db", "events", scope, 0, SCHEMA);
        var digest = CatalogObjectMembership.retained(scope,
                IntStream.range(0, COUNT).mapToObj(n -> receipt(scope, n)).iterator());
        return new PaimonRetainedPublication(root, REVISION, 1, FINGERPRINT, "d".repeat(64),
                digest.digest(scope), COUNT);
    }

    private static CatalogObjectMembership.Receipt receipt(CatalogObjectMembership.Scope scope, int n) {
        return new CatalogObjectMembership.Receipt(scope.namespaceId(),
                scope.tableRoot() + "/files/" + String.format(Locale.ROOT, "%08d", n),
                "exact-" + n, 1, "b".repeat(64));
    }
}
