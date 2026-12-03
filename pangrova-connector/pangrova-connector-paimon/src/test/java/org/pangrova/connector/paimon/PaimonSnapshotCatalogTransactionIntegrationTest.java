package org.pangrova.connector.paimon;

import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.connector.paimon.PaimonSnapshotCommitPolicyTest.head;
import static org.pangrova.connector.paimon.PaimonSnapshotCommitPolicyTest.request;
import static org.pangrova.connector.paimon.PaimonSnapshotCommitPolicyTest.verified;

/** A single-authority conformance fixture, NOT an installed Paimon catalog server or a cloud test. */
@Tag("integration")
class PaimonSnapshotCatalogTransactionIntegrationTest {
    @Test
    void singleCatalogDecisionSurvivesConflictRollbackAndLostReply() throws Exception {
        try (var pg = new PostgreSQLContainer("postgres:16-alpine")) {
            pg.start();
            exercise(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
        }
    }

    /** Only run against an isolated disposable database. No changes to the product schema. */
    static void exercise(String url, String user, String password) throws Exception {
        try (var ddl = DriverManager.getConnection(url, user, password); var sql = ddl.createStatement()) {
            sql.execute("CREATE TABLE authority_head(id UUID PRIMARY KEY, revision UUID NOT NULL, snap BIGINT NOT NULL, "
                    + "branch TEXT NOT NULL, root TEXT NOT NULL, namespace TEXT NOT NULL)");
            sql.execute("CREATE TABLE sealed_claim(id UUID REFERENCES authority_head, write TEXT NOT NULL, "
                    + "request_digest TEXT NOT NULL, PRIMARY KEY(id,write))");
            sql.execute("CREATE TABLE accepted(id UUID REFERENCES authority_head, write TEXT NOT NULL, "
                    + "request JSONB NOT NULL, members JSONB NOT NULL, PRIMARY KEY(id,write))");
            for (String provider : List.of("s3", "oss")) {
                exerciseProvider(url, user, password, ddl, provider);
            }
        }
    }

    private static void exerciseProvider(String url, String user, String password, Connection ddl, String provider)
            throws Exception {
        var original = head(provider);
        try (var init = ddl.prepareStatement("INSERT INTO authority_head VALUES(?,?,0,?,?,?)")) {
            init.setObject(1, original.tableId());
            init.setObject(2, original.revision());
            init.setString(3, original.branch());
            init.setString(4, original.tableRoot());
            init.setString(5, original.namespaceId());
            init.executeUpdate();
        }
        var members = verified(original, "ack-1");
        var first = request(original, members, Sha256Digests.sha256Hex("writer-one"));
        var second = request(original, members, Sha256Digests.sha256Hex("writer-two"));
        // Model the existing journal's authorized prepare owner; neither request field at
        // commit time can replace this durable immutable claim.
        for (var r : List.of(first, second)) {
            try (var claim = ddl.prepareStatement("INSERT INTO sealed_claim VALUES(?,?,?)")) {
                claim.setObject(1, original.tableId());
                claim.setString(2, r.getSnapshot().commitUser());
                claim.setString(3, PaimonSnapshotCommitPolicy.requestDigest(r));
                claim.executeUpdate();
            }
        }
        try (var c = DriverManager.getConnection(url, user, password)) {
            c.setAutoCommit(false);
            assertThat(decide(c, original, first, "ack-1")).isTrue();
            // Simulate a disconnected authority before transaction commit: neither row may escape.
        }
        var pool = Executors.newFixedThreadPool(2);
        var barrier = new CyclicBarrier(2);
        try {
            var a = pool.submit(() -> race(url, user, password, original, first, barrier));
            var b = pool.submit(() -> race(url, user, password, original, second, barrier));
            boolean aWon = a.get(15, TimeUnit.SECONDS);
            boolean bWon = b.get(15, TimeUnit.SECONDS);
            assertThat(aWon).isNotEqualTo(bWon);
            var winner = aWon ? first : second;
            // Lost successful reply: a new session recovers the identical accepted snapshot and versions.
            try (var c = DriverManager.getConnection(url, user, password)) {
                c.setAutoCommit(false);
                assertThat(decide(c, original, winner, "ack-1")).isTrue();
                assertThat(decide(c, original, winner, "replacement")).isFalse();
                c.commit();
            }
            try (var result = ddl.prepareStatement("SELECT h.snap,a.members->>0 FROM authority_head h "
                    + "JOIN accepted a ON a.id=h.id WHERE h.id=?")) {
                result.setObject(1, original.tableId());
                try (var rows = result.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isOne();
                    assertThat(rows.getString(2)).contains("ack-1").doesNotContain("replacement");
                    assertThat(rows.next()).isFalse();
                }
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private static boolean race(String url, String user, String password, PaimonSnapshotCommitPolicy.Head original,
            CommitTableRequest request, CyclicBarrier barrier) throws Exception {
        try (var c = DriverManager.getConnection(url, user, password)) {
            c.setAutoCommit(false);
            barrier.await(10, TimeUnit.SECONDS);
            boolean result = decide(c, original, request, "ack-1");
            c.commit();
            return result;
        }
    }

    private static boolean decide(Connection c, PaimonSnapshotCommitPolicy.Head target, CommitTableRequest request,
            String version) throws SQLException {
        // The fixture is the sole owner of its pointer. A lock in a separate store with an
        // eventually updated external pointer would NOT satisfy this test's transaction boundary.
        PaimonSnapshotCommitPolicy.Head current;
        try (var lock = c.prepareStatement("SELECT revision,snap,branch,root,namespace FROM authority_head WHERE id=? FOR UPDATE")) {
            lock.setObject(1, target.tableId());
            try (var row = lock.executeQuery()) {
                if (!row.next()) return false;
                current = new PaimonSnapshotCommitPolicy.Head(target.tableId(), row.getString("branch"),
                        row.getString("root"), row.getString("namespace"), row.getObject(1, UUID.class), row.getLong(2));
            }
        }
        var write = request.getSnapshot().commitUser();
        PaimonSnapshotCommitPolicy.Claim sealed;
        try (var claim = c.prepareStatement("SELECT write,request_digest FROM sealed_claim WHERE id=? AND write=? "
                + "FOR SHARE")) {
            claim.setObject(1, current.tableId());
            claim.setString(2, write);
            try (var row = claim.executeQuery()) {
                if (!row.next()) return false;
                sealed = new PaimonSnapshotCommitPolicy.Claim(row.getString(1), row.getString(2));
            }
        }
        var wire = JsonSerdeUtil.toJson(request);
        // Rows below are the fixture's verified receipts, not a list of names taken from the PUT request.
        String receiptRows = JsonSerdeUtil.toJson(PaimonSnapshotCommitPolicyTest.objects(target, version).stream()
                .map(m -> List.of(m.namespaceId(), m.uri(), m.version(), Long.toString(m.bytes()), m.sha256())).toList());
        try (var replay = c.prepareStatement("SELECT request=CAST(? AS JSONB) AND members=CAST(? AS JSONB) "
                + "FROM accepted WHERE id=? AND write=?")) {
            replay.setString(1, wire);
            replay.setString(2, receiptRows);
            replay.setObject(3, target.tableId());
            replay.setString(4, write);
            try (var row = replay.executeQuery()) {
                if (row.next()) return row.getBoolean(1);
            }
        }
        try {
            PaimonSnapshotCommitPolicy.requireApplicable(current, sealed, verified(current, version), request);
        } catch (IllegalStateException stale) {
            return false;
        }
        try (var insert = c.prepareStatement("INSERT INTO accepted VALUES(?,?,CAST(? AS JSONB),CAST(? AS JSONB))");
                var head = c.prepareStatement("UPDATE authority_head SET revision=?,snap=? WHERE id=? AND revision=?")) {
            insert.setObject(1, target.tableId());
            insert.setString(2, write);
            insert.setString(3, wire);
            insert.setString(4, receiptRows);
            assertThat(insert.executeUpdate()).isOne();
            head.setObject(1, UUID.randomUUID());
            head.setLong(2, request.getSnapshot().id());
            head.setObject(3, current.tableId());
            head.setObject(4, current.revision());
            assertThat(head.executeUpdate()).isOne();
            return true;
        }
    }
}
