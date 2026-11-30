package org.pangrova.shuffle.server;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.shuffle.server.ShuffleObjectPublications.Slot;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.testcontainers.containers.PostgreSQLContainer;

import java.io.ByteArrayInputStream;
import java.util.UUID;
import java.sql.Connection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.shuffle.server.persistence.JdbcTransactions.transaction;

/** Real PostgreSQL competing connections and real S3 SDK HTTP transport; no storage-map substitution. */
class ReservedShufflePublicationIntegrationTest extends ContainerTestBase {
    private static final String SHUFFLE = "run";
    private static final String LOGICAL = "run/producer-0/attempt-0/data";

    @Test
    void independentPutsPublishAtMostOneVerifiedExactWinner() throws Exception {
        try (var pg = new PostgreSQLContainer<>("postgres:16-alpine")) {
            pg.start();
            exercise(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
        }
    }

    static void exercise(String jdbc, String user, String password) throws Exception {
        Flyway.configure().dataSource(jdbc, user, password).locations("classpath:db/migration").load().migrate();
        Flyway.configure().dataSource(jdbc, user, password).schemas("shuffle").defaultSchema("shuffle")
                .locations("classpath:org/pangrova/shuffle/migration").target(MigrationVersion.fromVersion("15"))
                .load().migrate();
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbc);
        config.setUsername(user);
        config.setPassword(password);
        config.setSchema("shuffle");
        try (var db = new HikariDataSource(config); var http = new ReservedShuffleObjectHttpFixture()) {
            seed(db, "q-old", "run-old");
            UUID legacy = UUID.randomUUID();
            try (var c = db.getConnection(); var s = c.prepareStatement("""
                    INSERT INTO shuffle_write_intent(reservation_id,shuffle_id,object_key,recovery_after)
                    VALUES(?,'run-old','run-old/node',now()+INTERVAL '1 hour')
                    """)) {
                s.setObject(1, legacy);
                s.executeUpdate();
            }
            Flyway.configure().dataSource(db).schemas("shuffle").defaultSchema("shuffle")
                    .locations("classpath:org/pangrova/shuffle/migration").load().migrate();
            seed(db, "q", SHUFFLE);
            var ledger = new ShuffleObjectPublications(db);
            var objects = new ReservedShuffleObjects(ledger, http.storage, http.location);
            String oldDigest = Sha256Digests.sha256Hex(new byte[0]);
            assertThatThrownBy(() -> objects.reserve(legacy, "run-old", "run-old/node", 0, oldDigest))
                    .isInstanceOf(SecurityException.class);
            // A live V15 allocation can still acquire legacy reservations after upgrade. Never backfill
            // application authority or a new physical identity for that allocation.
            UUID olderAllocation = UUID.fromString(transaction(db, c -> PostgresShuffleRecords.reserveWriteIntent(
                    c, "q-old", "run-old", "run-old/node", 60_000)));
            assertThatThrownBy(() -> objects.reserve(olderAllocation, "run-old", "run-old/node", 0, oldDigest))
                    .isInstanceOf(SecurityException.class);
            // Cross a provider range boundary. A pinned range verifier must never materialize one whole object.
            byte[] data = new byte[8 * 1024 * 1024 + 113];
            java.util.Arrays.fill(data, (byte) 0x49);
            String digest = Sha256Digests.sha256Hex(data);
            Slot a = reserve(db, objects, LOGICAL, data.length, digest);
            objects.submit(a, new ByteArrayInputStream(data));
            Slot b = reserve(db, objects, LOGICAL, data.length, digest);
            objects.submit(b, new ByteArrayInputStream(data));
            assertThat(a.physicalKey()).isNotEqualTo(b.physicalKey());
            assertThat(a.path()).doesNotStartWith("run/");
            assertThat(ledger.acknowledged(a).orElseThrow().versionId()).isNotEqualTo(
                    ledger.acknowledged(b).orElseThrow().versionId());
            assertThat(ledger.find(SHUFFLE, LOGICAL)).isEmpty();
            var other = new ReservedShuffleObjects(ledger, http.storage, new ObjectLocation(
                    http.location.profile(), "warehouse/other"));
            assertThatThrownBy(() -> other.submit(a, new ByteArrayInputStream(data)))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> other.reserve(grant(db, LOGICAL), SHUFFLE, LOGICAL, data.length, digest))
                    .isInstanceOf(SecurityException.class);
            // A newer process cannot retransmit the PUT. It can verify and publish the acknowledged historical id.
            var recoveredLedger = new ShuffleObjectPublications(db);
            var restoredB = recoveredLedger.recover(b.reservation(), b.id());
            assertThatThrownBy(() -> recoveredLedger.recover(a.reservation(), b.id())).isInstanceOf(SecurityException.class);
            var restarted = new ReservedShuffleObjects(recoveredLedger, http.storage, http.location);
            assertThatThrownBy(() -> restarted.submit(a, new ByteArrayInputStream(data)))
                    .isInstanceOfAny(IllegalStateException.class, SecurityException.class);
            var executor = Executors.newFixedThreadPool(2);
            var go = new CountDownLatch(1);
            try (var barrier = db.getConnection()) {
                barrier.setAutoCommit(false);
                int blocker;
                try (var s = barrier.createStatement()) {
                    s.execute("LOCK TABLE shuffle_object_publication IN SHARE MODE");
                    try (var r = s.executeQuery("SELECT pg_backend_pid()")) {
                        r.next();
                        blocker = r.getInt(1);
                    }
                }
                var left = executor.submit(() -> { go.await(); return objects.verifyAndPublish(a); });
                var right = executor.submit(() -> { go.await(); return restarted.verifyAndPublish(restoredB); });
                go.countDown();
                awaitBothInsertions(db, blocker);
                barrier.commit();
                assertThat(left.get(30, TimeUnit.SECONDS)).isEqualTo(right.get(30, TimeUnit.SECONDS));
            } finally {
                executor.shutdownNow();
            }
            assertThat(http.ranges).hasValue(4);
            assertThat(stages(db, "PUBLISHED")).isOne();
            assertThat(stages(db, "SUPERSEDED")).isOne();
            var winner = ledger.find(SHUFFLE, LOGICAL).orElseThrow();
            assertThat(winner.slot()).isIn(a, b);

            byte[] different = {6, 9};
            Slot conflict = reserve(db, objects, LOGICAL, 2, Sha256Digests.sha256Hex(different));
            objects.submit(conflict, new ByteArrayInputStream(different));
            assertThatThrownBy(() -> objects.verifyAndPublish(conflict)).hasMessageContaining("conflicting");
            Slot corrupt = reserve(db, objects, LOGICAL + "-bad", 2, Sha256Digests.sha256Hex(new byte[]{4, 2}));
            objects.submit(corrupt, new ByteArrayInputStream(different));
            assertThatThrownBy(() -> objects.verifyAndPublish(corrupt)).hasMessageContaining("digest");
            assertThat(ledger.find(SHUFFLE, corrupt.logical())).isEmpty();

            byte[] empty = {};
            String emptyDigest = Sha256Digests.sha256Hex(empty);
            Slot zero = reserve(db, objects, LOGICAL + "-zero", 0, emptyDigest);
            objects.submit(zero, new ByteArrayInputStream(empty));
            int heads = http.heads.get();
            int ranges = http.ranges.get();
            assertThat(objects.verifyAndPublish(zero).revision().sizeBytes()).isZero();
            assertThat(http.heads).hasValue(heads + 1);
            assertThat(http.ranges).hasValue(ranges);

            Slot uncertain = reserve(db, objects, LOGICAL + "-lost", 0, emptyDigest);
            http.loseReply = true;
            int writes = http.puts.get();
            assertThatThrownBy(() -> objects.submit(uncertain, new ByteArrayInputStream(empty)))
                    .hasMessageContaining("acknowledged");
            http.loseReply = false;
            assertThatThrownBy(() -> objects.submit(uncertain, new ByteArrayInputStream(empty)))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(http.puts).hasValue(writes + 1);
            assertThat(ledger.acknowledged(uncertain)).isEmpty();
            assertThatThrownBy(() -> objects.verifyAndPublish(uncertain)).hasMessageContaining("acknowledge");
            assertThat(ledger.find(SHUFFLE, uncertain.logical())).isEmpty();

            // Actual producer-prefix grant; no lateral write into another attempt and no upload after takeover.
            var batch = new PostgresShuffleBatchStore(db);
            var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("q").setStageId(1).setPlanEpoch(2)
                    .setPartitionId(0).setAttemptId(0).setFencingToken(7).setControlEpoch(3).setTaskId("p")
                    .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                            .setOwnerIncarnation("boot").setFencingToken(1))
                    .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                            .setAdmissionDomainId(UUID.randomUUID().toString())
                            .setIncarnationId(UUID.randomUUID().toString())).build();
            UUID grant = UUID.fromString(batch.openWriteWindow(SHUFFLE, attempt, 60_000).reservation());
            assertThatThrownBy(() -> objects.reserve(grant, SHUFFLE, "run/producer-0/attempt-1/x", 0, emptyDigest))
                    .isInstanceOf(SecurityException.class);
            Slot late = objects.reserve(grant, SHUFFLE, LOGICAL + "-late", 0, emptyDigest);
            ledger.start(late);
            var ack = http.storage.putReservedRevision(http.location, late.path(), new ByteArrayInputStream(empty),
                    0, null);
            sql(db, "UPDATE public.execution_anchor SET owner_incarnation='new',fencing_token=2");
            sql(db, "UPDATE shuffle_query_scope SET owner_incarnation='new',owner_fencing_token=2");
            ledger.acknowledge(late, ack);
            assertThat(ledger.acknowledged(late)).contains(ack);
            heads = http.heads.get();
            assertThatThrownBy(() -> objects.verifyAndPublish(late)).isInstanceOf(SecurityException.class);
            assertThat(http.heads).hasValue(heads);
            assertThat(ledger.find(SHUFFLE, late.logical())).isEmpty();
            assertThat(http.mutableReads).hasValue(0);
            Slot beforeReuse = reserve(db, objects, LOGICAL + "-reused", 0, emptyDigest);
            objects.submit(beforeReuse, new ByteArrayInputStream(empty));
            sql(db, "DELETE FROM shuffle_allocation");
            assertThat(ledger.find(SHUFFLE, LOGICAL)).isEmpty();
            assertThat(stages(db, "SUBMITTED")).isOne();
            sql(db, "DELETE FROM shuffle_write_intent");
            assertThat(ledger.recover(late.reservation(), late.id()).admission()).isEqualTo(late.admission());
            allocate(db, "q", SHUFFLE);
            var replacement = reserve(db, objects, beforeReuse.logical(), 0, emptyDigest);
            assertThat(replacement.admission().writer()).isEqualTo(beforeReuse.admission().writer());
            assertThat(replacement.admission().fence()).isEqualTo(beforeReuse.admission().fence());
            assertThat(replacement.admission().allocation()).isNotEqualTo(beforeReuse.admission().allocation());
            // Even an erroneous replay of the same reservation id on a new allocation cannot adopt old bytes.
            try (var c = db.getConnection(); var s = c.prepareStatement(
                    "UPDATE shuffle_write_intent SET reservation_id=? WHERE reservation_id=?")) {
                s.setObject(1, beforeReuse.reservation());
                s.setObject(2, replacement.reservation());
                s.executeUpdate();
            }
            assertThatThrownBy(() -> objects.verifyAndPublish(beforeReuse))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("different allocation");
            assertThat(ledger.find(SHUFFLE, beforeReuse.logical())).isEmpty();
            ReservedShuffleRetirementScenario.exercise(db, http);
            assertThat(ledger.acknowledged(late)).contains(ack);
        }
    }

    private static void awaitBothInsertions(DataSource db, int blocker) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        // Use an autocommit connection so PostgreSQL refreshes its activity snapshot on every sample.
        try (Connection c = db.getConnection(); var s = c.prepareStatement("""
                SELECT count(*) FROM pg_catalog.pg_stat_activity
                WHERE query LIKE 'INSERT INTO shuffle_object_publication%' AND ? = ANY(pg_blocking_pids(pid))
                """)) {
            s.setInt(1, blocker);
            while (System.nanoTime() < deadline) {
                try (var r = s.executeQuery()) {
                    r.next();
                    if (r.getInt(1) == 2) return;
                }
                Thread.sleep(10);
            }
        }
        throw new AssertionError("Both real PostgreSQL transactions did not reach the publication CAS");
    }

    private static Slot reserve(DataSource db, ReservedShuffleObjects objects, String key, long size, String sha) {
        return objects.reserve(grant(db, key), SHUFFLE, key, size, sha);
    }

    private static UUID grant(DataSource db, String key) {
        return UUID.fromString(transaction(db, c -> PostgresShuffleRecords.reserveWriteIntent(c, "q", SHUFFLE,
                key, 60_000)));
    }

    private static int stages(DataSource db, String stage) throws Exception {
        try (var c = db.getConnection();
                var s = c.prepareStatement("SELECT count(*) FROM shuffle_object_submission WHERE stage=?")) {
            s.setString(1, stage);
            try (var r = s.executeQuery()) {
                r.next();
                return r.getInt(1);
            }
        }
    }

    static void seed(DataSource db, String queryId, String shuffleId) throws Exception {
        run(db, """
                INSERT INTO public.execution_anchor(execution_id,owner_id,owner_incarnation,fencing_token,
                        acquired_at,expires_at) VALUES(?,'owner','boot',1,now(),now()+INTERVAL '1 hour')
                """, queryId);
        run(db, """
                INSERT INTO shuffle_query_scope(query_id,owner_id,owner_incarnation,owner_fencing_token,
                        cleanup_expires_at_ms) VALUES(?,'owner','boot',1,1)
                """, queryId);
        allocate(db, queryId, shuffleId);
    }

    private static void allocate(DataSource db, String queryId, String shuffleId) throws Exception {
        run(db, """
                INSERT INTO shuffle_allocation(shuffle_id,query_id,stage_id,plan_epoch,partition_count,
                        expected_producer_count,producer_set_checksum,capability_expires_at_ms,state)
                VALUES (?,?,1,2,1,1,decode(repeat('00',32),'hex'),1,'REGISTERED')
                """, shuffleId, queryId);
    }

    private static void run(DataSource db, String sql, String... values) throws Exception {
        try (var c = db.getConnection(); var s = c.prepareStatement(sql)) {
            for (int i = 0; i < values.length; i++) s.setString(i + 1, values[i]);
            s.execute();
        }
    }

    private static void sql(DataSource db, String sql) throws Exception {
        try (var c = db.getConnection(); var s = c.createStatement()) {
            s.execute(sql);
        }
    }
}
