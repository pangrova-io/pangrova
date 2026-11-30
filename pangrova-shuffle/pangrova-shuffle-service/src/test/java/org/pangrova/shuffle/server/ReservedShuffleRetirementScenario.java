package org.pangrova.shuffle.server;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.shuffle.server.ShuffleObjectPublications.Slot;
import org.pangrova.shuffle.server.ShuffleServiceModel.CleanupCommand;
import org.pangrova.shuffle.server.ShuffleServiceModel.CleanupLease;
import org.pangrova.shuffle.server.ShuffleServiceModel.CleanupPlan;

import java.io.ByteArrayInputStream;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.shuffle.server.persistence.JdbcTransactions.transaction;

/** Terminal handoff and independently leased historical GC over real PG connections and HTTP revisions. */
final class ReservedShuffleRetirementScenario {
    private static final String QUERY = "q-retire";
    private static final String SHUFFLE = "retire";
    private static final byte[] PAYLOAD = {8, 1, 3};
    private static final String DIGEST = Sha256Digests.sha256Hex(PAYLOAD);

    private ReservedShuffleRetirementScenario() {}

    static void exercise(DataSource db, ReservedShuffleObjectHttpFixture http) throws Exception {
        ReservedShufflePublicationIntegrationTest.seed(db, QUERY, SHUFFLE);
        var ledger = new ShuffleObjectPublications(db);
        var objects = new ReservedShuffleObjects(ledger, http.storage, http.location);
        var gc = new ReservedShuffleReclaimer(db, http.storage, http.location);
        var lifecycle = new PostgresShuffleLifecycleTransitions(db);
        Slot published = slot(db, objects, "published");
        objects.submit(published, bytes());
        var original = objects.verifyAndPublish(published).revision();
        // An out-of-band replacement must never be deleted by exact retirement of the admitted write.
        var replacement = http.storage.putReservedRevision(http.location, published.path(), bytes(), PAYLOAD.length, null);
        var held = ledger.beginVerification(published);
        lifecycle.settleManifestWrite(published.reservation().toString(), SHUFFLE, published.logical());
        var late = slot(db, objects, "late");
        ledger.start(late);
        var delayedAck = http.storage.putReservedRevision(http.location, late.path(), bytes(), PAYLOAD.length, null);
        var unknown = slot(db, objects, "lost");
        http.loseReply = true;
        assertThatThrownBy(() -> objects.submit(unknown, bytes())).hasMessageContaining("acknowledged");
        http.loseReply = false;
        var legacy = mimicUntrackedWriter(db, http, published);
        assertThat(gc.reclaimOne()).isFalse();
        assertThat(http.deletes).hasValue(0);

        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId("owner").setOwnerIncarnation("boot")
                .setFencingToken(1).build();
        var command = new CleanupCommand(QUERY, owner);
        long now = System.currentTimeMillis();
        var lease = new CleanupLease(UUID.randomUUID().toString(), now, now + 60_000);
        sql(db, """
                INSERT INTO shuffle_read_pin(pin_id,query_id,read_until_ms,protect_until_ms)
                VALUES(gen_random_uuid(),'q-retire',(EXTRACT(EPOCH FROM now())*1000)::bigint+60000,
                       (EXTRACT(EPOCH FROM now())*1000)::bigint+120000)
                """);
        assertThatThrownBy(() -> lifecycle.beginCleanup(command, lease)).hasMessageContaining("reads");
        assertThat(gc.reclaimOne()).isFalse();
        sql(db, "DELETE FROM shuffle_read_pin WHERE query_id='q-retire'");
        assertThatThrownBy(() -> lifecycle.beginCleanup(command, lease)).hasMessageContaining("writes");
        sql(db, "UPDATE shuffle_write_intent SET recovery_after=now()-interval '1 second' WHERE shuffle_id='retire'");
        var plan = (CleanupPlan) lifecycle.beginCleanup(command, lease);
        sql(db, """
                INSERT INTO public.execution_read_window(read_id,execution_id,protected_until)
                VALUES(gen_random_uuid(),'q-retire',now()+interval '1 hour')
                """);
        assertThatThrownBy(() -> lifecycle.completeCleanup(plan)).hasMessageContaining("drain handoff");
        assertThat(gc.reclaimOne()).isFalse();
        sql(db, "DELETE FROM public.execution_read_window WHERE execution_id='q-retire'");
        assertThat(lifecycle.completeCleanup(plan).uncertainWriteHandoff()).isTrue();
        assertThat(ledger.find(SHUFFLE, published.logical())).isEmpty();
        // Loss of the verifying process must retain its object indefinitely, not merely for a timeout.
        assertThat(gc.reclaimOne()).isFalse();
        ledger.acknowledge(late, delayedAck);
        assertThat(gc.reclaimOne()).isFalse(); // persisted provider ACK is not proof that the writer settled.
        assertThat(http.deletes).hasValue(0);

        held.close();
        http.ignoreDelete = true;
        http.deleteStarted = new CountDownLatch(1);
        http.releaseDelete = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var first = executor.submit(gc::reclaimOne);
            assertThat(http.deleteStarted.await(10, TimeUnit.SECONDS)).isTrue();
            // Fresh process cannot claim the same in-flight exact disposal.
            assertThat(new ReservedShuffleReclaimer(db, http.storage, http.location).reclaimOne()).isFalse();
            http.releaseDelete.countDown();
            assertThatThrownBy(() -> first.get(10, TimeUnit.SECONDS))
                    .hasRootCauseMessage("Exact S3 storage generation is still present after reclaim");
        } finally {
            http.releaseDelete.countDown();
            executor.shutdownNow();
        }
        assertThat(gc.reclaimOne()).isFalse();  // failed positive-absence confirmation backs off.
        http.ignoreDelete = false;
        sql(db, "UPDATE shuffle_object_submission SET reclaim_eligible_after=now()-interval '1 second' WHERE reclaim_token IS NOT NULL");
        assertThat(gc.reclaimOne()).isTrue();
        assertThat(gc.reclaimOne()).isFalse();
        assertThat(http.storage.statRevision(http.location, replacement).immutableVersionId())
                .isEqualTo(replacement.versionId()).isNotEqualTo(original.versionId());
        // Late settlement commits exact participant exit even when the expired write cannot publish.
        assertThatThrownBy(() -> lifecycle.settleManifestWrite(late.reservation().toString(), SHUFFLE, late.logical()))
                .isInstanceOf(SecurityException.class);
        assertThat(gc.reclaimOne()).isTrue();
        assertThat(gc.reclaimOne()).isFalse();
        assertThat(http.deletes).hasValue(3);
        assertThat(ledger.acknowledged(unknown)).isEmpty();
        assertThat(http.storage.statRevision(http.location, legacy).immutableVersionId()).isEqualTo(legacy.versionId());
        assertThat(http.mutableReads).hasValue(0);
        knownOnlyScope(db, http, ledger, objects, gc, lifecycle, owner);
    }

    private static void knownOnlyScope(DataSource db, ReservedShuffleObjectHttpFixture http,
            ShuffleObjectPublications ledger, ReservedShuffleObjects objects, ReservedShuffleReclaimer gc,
            PostgresShuffleLifecycleTransitions lifecycle, ExecutionOwnerIdentity owner) throws Exception {
        String query = "q-known-only";
        String shuffle = "known-only";
        String logical = shuffle + "/node";
        ReservedShufflePublicationIntegrationTest.seed(db, query, shuffle);
        var grant = UUID.fromString(transaction(db, c ->
                PostgresShuffleRecords.reserveWriteIntent(c, query, shuffle, logical, 60_000)));
        Slot known = objects.reserve(grant, shuffle, logical, PAYLOAD.length, DIGEST);
        objects.submit(known, bytes());
        objects.verifyAndPublish(known);
        lifecycle.settleManifestWrite(grant.toString(), shuffle, logical);
        long now = System.currentTimeMillis();
        var lease = new CleanupLease(UUID.randomUUID().toString(), now, now + 60_000);
        var command = new CleanupCommand(query, owner);
        var plan = (CleanupPlan) lifecycle.beginCleanup(command, lease);
        assertThat(lifecycle.completeCleanup(plan).uncertainWriteHandoff()).isFalse();
        // The old public flag is about uncertain legacy prefix compensation only. Logical
        // convergence does not claim physical bytes were reclaimed. V17 evidence is independent.
        assertThat(ledger.find(shuffle, logical)).isEmpty();
        assertThat(http.deletes).hasValue(3);
        assertThat(gc.reclaimOne()).isTrue();
        assertThat(gc.reclaimOne()).isFalse();
        assertThat(http.deletes).hasValue(4);
    }

    private static org.pangrova.common.file.ExactObjectRevision mimicUntrackedWriter(DataSource db,
            ReservedShuffleObjectHttpFixture http, Slot source) throws Exception {
        UUID oldId = UUID.randomUUID();
        UUID oldReservation = UUID.randomUUID();
        String oldPath = "@submissions/" + source.admission().allocation() + "/" + oldReservation + "/" + oldId;
        var actual = http.storage.putReservedRevision(http.location, oldPath, bytes(), PAYLOAD.length, null);
        // V16 binary omits retirement_protocol; these previously untracked operations must remain retained.
        try (var c = db.getConnection(); var s = c.prepareStatement("""
                INSERT INTO shuffle_object_submission(submission_id,reservation_id,allocation_incarnation,
                    query_id,writer_id,writer_incarnation,writer_fence,shuffle_id,logical_key,physical_key,
                    provider,scope_sha256,size_bytes,sha256,stage,version_id)
                SELECT ?,?,allocation_incarnation,query_id,writer_id,writer_incarnation,writer_fence,shuffle_id,
                    'retire/legacy',?,provider,scope_sha256,size_bytes,sha256,'ACKNOWLEDGED',?
                    FROM shuffle_object_submission WHERE submission_id=?
                """)) {
            s.setObject(1, oldId);
            s.setObject(2, oldReservation);
            s.setString(3, actual.objectKey());
            s.setString(4, actual.versionId());
            s.setObject(5, source.id());
            assertThat(s.executeUpdate()).isOne();
        }
        return actual;
    }

    private static Slot slot(DataSource db, ReservedShuffleObjects objects, String suffix) {
        String key = SHUFFLE + "/" + suffix;
        UUID grant = UUID.fromString(transaction(db, c ->
                PostgresShuffleRecords.reserveWriteIntent(c, QUERY, SHUFFLE, key, 60_000)));
        return objects.reserve(grant, SHUFFLE, key, PAYLOAD.length, DIGEST);
    }

    private static ByteArrayInputStream bytes() { return new ByteArrayInputStream(PAYLOAD); }

    private static void sql(DataSource db, String sql) throws Exception {
        try (var c = db.getConnection(); var s = c.createStatement()) { s.execute(sql); }
    }
}
