package org.pangrova.shuffle.server;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.shuffle.ObserveFinalizedShuffleRequest;
import org.pangrova.protocol.v2.shuffle.ShuffleServiceGrpc;
import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.shuffle.security.CoordinatorPeerInterceptor;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;
import org.pangrova.testing.testkit.postgres.PostgresTestDatabases;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.shuffle.server.ShuffleServiceModel.AllocationIdentity;
import static org.pangrova.shuffle.server.ShuffleServiceModel.AllocationShape;
import static org.pangrova.shuffle.server.ShuffleServiceModel.FinalizedObservation;

@Tag("integration")
class OriginalShuffleObservationIntegrationTest {
    @Test
    void readsOnlyExistingFinalizedContentsWithoutReconcilingOrExtendingTheAllocation(@TempDir Path work)
            throws Exception {
        var admin = SharedPostgresContainer.dataSource().unwrap(PGSimpleDataSource.class);
        var db = PostgresTestDatabases.createProductionTopology(admin, "original_shuffle_observation");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        Flyway.configure().dataSource(db).schemas("shuffle").defaultSchema("shuffle")
                .locations("classpath:org/pangrova/shuffle/migration").load().migrate();
        exec(db, """
                INSERT INTO execution_anchor
                    (execution_id, owner_id, owner_incarnation, fencing_token, acquired_at, expires_at)
                VALUES ('ordinary', 'successor', 'next', 6, clock_timestamp(), clock_timestamp() + INTERVAL '1 hour')
                """);
        db.setCurrentSchema("shuffle");
        exec(db, """
                INSERT INTO shuffle_query_scope
                    (query_id, owner_id, owner_incarnation, owner_fencing_token, cleanup_expires_at_ms)
                VALUES ('ordinary', 'original', 'old', 5, 9999999999999)
                """);
        exec(db, """
                INSERT INTO shuffle_allocation
                    (shuffle_id, query_id, stage_id, plan_epoch, partition_count, expected_producer_count,
                     producer_set_checksum, capability_expires_at_ms, state)
                VALUES ('sealed', 'ordinary', 2, 3, 2, 2, decode(repeat('12', 32), 'hex'), 200, 'FINALIZED'),
                       ('pending', 'ordinary', 2, 4, 2, 2, decode(repeat('12', 32), 'hex'), 201, 'REGISTERED')
                """);
        exec(db, """
                INSERT INTO shuffle_finalized_partition
                    (shuffle_id, partition_id, total_bytes, total_rows, committed_last_sequence, output_checksum,
                     manifest_root)
                VALUES ('sealed', 0, 0, 0, -1, decode(repeat('ab', 32), 'hex'), ''::bytea),
                       ('sealed', 1, 0, 0, -1, decode(repeat('cd', 32), 'hex'), ''::bytea)
                """);
        var previous = owner("original", "old", 5);
        var claimant = owner("successor", "next", 6);
        var store = new PostgresShuffleLifecycleTransitions(db);
        var shape = new AllocationShape(2, 2, java.util.HexFormat.of().parseHex("12".repeat(32)));
        var exact = new FinalizedObservation(new AllocationIdentity("sealed", "ordinary", 2, 3), shape,
                previous, claimant);
        var observed = store.observeFinalized(exact);
        assertThat(observed.partitions()).extracting(ShuffleServiceModel.FinalizedPartition::partitionId)
                .containsExactly(0, 1);
        assertThat(observed.totalBytes()).isZero();
        var request = ObserveFinalizedShuffleRequest.newBuilder().setQueryId("ordinary").setShuffleId("sealed")
                .setProducerStageId(2).setPlanEpoch(3).setExpectedPartitions(2).setExpectedProducerPartitions(2)
                .setExpectedProducerSetChecksum(org.pangrova.protocol.v2.Checksum.newBuilder()
                        .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(shape.producerSetChecksum())))
                .setOriginalOwner(previous).setObservingOwner(claimant).build();
        assertAuthenticatedTransport(db, work, request);
        var pending = new FinalizedObservation(new AllocationIdentity("pending", "ordinary", 2, 4), shape,
                previous, claimant);
        assertThatThrownBy(() -> store.observeFinalized(pending)).hasMessageContaining("not finalized");
        var stale = new FinalizedObservation(exact.original(), shape, previous, owner("successor", "stale", 6));
        assertThatThrownBy(() -> store.observeFinalized(stale)).isInstanceOf(SecurityException.class);
        var wrong = new FinalizedObservation(new AllocationIdentity("sealed", "ordinary", 2, 4), shape,
                previous, claimant);
        assertThatThrownBy(() -> store.observeFinalized(wrong)).hasMessageContaining("differs");
        assertReservedReadGrant(db, work, claimant);
        try (var c = db.getConnection(); var s = c.createStatement(); var row = s.executeQuery("""
                SELECT scope.owner_fencing_token, a.capability_expires_at_ms, a.metadata_version, a.state
                FROM shuffle_query_scope scope JOIN shuffle_allocation a USING (query_id) WHERE a.shuffle_id = 'sealed'
                """)) {
            assertThat(row.next()).isTrue();
            assertThat(row.getLong(1)).isEqualTo(5);
            assertThat(row.getLong(2)).isEqualTo(200);
            assertThat(row.getLong(3)).isZero();
            assertThat(row.getString(4)).isEqualTo("FINALIZED");
        }
        exec(db, """
                UPDATE shuffle_query_scope
                SET cleanup_expires_at_ms = (extract(epoch FROM clock_timestamp()) * 1000)::bigint - 1000
                WHERE query_id = 'ordinary'
                """);
        assertThatThrownBy(() -> store.observeFinalized(exact)).hasMessageContaining("retention expired");
    }

    @Test
    void retriesExactRegistrationAfterLostReplyWithoutAllocatingASecondGeneration(@TempDir Path work)
            throws Exception {
        var admin = SharedPostgresContainer.dataSource().unwrap(PGSimpleDataSource.class);
        var db = PostgresTestDatabases.createProductionTopology(admin, "shuffle_lost_registration");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        Flyway.configure().dataSource(db).schemas("shuffle").defaultSchema("shuffle")
                .locations("classpath:org/pangrova/shuffle/migration").load().migrate();
        exec(db, """
                INSERT INTO execution_anchor
                    (execution_id, owner_id, owner_incarnation, fencing_token, acquired_at, expires_at)
                VALUES ('lost-register', 'original', 'old', 5, clock_timestamp(), clock_timestamp() + INTERVAL '1 hour')
                """);
        var previous = owner("original", "old", 5);
        var successor = owner("successor", "next", 6);
        long expiry = Clock.systemUTC().millis() + 60_000;
        var shape = new AllocationShape(1, 2, java.util.HexFormat.of().parseHex("12".repeat(32)));
        var password = work.resolve("lost-registration-db-password");
        Files.writeString(password, db.getPassword() == null ? "fixture-only" : db.getPassword());
        var config = new ShuffleServiceConfig.Database(db.getURL(), db.getUser(), password, 2);
        var original = new ShuffleServiceModel.RegisterCommand("", "lost-register", 2, 1, previous, shape, expiry);
        try (var store = PostgresShuffleStore.create(config)) {
            store.register(original); // Intentionally discard the returned allocation ID.
        }
        db.setCurrentSchema("shuffle");
        var before = readRegistration(db);
        exec(db, """
                UPDATE public.execution_anchor SET owner_id='successor', owner_incarnation='next', fencing_token=6,
                    recovery_drain_state=1 WHERE execution_id='lost-register'
                """);
        try (var newStore = PostgresShuffleStore.create(config)) {
            var mismatch = new AllocationShape(1, 2, java.util.HexFormat.of().parseHex("34".repeat(32)));
            assertThatThrownBy(() -> newStore.register(new ShuffleServiceModel.RegisterCommand(
                    "", "lost-register", 2, 1, successor, mismatch, expiry + 1000)))
                    .hasMessageContaining("conflicts with the existing generation");
            assertThat(readRegistration(db)).isEqualTo(before);
            assertThatThrownBy(() -> newStore.register(original)).isInstanceOf(SecurityException.class);
            assertThat(readRegistration(db)).isEqualTo(before);
            var joined = newStore.register(new ShuffleServiceModel.RegisterCommand(
                    "", "lost-register", 2, 1, successor, shape, expiry + 1000));
            assertThat(joined.identity().shuffleId()).isEqualTo(before.id());
            assertThat(joined.owner()).isEqualTo(successor);
            assertThat(readRegistration(db).id()).isEqualTo(before.id());
            assertThat(readRegistration(db).ownerFence()).isEqualTo(6);
            assertAdaptiveGrantScope(db, newStore, successor, before.id(), expiry);
        }
    }

    private static void assertAdaptiveGrantScope(PGSimpleDataSource db, PostgresShuffleStore store,
            ExecutionOwnerIdentity owner, String output, long expiry) throws Exception {
        exec(db, """
                INSERT INTO shuffle_allocation
                    (shuffle_id, query_id, stage_id, plan_epoch, partition_count, expected_producer_count,
                     producer_set_checksum, capability_expires_at_ms, state)
                VALUES ('adaptive-prior', 'lost-register', 0, 1, 2, 1, decode(repeat('34', 32), 'hex'),
                        9999999999999, 'FINALIZED')
                """);
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId("lost-register")
                .setTaskId("original-compute").setStageId(2).setPartitionId(0).setPlanEpoch(1)
                .setFencingToken(1).setControlEpoch(1).setExecutionOwner(owner)
                .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
        var event = java.util.UUID.randomUUID();
        var input = java.util.Map.of("exchange", "source", "producerStage", 0, "generation", 1,
                "allocation", "adaptive-prior", "receiptSha256", "1".repeat(64),
                "originalContentSha256", "2".repeat(64), "originalWireSha256", "3".repeat(64));
        byte[] layout = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsBytes(java.util.Map.of(
                "admission", event.toString(), "graphSha256", "4".repeat(64), "requestSha256", "5".repeat(64),
                "computeStage", 2, "computeSha256", "6".repeat(64), "terminalStage", 3, "originalPartitions", 2,
                "optimizer", java.util.Map.of("enabled", true), "inputs", List.of(input),
                "consumers", List.of(java.util.Map.of("partitions", java.util.Map.of(
                                "startInclusive", 0, "endExclusive", 1), "ranges", List.of()),
                        java.util.Map.of("partitions", java.util.Map.of(
                                "startInclusive", 1, "endExclusive", 2), "ranges", List.of()))));
        long deadline = expiry - 1_000;
        var slot = new org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent.PartitionIntent(0,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(attempt.toByteArray()), deadline,
                List.of("adaptive-prior"));
        var second = attempt.toBuilder().setTaskId("original-compute-second").setPartitionId(1).build();
        var slot2 = new org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent.PartitionIntent(1,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(second.toByteArray()), deadline,
                List.of("adaptive-prior"));
        var intent = new org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent("lost-register",
                owner.getOwnerId(), owner.getOwnerIncarnation(), owner.getFencingToken(), 2, 1, output,
                List.of(slot, slot2));
        try (var c = db.getConnection(); var put = c.prepareStatement("""
                INSERT INTO public.query_state_journal (query_id,state,timestamp_ms,event_id,coordinator_id,principal,
                   idempotency_key_digest,request_fingerprint,acceptance_receipt_json,retention_ms,
                   live_read_checkpoint, original_adaptive_compute_layout, original_adaptive_shuffle_intent)
                VALUES ('lost-register','QUEUED',0,?,'original','reader',repeat('1',64),repeat('5',64),
                    '{}',60000,?,?,?)
                """)) {
            put.setObject(1, event);
            put.setBytes(2, new byte[] {1});
            put.setBytes(3, layout);
            put.setBytes(4, intent.encode());
            put.executeUpdate();
        }
        var read = org.pangrova.shuffle.security.enums.CapabilityOperation.READ;
        var write = org.pangrova.shuffle.security.enums.CapabilityOperation.WRITE;
        var prior = readRegistration(db);
        assertThat(store.renewTaskAccess(output, owner, expiry, attempt, write, true)).isEqualTo(deadline);
        assertThat(store.renewTaskAccess("adaptive-prior", owner, expiry, attempt, read, true)).isEqualTo(deadline);
        assertThatThrownBy(() -> store.renewTaskAccess(output, owner, expiry, attempt, write, false))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> store.renewTaskAccess(output, owner, expiry, attempt, read, true))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> store.renewTaskAccess(output, owner, expiry,
                attempt.toBuilder().setTaskId("different-compute").build(), write, true))
                .isInstanceOf(SecurityException.class);
        assertThat(readRegistration(db)).isEqualTo(prior);
        assertThatThrownBy(() -> store.batchStore().openWriteWindow(output, attempt, 1_000))
                .hasMessageContaining("not been durably issued");
        assertThatThrownBy(() -> store.openTaskRead(attempt, "adaptive-prior", 0, 0, null, deadline, 1_000))
                .hasMessageContaining("not been durably issued");
        var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.newBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(deadline)
                .setCanonicalRequestChecksum(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[] {1}))
                .build();
        try (var c = db.getConnection(); var put = c.prepareStatement("""
                INSERT INTO public.task_state_journal
                  (query_id,task_id,stage_id,state,timestamp_ms,event_id,worker_id,worker_host,worker_http_port,
                   coordinator_id,owner_incarnation,owner_fencing_token,admission_seal)
                VALUES ('lost-register','original-compute',2,'SCHEDULED',0,?,'worker','worker.test',8080,
                    'successor','next',6,?)
                """)) {
            put.setObject(1, java.util.UUID.randomUUID());
            put.setBytes(2, seal.toByteArray());
            c.setSchema("public");
            put.executeUpdate();
        }
        assertThatThrownBy(() -> store.openTaskRead(attempt, "adaptive-prior", 1, 0, null, deadline, 1_000))
                .hasMessageContaining("outside the frozen physical partition");
        exec(db, """
                INSERT INTO shuffle_finalized_partition
                    (shuffle_id,partition_id,total_bytes,total_rows,committed_last_sequence,output_checksum,manifest_root)
                VALUES ('adaptive-prior',0,0,0,-1,decode(repeat('ab',32),'hex'),''::bytea)
                """);
        var admitted = store.openTaskRead(attempt, "adaptive-prior", 0, 0, null, deadline, 1_000);
        store.releaseRead(admitted.pin().id());
        assertThat(store.batchStore().openWriteWindow(output, attempt, 1_000)).isNotNull();
    }

    private record RegisteredAllocation(String id, long ownerFence, long allocationExpiry, long scopeExpiry) {}

    private static RegisteredAllocation readRegistration(PGSimpleDataSource db) throws Exception {
        try (var c = db.getConnection(); var s = c.createStatement(); var row = s.executeQuery("""
                SELECT a.shuffle_id, q.owner_fencing_token, a.capability_expires_at_ms, q.cleanup_expires_at_ms
                FROM shuffle_allocation a JOIN shuffle_query_scope q USING(query_id)
                WHERE a.query_id = 'lost-register' AND a.stage_id = 2 AND a.plan_epoch = 1
                """)) {
            assertThat(row.next()).isTrue();
            var registration = new RegisteredAllocation(row.getString(1), row.getLong(2), row.getLong(3), row.getLong(4));
            assertThat(row.next()).isFalse();
            return registration;
        }
    }

    private static void assertReservedReadGrant(PGSimpleDataSource db, Path work, ExecutionOwnerIdentity claimant)
            throws Exception {
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId("ordinary")
                .setTaskId("result-only").setStageId(3).setPartitionId(0).setPlanEpoch(1)
                .setFencingToken(1).setControlEpoch(1).setExecutionOwner(claimant)
                .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
        long deadline = Clock.systemUTC().millis() + 60_000;
        var slot = new org.pangrova.protocol.catalog.OriginalResultReadIntent.PartitionIntent(
                0, org.pangrova.common.crypto.Sha256Digests.sha256Hex(attempt.toByteArray()), deadline, List.of("sealed"));
        var intent = new org.pangrova.protocol.catalog.OriginalResultReadIntent(
                "ordinary", claimant.getOwnerId(), claimant.getOwnerIncarnation(), claimant.getFencingToken(),
                3, List.of(slot));
        var password = work.resolve("recovered-read-db-password");
        Files.writeString(password, db.getPassword() == null ? "fixture-only" : db.getPassword());
        try (var metadata = PostgresShuffleStore.create(new ShuffleServiceConfig.Database(
                db.getURL(), db.getUser(), password, 2))) {
            var read = org.pangrova.shuffle.security.enums.CapabilityOperation.READ;
            var write = org.pangrova.shuffle.security.enums.CapabilityOperation.WRITE;
            long ttl = deadline + 10_000;
            assertThatThrownBy(() -> metadata.renewTaskAccess("sealed", claimant, ttl, attempt, read, true))
                    .isInstanceOf(SecurityException.class);
            exec(db, "UPDATE public.execution_anchor SET recovery_drain_state=1 WHERE execution_id='ordinary'");
            try (var connection = db.getConnection(); var sql = connection.prepareStatement("""
                    INSERT INTO public.query_state_journal
                        (query_id,state,timestamp_ms,event_id,coordinator_id,principal,idempotency_key_digest,
                         request_fingerprint,acceptance_receipt_json,retention_ms,
                         live_read_checkpoint,original_result_read_intent)
                    VALUES ('ordinary','QUEUED',0,?,'original','reader',repeat('1',64),repeat('2',64),'{}',60000,?,?)
                    """)) {
                sql.setObject(1, java.util.UUID.randomUUID());
                sql.setBytes(2, new byte[] {1});
                sql.setBytes(3, intent.encode());
                sql.executeUpdate();
            }
            assertThat(metadata.renewTaskAccess("sealed", claimant, ttl, attempt, read, true)).isEqualTo(deadline);
            assertThatThrownBy(() -> metadata.renewTaskAccess("sealed", claimant, ttl, attempt, write, true))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> metadata.renewTaskAccess("sealed", claimant, ttl, attempt, read, false))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> metadata.renewTaskAccess(
                    "sealed", claimant, ttl, attempt.toBuilder().setTaskId("different").build(), read, true))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> metadata.renewTaskAccess("pending", claimant, ttl, attempt, read, true))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> metadata.renewTaskAccess("sealed", claimant, deadline - 1, attempt, read, true))
                    .isInstanceOf(SecurityException.class);
            verifyRecoveredReadPin(db, metadata, attempt, deadline);
        }
    }

    private static void verifyRecoveredReadPin(PGSimpleDataSource db, PostgresShuffleStore metadata,
            org.pangrova.protocol.v2.TaskAttemptId attempt, long deadline) throws Exception {
        assertThatThrownBy(() -> metadata.openTaskRead(attempt, "sealed", 0, 0, null, deadline, 1_000))
                .hasMessageContaining("not been durably issued");
        var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.newBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(deadline)
                .setCanonicalRequestChecksum(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[] {1}))
                .build();
        try (var connection = db.getConnection(); var sql = connection.prepareStatement("""
                INSERT INTO public.task_state_journal
                    (query_id,task_id,stage_id,state,timestamp_ms,event_id,worker_id,worker_host,worker_http_port,
                     coordinator_id,owner_incarnation,owner_fencing_token,admission_seal)
                VALUES ('ordinary','result-only',3,'SCHEDULED',0,?,'worker','worker.test',8080,'successor','next',6,?)
                """)) {
            sql.setObject(1, java.util.UUID.randomUUID());
            sql.setBytes(2, seal.toByteArray());
            connection.setSchema("public");
            sql.executeUpdate();
        }
        assertThatThrownBy(() -> metadata.openTaskRead(attempt, "sealed", 1, 0, null, deadline, 1_000))
                .hasMessageContaining("only reopen its original whole partition");
        var admitted = metadata.openTaskRead(attempt, "sealed", 0, 0, null, deadline, 1_000);
        assertThat(admitted.published().partition().committedLastSequence()).isEqualTo(-1);
        var pin = admitted.pin().id();
        assertThat(metadata.grantTaskReadWindow(attempt, "sealed", deadline, pin)).isPositive();
        metadata.releaseRead(pin);
        assertThatThrownBy(() -> metadata.grantTaskReadWindow(attempt, "sealed", deadline, pin))
                .hasMessageContaining("closed, expired or terminally fenced");
    }

    private static void assertAuthenticatedTransport(PGSimpleDataSource db, Path work,
            ObserveFinalizedShuffleRequest request) throws Exception {
        var passwordPath = work.resolve("test-db-password");
        var password = db.getPassword();
        Files.writeString(passwordPath, password == null || password.isEmpty() ? "fixture-only" : password);
        var database = new ShuffleServiceConfig.Database(db.getURL(), db.getUser(), passwordPath, 2);
        try (var metadata = PostgresShuffleStore.create(database)) {
            var engine = new ShuffleServiceEngine(null, metadata, metadata.batchStore(), null, null,
                    Clock.systemUTC());
            var limits = new ShuffleServiceConfig.Limits(1024, 4096, 16384, 2, 2, 4);
            try (var transport = new CanonicalShuffleGrpcServer(engine, limits)) {
                assertPeer(transport, request, List.of("localhost"), true);
                assertPeer(transport, request, List.of("coordinator.example"), false);
            }
        }
    }

    private static void assertPeer(CanonicalShuffleGrpcServer transport, ObserveFinalizedShuffleRequest request,
            List<String> permitted, boolean allowed) throws Exception {
        var certificate = Path.of(Objects.requireNonNull(
                OriginalShuffleObservationIntegrationTest.class.getResource("/tls/localhost-cert.pem")).toURI());
        var key = Path.of(Objects.requireNonNull(
                OriginalShuffleObservationIntegrationTest.class.getResource("/tls/localhost-key.pem")).toURI());
        var tls = new ShuffleServiceConfig.Security(
                certificate, key, certificate, key, permitted, Duration.ofMinutes(1));
        var server = NettyServerBuilder.forPort(0).sslContext(ShuffleServerRuntime.serverSslContext(tls))
                .addService(transport).intercept(new CoordinatorPeerInterceptor(permitted)).build().start();
        var channel = NettyChannelBuilder.forAddress("localhost", server.getPort())
                .sslContext(GrpcSslContexts.forClient().trustManager(certificate.toFile())
                        .keyManager(certificate.toFile(), key.toFile()).build())
                .build();
        try {
            var stub = ShuffleServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
            if (allowed) {
                assertThat(stub.observeFinalizedShuffle(request).getPartitionsCount()).isEqualTo(2);
            } else {
                assertThatThrownBy(() -> stub.observeFinalizedShuffle(request))
                        .isInstanceOfSatisfying(StatusRuntimeException.class, denied ->
                                assertThat(denied.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));
            }
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
            channel.awaitTermination(5, TimeUnit.SECONDS);
            server.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static ExecutionOwnerIdentity owner(String name, String boot, long token) {
        return ExecutionOwnerIdentity.newBuilder().setOwnerId(name).setOwnerIncarnation(boot).setFencingToken(token)
                .build();
    }

    private static void exec(DataSource db, String sql) throws Exception {
        try (var c = db.getConnection(); var s = c.createStatement()) {
            s.executeUpdate(sql);
        }
    }
}
