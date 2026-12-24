package org.pangrova.persistence.materialization.postgresql;

import org.pangrova.materialization.api.enums.SchedulePauseAction;
import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.port.DefinitionChange;
import org.pangrova.materialization.api.enums.GcState;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.stream.Stream;
import org.pangrova.testing.testkit.postgres.JdbcMutationFault;
import org.pangrova.execution.api.identity.QueryId;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.DefinitionFingerprint;
import org.pangrova.materialization.api.domain.ColumnDefinition;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Dependency;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.GcLedgerEntry;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.domain.OutputSchema;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.PolicySnapshot;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.domain.ScheduleClaim;
import org.pangrova.materialization.api.domain.ScheduleSettlement;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.port.SchedulingPauseCommand;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.domain.SourcePin;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.port.CommandRecord;
import org.pangrova.persistence.materialization.api.publication.MaterializationCatalog;
import org.pangrova.persistence.materialization.api.publication.MaterializationPublicationSnapshot;
import org.pangrova.materialization.api.port.MaterializationEvent;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;
import org.pangrova.materialization.api.port.PublicationResult;
import org.pangrova.materialization.api.port.PublishCommand;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;
import org.pangrova.connector.api.materialization.CommitEvidence;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.PostgresCommitWireFault;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Exercises the JDBC authority against the actual canonical migration chain.
 *
 * <p>Each test migrates its isolated database, including the fixed
 * {@code materialization} schema and its auxiliary authority tables.</p>
 */
class JdbcMaterializationRepositoryTest extends ContainerTestBase {

    private static final long CONTROL_EPOCH = 7L;
    private static final byte[] MANIFEST = manifestBytes();
    private static final String MANIFEST_HASH = "01".repeat(32);

    /**
     * The kernels tables are fully qualified by the migrations, so they are
     * shared by every test in this container. Tenant-scoped reads are isolated
     * by construction; the scheduler claim is global by design and needs a
     * clean due set per test.
     */
    @BeforeEach
    void clearSharedKernelState() throws SQLException {
        try (Connection connection = SharedPostgres.isolatedDataSource().getConnection();
             Statement statement = connection.createStatement()) {
            try (var probe = statement.executeQuery(
                    "SELECT to_regclass('materialization.objects')")) {
                if (!probe.next() || probe.getString(1) == null) {
                    return;
                }
            }
            statement.execute("TRUNCATE materialization.events, materialization.commands, "
                    + "materialization.gc_ledger, materialization.reader_pins, "
                    + "materialization.source_pins, materialization.commit_evidence, "
                    + "materialization.generations, materialization.attempts, "
                    + "materialization.dependencies, materialization.schedules, "
                    + "materialization.definition_revisions, materialization.objects, "
                    + "materialization.registry_epochs CASCADE");
        }
    }

    @ParameterizedTest
    @MethodSource("transactionFailures")
    void reservesCommitsAndPublishesExactlyOnceWithIdempotentReplay(
            Throwable failure, SQLException rollbackFailure) throws Exception {
        exercisePublicationLifecycle(MigratedPostgres.create(), failure, rollbackFailure);
    }

    @Test
    void concurrentSameCommandReturnsTheOriginalPublicationWithoutASecondWrite() throws Exception {
        verifyConcurrentExactPublicationReplay(MigratedPostgres.create());
    }

    static void verifyConcurrentExactPublicationReplay(DataSource dataSource) throws Exception {
        var fixture = committedPublication(dataSource);
        var repository = fixture.repository();
        var publish = fixture.command();
        var audit = fixture.audit();
        var header = fixture.header();
        var definition = fixture.definition();
        var now = fixture.audit().occurredAt();
        var attempt = publish.attempt();
        var object = publish.object();
        var evidence = publish.evidence();
        var results = publishAgainstSameLockedHead(dataSource, publish, audit);
        assertThat(results).extracting(PublicationResult::newlyPublished).containsExactlyInAnyOrder(true, false);
        assertThat(results).allSatisfy(result -> {
            assertThat(result.generation().id()).isEqualTo(publish.generation().id());
            assertThat(result.generation().producingAttempt()).isEqualTo(attempt.id());
            assertThat(result.generation().evidence()).contains(evidence);
        });
        assertThat(repository.findObject(object).orElseThrow().revision()).isEqualTo(header.revision() + 1);
        assertThat(repository.findGenerations(object)).hasSize(1);
        requireExactReplayIdentity(repository, publish, audit, header, definition, now);
    }

    @Test
    void expiryWhilePublicationWaitsRollsBackTheWholeMutation() throws Exception {
        verifyPostLockFence(MigratedPostgres.create());
    }

    static void verifyPostLockFence(DataSource dataSource) throws Exception {
        var fixture = committedPublication(dataSource);
        var command = fixture.command();
        var repository = fixture.repository();
        var caller = Executors.newScheduledThreadPool(2);
        try (var blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            int blockerPid = lockPublicationRegistry(blocker, command.object().tenant());
            shortenFixtureAnchor(dataSource, command.fence().executionAnchor());
            var pending = caller.submit(() -> catchThrowable(() -> repository.publish(command, fixture.audit())));
            try {
                awaitFenceCondition(caller, () -> publicationWaiting(dataSource, blockerPid), 4);
                assertThat(anchorExpired(dataSource, command.fence().executionAnchor())).isFalse();
                awaitFenceCondition(caller, () -> anchorExpired(dataSource, command.fence().executionAnchor()), 10);
                assertThat(anchorExpired(dataSource, command.fence().executionAnchor())).isTrue();
                assertThat(pending.isDone()).isFalse();
            } finally {
                blocker.commit();
            }
            assertThat(pending.get(10, TimeUnit.SECONDS)).isInstanceOfSatisfying(MaterializationException.class,
                    failure -> assertThat(failure.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_FENCE_REJECTED));
            assertThat(repository.findObject(command.object())).contains(fixture.header());
            assertThat(repository.findGeneration(command.generation().id())).hasValueSatisfying(generation ->
                    assertThat(generation.state()).isEqualTo(GenerationState.COMMITTED));
            assertThat(repository.findAttemptCommand(command.object().tenant(), command.attempt().commandId())
                    .orElseThrow().publication()).isEmpty();
        } finally {
            caller.shutdownNow();
            assertThat(caller.awaitTermination(15, TimeUnit.SECONDS)).isTrue();
        }
        // A new legitimate recovery owner can adopt the unchanged committed candidate.
        long nextEpoch = CONTROL_EPOCH + 1;
        var authority = seedCoordinatorAuthority(dataSource, nextEpoch, "coordinator-2", "incarnation-2", 12);
        var recoveryFence = new ExecutionFence(authority.anchor(), nextEpoch, Instant.now().plusSeconds(60));
        var recovery = new PublishCommand(command.object(), command.generation(), command.attempt(),
                command.evidence(), recoveryFence);
        var audit = publicationAudit(recovery, fixture.audit().occurredAt());
        assertThat(repository.publish(recovery, audit).newlyPublished()).isTrue();
        assertThat(repository.publish(command, fixture.audit()).newlyPublished()).isFalse();
        assertOriginalPublication(fixture);
    }

    private static int lockPublicationRegistry(Connection blocker, TenantId tenant) throws SQLException {
        int blockerPid;
        try (var statement = blocker.createStatement(); var rows = statement.executeQuery("SELECT pg_backend_pid()")) {
            assertThat(rows.next()).isTrue();
            blockerPid = rows.getInt(1);
        }
        try (var statement = blocker.prepareStatement(
                "SELECT epoch FROM materialization.registry_epochs WHERE tenant_id=? FOR UPDATE")) {
            statement.setString(1, tenant.value());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
            }
        }
        return blockerPid;
    }

    private static void shortenFixtureAnchor(DataSource dataSource, String anchor) throws SQLException {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "UPDATE execution_anchor SET expires_at=clock_timestamp()+interval '5 seconds' WHERE execution_id=?")) {
            statement.setString(1, anchor);
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
    }

    private static void awaitFenceCondition(ScheduledExecutorService executor,
            java.util.concurrent.Callable<Boolean> condition, long timeoutSeconds) throws Exception {
        var ready = new CompletableFuture<Void>();
        var poll = executor.scheduleWithFixedDelay(() -> {
            try {
                if (condition.call()) ready.complete(null);
            } catch (Exception failure) {
                ready.completeExceptionally(failure);
            }
        }, 0, 20, TimeUnit.MILLISECONDS);
        try {
            ready.get(timeoutSeconds, TimeUnit.SECONDS);
        } finally {
            poll.cancel(false);
        }
    }

    private static boolean publicationWaiting(DataSource dataSource, int blockerPid) throws SQLException {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
                    AND ?=ANY(pg_blocking_pids(pid)) AND query LIKE 'SELECT epoch FROM materialization.registry_epochs%')
                """)) {
            statement.setInt(1, blockerPid);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getBoolean(1);
            }
        }
    }

    private static boolean anchorExpired(DataSource dataSource, String anchor) throws SQLException {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT expires_at<=clock_timestamp() FROM execution_anchor WHERE execution_id=?")) {
            statement.setString(1, anchor);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getBoolean(1);
            }
        }
    }

    @Test
    void acknowledgesTheExactPublicationWhenPostgresLosesTheCommitReply() throws Exception {
        verifyLostPublicationReply((PGSimpleDataSource) MigratedPostgres.create());
    }

    static void verifyLostPublicationReply(PGSimpleDataSource dataSource) throws Exception {
        var fixture = committedPublication(dataSource);
        var command = fixture.command();
        try (var wire = new PostgresCommitWireFault(dataSource.getServerNames()[0], dataSource.getPortNumbers()[0])) {
            var relayed = new PGSimpleDataSource();
            relayed.setURL(dataSource.getURL());
            relayed.setServerNames(new String[]{java.net.InetAddress.getLoopbackAddress().getHostAddress()});
            relayed.setPortNumbers(new int[]{wire.port()});
            relayed.setUser(dataSource.getUser());
            relayed.setPassword(dataSource.getPassword());
            relayed.setCurrentSchema(dataSource.getCurrentSchema());
            relayed.setSslMode("disable");
            relayed.setGssEncMode("disable");
            wire.armCommitResponseLoss();
            var caller = Executors.newSingleThreadExecutor();
            try {
                var pending = caller.submit(() -> new JdbcMaterializationRepository(relayed)
                        .publish(command, fixture.audit()));
                try {
                    assertThat(wire.awaitActualCommit()).isTrue();
                    assertOriginalPublication(fixture);
                } finally {
                    wire.allowReconciliation();
                }
                var recovered = pending.get(10, TimeUnit.SECONDS);
                assertThat(recovered.newlyPublished()).isFalse();
                assertThat(recovered.generation().id()).isEqualTo(command.generation().id());
                assertThat(recovered.generation().evidence()).contains(command.evidence());
                assertOriginalPublication(fixture);
            } finally {
                caller.shutdownNow();
            }
        }
    }

    @Test
    void rolledBackPublicationDoesNotRecoverAnUnrelatedOwnersReceipt() throws Exception {
        verifyRejectedPublicationReply(MigratedPostgres.create(), true);
    }

    @Test
    void rolledBackPublicationWithNoReceiptRetainsTheOriginalConnectionFailure() throws Exception {
        verifyRejectedPublicationReply(MigratedPostgres.create(), false);
    }

    static void verifyRejectedPublicationReply(DataSource dataSource, boolean successorPublished) throws Exception {
        var fixture = committedPublication(dataSource);
        var command = fixture.command();
        var failure = new SQLException("lost connection before commit", "08006");
        var failingSource = failBeforeCommit(dataSource, failure, () -> {
            if (!successorPublished) return;
            long nextEpoch = CONTROL_EPOCH + 1;
            var authority = seedCoordinatorAuthority(dataSource, nextEpoch, "coordinator-2", "incarnation-2", 12);
            var successorFence = new ExecutionFence(
                    authority.anchor(), nextEpoch, fixture.audit().occurredAt().plusSeconds(60));
            var successor = new PublishCommand(command.object(), command.generation(), command.attempt(),
                    command.evidence(), successorFence);
            var audit = publicationAudit(successor, fixture.audit().occurredAt());
            assertThat(fixture.repository().publish(successor, audit).newlyPublished()).isTrue();
        });
        assertThatThrownBy(() -> new JdbcMaterializationRepository(failingSource).publish(command, fixture.audit()))
                .isInstanceOf(MaterializationException.class).hasCause(failure);
        if (successorPublished) {
            // Matching command, generation, evidence and timestamp do not identify the failed invocation.
            assertOriginalPublication(fixture);
        } else {
            assertThat(fixture.repository().findObject(command.object())).contains(fixture.header());
            assertThat(fixture.repository().findGeneration(command.generation().id()))
                    .hasValueSatisfying(generation -> assertThat(generation.state()).isEqualTo(GenerationState.COMMITTED));
            assertThat(fixture.repository().findAttemptCommand(command.object().tenant(), command.attempt().commandId())
                    .orElseThrow().publication()).isEmpty();
        }
    }

    @FunctionalInterface
    private interface RollbackCallback {
        void run() throws SQLException;
    }

    private static DataSource failBeforeCommit(DataSource delegate, SQLException failure, RollbackCallback afterRollback) {
        var armed = new AtomicBoolean(true);
        return (DataSource) Proxy.newProxyInstance(JdbcMaterializationRepositoryTest.class.getClassLoader(),
                new Class<?>[]{DataSource.class}, (source, method, arguments) -> {
                    Object value = invokeJdbc(delegate, method, arguments);
                    if (!(value instanceof Connection connection)) return value;
                    return Proxy.newProxyInstance(JdbcMaterializationRepositoryTest.class.getClassLoader(),
                            new Class<?>[]{Connection.class}, (wrapper, operation, parameters) -> {
                                if (operation.getName().equals("commit") && armed.compareAndSet(true, false)) {
                                    connection.rollback();
                                    afterRollback.run();
                                    throw failure;
                                }
                                return invokeJdbc(connection, operation, parameters);
                            });
                });
    }

    private static Object invokeJdbc(Object target, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private static void assertOriginalPublication(CommittedPublication fixture) {
        var command = fixture.command();
        var repository = fixture.repository();
        assertThat(repository.findObject(command.object())).hasValueSatisfying(header -> {
            assertThat(header.revision()).isEqualTo(fixture.header().revision() + 1);
            assertThat(header.publishedGeneration()).contains(command.generation().id());
        });
        assertThat(repository.findGenerations(command.object())).singleElement().satisfies(generation -> {
            assertThat(generation.id()).isEqualTo(command.generation().id());
            assertThat(generation.evidence()).contains(command.evidence());
        });
        assertThat(repository.findAttemptCommand(command.object().tenant(), command.attempt().commandId())
                .orElseThrow().publication()).hasValueSatisfying(original -> {
                    assertThat(original.attempt()).isEqualTo(command.attempt().id());
                    assertThat(original.generation()).isEqualTo(command.generation().id());
                });
    }

    private record CommittedPublication(MaterializationRepository repository, PublishCommand command,
            MaterializationEvent audit, MaterializationObject header, DefinitionRevision definition) { }

    private static CommittedPublication committedPublication(DataSource dataSource) throws Exception {
        var repository = new JdbcMaterializationRepository(dataSource);
        var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var object = objectId(uniqueTenant());
        var principal = new Principal("user:alice");
        var source = new SourceRef("iceberg", "lake", "raw", "orders");
        var snapshot = new SourceSnapshotRef("iceberg", "snap-1", "b".repeat(64), "c".repeat(64), now, true);
        var vector = new SourceVector(Map.of(source, snapshot), 1);
        var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE,
                IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var definition = definition(object, source, principal, now);
        var schedule = Schedule.manual(object);
        var command = CommandId.random();
        repository.createObject(header, definition, schedule, command, definitionIntent(header, definition, schedule),
                event(MaterializationEventType.OBJECT_CREATED, object, principal, principal, now));
        var reserved = reserveRetentionAttempt(dataSource, repository, header, definition, vector,
                command, TriggerKind.CREATION, now);
        var attempt = reserved.attempt();
        repository.markAttemptBuilding(attempt.id(), now);
        var evidence = new CommitEvidence("iceberg", Sha256Digests.sha256Hex(attempt.id().value().toString()),
                MANIFEST_HASH, "iceberg-v3", now);
        seedCommittedJournal(dataSource, reserved.authority(), object.tenant().value(), principal,
                attempt.candidateTable(), evidence, now);
        repository.recordCommitEvidence(attempt.id(), evidence, now);
        var publish = new PublishCommand(object, reserved.generation(), attempt, evidence, attempt.fence());
        return new CommittedPublication(repository, publish, publicationAudit(publish, now), header, definition);
    }

    private static MaterializationEvent publicationAudit(PublishCommand publish, Instant now) {
        var attempt = publish.attempt();
        return new MaterializationEvent(UUID.randomUUID().toString(), MaterializationEventType.GENERATION_PUBLISHED,
                publish.object(), Optional.of(attempt.commandId()), Optional.of(attempt.id()),
                Optional.of(publish.generation().id()), Optional.empty(), attempt.requesting(), attempt.definer(), "", now);
    }

    private static void requireExactReplayIdentity(MaterializationRepository repository, PublishCommand original,
            MaterializationEvent audit, MaterializationObject header, DefinitionRevision definition, Instant now) {
        var attempt = original.attempt();
        var object = original.object();
        var command = attempt.commandId();
        var receipt = repository.findAttemptCommand(object.tenant(), command).orElseThrow();
        assertThat(receipt.publication()).hasValueSatisfying(result ->
                assertThat(result.generation()).isEqualTo(original.generation().id()));

        var anotherGeneration = Generation.candidate(GenerationId.random(), object, header.incarnation(),
                definition.revision(), attempt.id(), Optional.empty(), attempt.candidateTable(),
                RefreshKind.FULL, attempt.sourceVector(), now);
        assertThatThrownBy(() -> repository.publish(new PublishCommand(object, anotherGeneration, attempt,
                original.evidence(), attempt.fence()), audit)).isInstanceOf(MaterializationException.class)
                .hasMessageContaining("different reserved attempt");

        var other = RefreshAttempt.reserve(AttemptId.random(), command, header, definition, attempt.requesting(),
                new RefreshAttempt.AttemptScope(Optional.empty(), RefreshKind.FULL, attempt.sourceVector(),
                        TriggerKind.CREATION, attempt.fence(), candidateTable()), now);
        var otherGeneration = Generation.candidate(GenerationId.random(), object, header.incarnation(),
                definition.revision(), other.id(), Optional.empty(), other.candidateTable(), RefreshKind.FULL,
                other.sourceVector(), now);
        assertThatThrownBy(() -> repository.publish(new PublishCommand(object, otherGeneration, other,
                original.evidence(), other.fence()), audit)).isInstanceOf(MaterializationException.class);
        assertThat(repository.findAttemptCommand(object.tenant(), command)).contains(receipt);
        assertThat(repository.findGenerations(object)).singleElement().satisfies(generation -> {
            assertThat(generation.id()).isEqualTo(original.generation().id());
            assertThat(generation.evidence()).contains(original.evidence());
        });
    }

    private static List<PublicationResult> publishAgainstSameLockedHead(DataSource dataSource, PublishCommand publish,
            MaterializationEvent audit) throws Exception {
        var peers = Executors.newScheduledThreadPool(3);
        try (var lock = dataSource.getConnection()) {
            lock.setAutoCommit(false);
            int blocker;
            try (var statement = lock.createStatement();
                    var rows = statement.executeQuery("SELECT pg_backend_pid()")) {
                assertThat(rows.next()).isTrue();
                blocker = rows.getInt(1);
            }
            try (var statement = lock.prepareStatement(
                    "SELECT 1 FROM materialization.objects WHERE tenant_id=? AND object_name=? FOR UPDATE")) {
                statement.setString(1, publish.object().tenant().value());
                statement.setString(2, publish.object().name().toString());
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                }
            }
            var first = peers.submit(() -> new JdbcMaterializationRepository(dataSource).publish(publish, audit));
            var second = peers.submit(() -> new JdbcMaterializationRepository(dataSource).publish(publish, audit));
            awaitPublicationWaiters(dataSource, peers, blocker);
            lock.commit();
            return List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
        } finally {
            peers.shutdownNow();
            assertThat(peers.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void awaitPublicationWaiters(DataSource dataSource, ScheduledExecutorService executor, int blocker)
            throws Exception {
        var ready = new CompletableFuture<Void>();
        var poll = executor.scheduleWithFixedDelay(() -> {
            try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                    WITH RECURSIVE waiters(pid) AS (
                      VALUES (?::integer)
                      UNION
                      SELECT activity.pid FROM pg_stat_activity activity JOIN waiters
                        ON waiters.pid=ANY(pg_blocking_pids(activity.pid))
                      WHERE activity.datname=current_database()
                        AND activity.query LIKE '%FROM materialization.objects WHERE tenant_id=%FOR UPDATE%'
                    )
                    SELECT count(*) FROM waiters
                    """)) {
                statement.setInt(1, blocker);
                try (var rows = statement.executeQuery()) {
                    if (rows.next() && rows.getInt(1) == 3) ready.complete(null);
                }
            } catch (SQLException failure) {
                ready.completeExceptionally(failure);
            }
        }, 0, 20, TimeUnit.MILLISECONDS);
        try {
            ready.get(10, TimeUnit.SECONDS);
        } finally {
            poll.cancel(false);
        }
    }

    @Test
    void explicitPauseFencesOldClaimSettlementAcrossRepositories() throws Exception {
        var dataSource = MigratedPostgres.create();
        var repository = new JdbcMaterializationRepository(dataSource);
        var peer = new JdbcMaterializationRepository(dataSource);
        var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var object = objectId(uniqueTenant());
        var principal = new Principal("user:alice");
        var source = new SourceRef("iceberg", "lake", "raw", "orders");
        var snapshot = new SourceSnapshotRef("iceberg", "snap-1", "b".repeat(64), "c".repeat(64), now, true);
        var vector = new SourceVector(Map.of(source, snapshot), 1);
        var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE,
                IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var definition = definition(object, source, principal, now);
        var schedule = Schedule.scheduled(object, new TargetLag(Duration.ofMinutes(5)), now);
        var command = CommandId.random();
        repository.createObject(header, definition, schedule, command, definitionIntent(header, definition, schedule),
                event(MaterializationEventType.OBJECT_CREATED, object, principal, principal, now));
        var first = reserveRetentionAttempt(dataSource, repository, header, definition, vector,
                command, TriggerKind.CREATION, now);
        publishRetentionAttempt(dataSource, repository, first, now);
        var original = repository.claimDueSchedule("scheduler-1", Duration.ofMinutes(1)).orElseThrow();

        peer.controlSchedule(new SchedulingPauseCommand(object, header.incarnation(),
                SchedulePauseAction.SUSPEND, principal, CommandId.random()));

        var paused = peer.findSchedule(object).orElseThrow();
        assertThat(paused.state()).isEqualTo(ScheduleState.SUSPENDED);
        assertThat(paused.lease()).isEmpty();
        assertThat(repository.settleScheduleClaim(original, new ScheduleSettlement.Success())).isFalse();
        assertThat(repository.settleScheduleClaim(original,
                new ScheduleSettlement.Failure(Duration.ofSeconds(10), 3))).isFalse();
        assertThat(repository.settleScheduleClaim(original,
                new ScheduleSettlement.Deferred(Duration.ofSeconds(10)))).isFalse();
        assertThat(peer.findSchedule(object)).contains(paused);

        peer.controlSchedule(new SchedulingPauseCommand(object, header.incarnation(),
                SchedulePauseAction.RESUME, principal, CommandId.random()));
        var current = peer.claimDueSchedule("scheduler-2", Duration.ofMinutes(1)).orElseThrow();
        assertThat(repository.settleScheduleClaim(current,
                new ScheduleSettlement.Deferred(Duration.ofSeconds(10)))).isTrue();
        assertThat(peer.findSchedule(object)).get().satisfies(stored -> {
            assertThat(stored.version()).isEqualTo(current.schedule().version() + 1);
            assertThat(stored.lease()).isEmpty();
            assertThat(stored.consecutiveFailures()).isZero();
        });
    }

    @Test
    void independentDueSchedulesCanClaimAndPublishConcurrently() throws Exception {
        verifyParallelDueClaims(MigratedPostgres.create());
    }

    static void verifyParallelDueClaims(DataSource dataSource) throws Exception {
        var repository = new JdbcMaterializationRepository(dataSource);
        var now = Instant.now().minusSeconds(10).truncatedTo(ChronoUnit.MICROS);
        var principal = new Principal("role:analytics");
        var source = new SourceRef("iceberg", "lake", "raw", "events");
        var objects = new java.util.HashMap<MaterializationId, DefinitionRevision>();
        for (int i = 0; i < 3; i++) {
            var object = objectId(uniqueTenant());
            var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE,
                    IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
            var definition = definition(object, source, principal, now);
            var lag = new TargetLag(Duration.ofSeconds(2));
            var schedule = Schedule.scheduled(object, lag, now.plus(lag.value()));
            var command = CommandId.random();
            repository.createObject(header, definition, schedule, command,
                    definitionIntent(header, definition, schedule),
                    event(MaterializationEventType.OBJECT_CREATED, object, principal, principal, now));
            var first = reserveRetentionAttempt(dataSource, repository, header, definition,
                    scheduledVector(source, now, 1), command, TriggerKind.CREATION, now);
            publishRetentionAttempt(dataSource, repository, first, now.plusSeconds(1));
            objects.put(object, definition);
        }
        var pool = java.util.concurrent.Executors.newFixedThreadPool(3);
        var start = new java.util.concurrent.CountDownLatch(1);
        try {
            var claims = new java.util.ArrayList<java.util.concurrent.Future<ScheduleClaim>>();
            for (int i = 0; i < 3; i++) {
                int slot = i;
                claims.add(pool.submit(() -> {
                    assertThat(start.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                    return new JdbcMaterializationRepository(dataSource)
                            .claimDueSchedule("parallel-" + slot, Duration.ofMinutes(1)).orElseThrow();
                }));
            }
            start.countDown();
            var accepted = new java.util.ArrayList<ScheduleClaim>();
            for (var claim : claims) accepted.add(claim.get(5, java.util.concurrent.TimeUnit.SECONDS));
            assertThat(accepted).extracting(ScheduleClaim::object)
                    .containsExactlyInAnyOrderElementsOf(objects.keySet());
            assertThat(repository.claimDueSchedule("other", Duration.ofMinutes(1))).isEmpty();
            // Publish one exact claim while the other independent schedules are still leased.
            var completed = accepted.get(0);
            var current = repository.findObject(completed.object()).orElseThrow();
            var next = reserveRetentionAttempt(dataSource, repository, current, objects.get(completed.object()),
                    scheduledVector(source, now.plusSeconds(3), 2), completed.commandId(), TriggerKind.SCHEDULED,
                    now.plusSeconds(3), Optional.of(completed));
            publishRetentionAttempt(dataSource, repository, next, Instant.now().truncatedTo(ChronoUnit.MICROS));
            assertThat(repository.settleScheduleClaim(completed, new ScheduleSettlement.Success())).isTrue();
            assertThat(repository.findSchedule(completed.object()).orElseThrow().lease()).isEmpty();
            for (var waiting : accepted.subList(1, accepted.size())) {
                assertThat(repository.findSchedule(waiting.object())).contains(waiting.schedule());
                assertThat(repository.settleScheduleClaim(waiting,
                        new ScheduleSettlement.Deferred(Duration.ofMinutes(1)))).isTrue();
            }
        } finally {
            pool.shutdown();
            assertThat(pool.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void successiveScheduledPublicationsKeepTheOriginalCadenceAcrossRepositories() throws Exception {
        verifySuccessiveScheduledPublications(MigratedPostgres.create());
    }

    static void verifySuccessiveScheduledPublications(DataSource dataSource) throws Exception {
        var repository = new JdbcMaterializationRepository(dataSource);
        // Model ordinary completed callbacks whose publication instants precede the current scheduler tick.
        // This makes the two due windows deterministic without waiting for wall-clock intervals.
        var now = Instant.now().minusSeconds(10).truncatedTo(ChronoUnit.MICROS);
        var object = objectId(uniqueTenant());
        var principal = new Principal("user:alice");
        var source = new SourceRef("iceberg", "lake", "raw", "orders");
        var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE,
                IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var definition = definition(object, source, principal, now);
        var lag = new TargetLag(Duration.ofSeconds(2));
        var schedule = Schedule.scheduled(object, lag, now.plus(lag.value()));
        var command = CommandId.random();
        repository.createObject(header, definition, schedule, command, definitionIntent(header, definition, schedule),
                event(MaterializationEventType.OBJECT_CREATED, object, principal, principal, now));
        var first = reserveRetentionAttempt(dataSource, repository, header, definition, scheduledVector(source, now, 1),
                command, TriggerKind.CREATION, now);
        publishRetentionAttempt(dataSource, repository, first, now.plusSeconds(1));
        Instant expectedDue = schedule.nextDueAt().orElseThrow();
        for (int window = 1; window <= 2; window++) {
            // New repository instances model successive scheduler and completion callbacks on independent callers.
            repository = new JdbcMaterializationRepository(dataSource);
            var current = repository.findObject(object).orElseThrow();
            var claim = repository.claimDueSchedule("scheduler-" + window, Duration.ofMinutes(1)).orElseThrow();
            assertThat(claim.schedule().nextDueAt()).contains(expectedDue);
            assertThat(new JdbcMaterializationRepository(dataSource).findSchedule(object)).contains(claim.schedule());
            var publicationAt = now.plusSeconds(3L * window);
            var vector = scheduledVector(source, publicationAt, window + 1);
            var next = reserveRetentionAttempt(dataSource, repository, current, definition, vector,
                    claim.commandId(), TriggerKind.SCHEDULED, publicationAt, Optional.of(claim));
            var previous = current.publishedGeneration().orElseThrow();
            publishRetentionAttempt(dataSource, repository, next, publicationAt);

            var completion = new JdbcMaterializationRepository(dataSource);
            assertThat(completion.settleScheduleClaim(claim, new ScheduleSettlement.Success())).isTrue();
            var stored = completion.findSchedule(object).orElseThrow();
            assertThat(stored.lease()).isEmpty();
            assertThat(stored.state()).isEqualTo(ScheduleState.ACTIVE);
            assertThat(stored.lastSuccessAt()).contains(publicationAt);
            expectedDue = lag.deadlineFrom(publicationAt);
            assertThat(stored.nextDueAt()).contains(expectedDue);
            assertThat(stored.consecutiveFailures()).isZero();
            assertThat(completion.findPublishedGeneration(object)).get().satisfies(published -> {
                assertThat(published.id()).isEqualTo(next.generation().id());
                assertThat(published.sourceVector()).isEqualTo(vector);
                assertThat(published.publishedAt()).contains(publicationAt);
            });
            assertThat(completion.findGeneration(previous)).get()
                    .satisfies(retired -> assertThat(retired.state()).isEqualTo(GenerationState.RETIRED));
            var receipt = completion.findAttemptCommand(object.tenant(), claim.commandId()).orElseThrow();
            assertThat(receipt.publication()).get()
                    .satisfies(publication -> assertThat(publication.generation()).isEqualTo(next.generation().id()));
        }
    }

    @Test
    void independentDueSchedulesReturnThePersistedRowsBeforePublication() throws Exception {
        verifyIndependentScheduledClaims(MigratedPostgres.create());
    }

    static void verifyIndependentScheduledClaims(DataSource dataSource) throws Exception {
        var repository = new JdbcMaterializationRepository(dataSource);
        var principal = new Principal("user:alice");
        var source = new SourceRef("iceberg", "lake", "raw", "orders");
        var lag = new TargetLag(Duration.ofMinutes(1));
        Instant start = Instant.now().minusSeconds(120).truncatedTo(ChronoUnit.MICROS);
        var objects = new ArrayList<MaterializationId>();
        var definitions = new ArrayList<DefinitionRevision>();
        for (int i = 0; i < 4; i++) {
            Instant created = start.plusSeconds(i);
            var object = objectId(uniqueTenant());
            var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE,
                    IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), created);
            var definition = definition(object, source, principal, created);
            var schedule = Schedule.scheduled(object, lag, lag.deadlineFrom(created));
            var command = CommandId.random();
            repository.createObject(header, definition, schedule, command, definitionIntent(header, definition, schedule),
                    event(MaterializationEventType.OBJECT_CREATED, object, principal, principal, created));
            var initial = reserveRetentionAttempt(dataSource, repository, header, definition,
                    scheduledVector(source, created, 1), command, TriggerKind.CREATION, created);
            publishRetentionAttempt(dataSource, repository, initial, created.plusSeconds(1));
            objects.add(object);
            definitions.add(definition);
        }
        var claims = new ArrayList<ScheduleClaim>();
        for (int i = 0; i < objects.size(); i++) {
            var peer = new JdbcMaterializationRepository(dataSource);
            var prior = peer.findSchedule(objects.get(i)).orElseThrow();
            // Include a sub-microsecond duration so the claim is compared to actually stored timestamps,
            // not a Java-only provisional lease.
            var claim = peer.claimDueSchedule("scheduler-" + i, Duration.ofMinutes(1).plusNanos(123)).orElseThrow();
            assertThat(claim.object()).isEqualTo(objects.get(i));
            assertThat(claim.schedule().version()).isEqualTo(prior.version() + 1);
            assertThat(claim.schedule().nextDueAt()).isEqualTo(prior.nextDueAt());
            assertThat(repository.findSchedule(claim.object())).contains(claim.schedule());
            claims.add(claim);
        }
        for (int i = 0; i < claims.size(); i++) {
            var claim = claims.get(i);
            var peer = new JdbcMaterializationRepository(dataSource);
            var header = peer.findObject(claim.object()).orElseThrow();
            var publishedAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
            var vector = scheduledVector(source, publishedAt, 2);
            var next = reserveRetentionAttempt(dataSource, peer, header, definitions.get(i), vector,
                    claim.commandId(), TriggerKind.SCHEDULED, publishedAt, Optional.of(claim));
            publishRetentionAttempt(dataSource, peer, next, publishedAt);
            assertThat(peer.settleScheduleClaim(claim, new ScheduleSettlement.Success())).isTrue();
            var saved = repository.findSchedule(claim.object()).orElseThrow();
            assertThat(saved.lease()).isEmpty();
            assertThat(saved.version()).isEqualTo(claim.schedule().version() + 1);
            assertThat(saved.lastSuccessAt()).contains(publishedAt);
            assertThat(saved.nextDueAt()).contains(lag.deadlineFrom(publishedAt));
            assertThat(repository.findPublishedGeneration(claim.object())).get()
                    .satisfies(generation -> assertThat(generation.sourceVector()).isEqualTo(vector));
        }
    }

    @Test
    void upstreamGenerationPublishedDuringLeaseTriggersAnotherScheduledRefresh() throws Exception {
        verifyDependencyPublicationDuringLease(MigratedPostgres.create());
    }

    static void verifyDependencyPublicationDuringLease(DataSource dataSource) throws Exception {
        var repository = new JdbcMaterializationRepository(dataSource);
        var peer = new JdbcMaterializationRepository(dataSource);
        var tenant = new TenantId(uniqueTenant());
        var upstream = new MaterializationId(tenant, QualifiedName.parse("analytics.upstream"));
        var downstream = new MaterializationId(tenant, QualifiedName.parse("analytics.downstream"));
        var principal = new Principal("user:alice");
        var source = new SourceRef("iceberg", "lake", "raw", "orders");
        var now = Instant.now().minusSeconds(30).truncatedTo(ChronoUnit.MICROS);
        var upstreamHeader = MaterializationObject.creating(upstream, MaterializationKind.DYNAMIC_TABLE,
                IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var upstreamDefinition = definition(upstream, source, principal, now);
        var manual = Schedule.manual(upstream);
        var createUpstream = CommandId.random();
        repository.createObject(upstreamHeader, upstreamDefinition, manual, createUpstream,
                definitionIntent(upstreamHeader, upstreamDefinition, manual),
                event(MaterializationEventType.OBJECT_CREATED, upstream, principal, principal, now));
        var firstUpstream = reserveRetentionAttempt(dataSource, repository, upstreamHeader, upstreamDefinition,
                scheduledVector(source, now, 1), createUpstream, TriggerKind.CREATION, now);
        var currentUpstream = publishRetentionAttempt(dataSource, repository, firstUpstream, now.plusSeconds(1));

        var firstPhysical = generationSource(firstUpstream);
        var firstVector = scheduledVector(firstPhysical, now, 1);
        var downstreamHeader = MaterializationObject.creating(downstream, MaterializationKind.MATERIALIZED_VIEW,
                IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var downstreamDefinition = new DefinitionRevision(downstream, 1, "SELECT order_id FROM " + upstream.name(),
                new DefinitionFingerprint("SELECT order_id FROM " + upstream.name(), "d".repeat(64)),
                new OutputSchema(List.of(new ColumnDefinition("order_id", "BIGINT", false, 0))),
                Set.of(firstPhysical), Set.of(new Dependency(upstream, downstream, 1,
                        org.pangrova.materialization.api.enums.DependencyKind.DIRECT)),
                new PolicySnapshot(Map.of(firstPhysical, "c".repeat(64))),
                SecurityMode.DEFINER, principal, Map.of(), now);
        var lag = new TargetLag(Duration.ofMinutes(5));
        var due = Schedule.scheduled(downstream, lag, now.plusSeconds(2));
        var createDownstream = CommandId.random();
        repository.createObject(downstreamHeader, downstreamDefinition, due, createDownstream,
                definitionIntent(downstreamHeader, downstreamDefinition, due),
                event(MaterializationEventType.OBJECT_CREATED, downstream, principal, principal, now));
        var initial = reserveRetentionAttempt(dataSource, repository, downstreamHeader, downstreamDefinition,
                firstVector, createDownstream, TriggerKind.CREATION, now);
        var currentDownstream = publishRetentionAttempt(dataSource, repository, initial, now.plusSeconds(2));

        var firstClaim = repository.claimDueSchedule("scheduler-first", Duration.ofMinutes(1)).orElseThrow();
        assertThat(firstClaim.object()).isEqualTo(downstream);
        var oldRead = reserveRetentionAttempt(dataSource, repository, currentDownstream, downstreamDefinition,
                firstVector, firstClaim.commandId(), TriggerKind.SCHEDULED, now.plusSeconds(3),
                Optional.of(firstClaim));

        var secondUpstream = reserveRetentionAttempt(dataSource, peer, currentUpstream, upstreamDefinition,
                scheduledVector(source, now, 2), CommandId.random(), TriggerKind.MANUAL, now.plusSeconds(4));
        publishRetentionAttempt(dataSource, peer, secondUpstream, now.plusSeconds(5));
        assertThat(peer.findSchedule(downstream)).contains(firstClaim.schedule());

        var stalePublication = now.plusSeconds(6);
        var staleHead = publishRetentionAttempt(dataSource, repository, oldRead, stalePublication);
        assertThat(repository.settleScheduleClaim(firstClaim, new ScheduleSettlement.Success())).isTrue();
        var pending = peer.findSchedule(downstream).orElseThrow();
        assertThat(pending.version()).isEqualTo(firstClaim.schedule().version() + 1);
        assertThat(pending.lease()).isEmpty();
        assertThat(pending.lastSuccessAt()).contains(stalePublication);
        assertThat(pending.nextDueAt().orElseThrow()).isBefore(stalePublication.plus(lag.value()));

        var followup = peer.claimDueSchedule("scheduler-followup", Duration.ofMinutes(1)).orElseThrow();
        assertThat(followup.object()).isEqualTo(downstream);
        assertThat(followup.commandId()).isNotEqualTo(firstClaim.commandId());
        var newRead = reserveRetentionAttempt(dataSource, peer, staleHead, downstreamDefinition,
                scheduledVector(generationSource(secondUpstream), now, 2),
                followup.commandId(), TriggerKind.SCHEDULED, now.plusSeconds(7), Optional.of(followup));
        var latestPublication = now.plusSeconds(8);
        publishRetentionAttempt(dataSource, peer, newRead, latestPublication);
        assertThat(peer.settleScheduleClaim(followup, new ScheduleSettlement.Success())).isTrue();
        var settled = repository.findSchedule(downstream).orElseThrow();
        assertThat(settled.lastSuccessAt()).contains(latestPublication);
        assertThat(settled.nextDueAt()).contains(latestPublication.plus(lag.value()));
        assertThat(repository.claimDueSchedule("scheduler-idle", Duration.ofMinutes(1))).isEmpty();
    }

    private static SourceRef generationSource(RetentionAttempt attempt) {
        var table = attempt.generation().physicalTable();
        return new SourceRef("iceberg", table.catalog(), table.schema(), table.table());
    }

    private static SourceVector scheduledVector(SourceRef source, Instant now, int number) {
        return new SourceVector(Map.of(source,
                new SourceSnapshotRef("iceberg", "snap-" + number, "b".repeat(64), "c".repeat(64), now, true)), number);
    }

    @Test
    void expiredQueryPinBlocksGenerationGcUntilPhysicalReleaseAcrossTakeover() throws Exception {
        var source = MigratedPostgres.create();
        verifySuccessiveScheduledPublications(source);
        var reader = new JdbcMaterializationRepository(source);
        var gc = new JdbcMaterializationRepository(source);
        var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var retired = gc.findCollectableGenerations(now, now, 10).get(0);
        // The candidate and pending decision predate the reader, so a fresh scan alone cannot protect it.
        var pending = gc.beginGcDecision(retired, GcLedgerEntry.pending(retired.id(), "reader race", now))
                .orElseThrow();
        var actor = new Principal("system:materialization-gc");
        var collected = new MaterializationEvent(UUID.randomUUID().toString(), MaterializationEventType.GC_COLLECTED,
                retired.object(), Optional.empty(), Optional.of(retired.producingAttempt()), Optional.of(retired.id()),
                Optional.empty(), actor, actor, "reader race", now);
        String query = "generation-reader-" + UUID.randomUUID();
        insertQueryAnchor(source, query);
        var pinned = new ReaderPin(retired.id(), ReaderId.query(new QueryId(query)), "reader",
                now.minusSeconds(2), now.minusSeconds(3));
        reader.pinActiveQueryReader(pinned);

        // Even a one-row expiry page must advance past the older, still anchored pin.
        var orphan = ReaderId.query(new QueryId("unanchored-" + UUID.randomUUID()));
        reader.pinReader(new ReaderPin(retired.id(), orphan, "reader", now.minusSeconds(1), now.minusSeconds(2)));
        assertThat(gc.purgeExpiredReaderPins(now, 1)).isOne();
        assertGenerationProtected(gc, retired, pending, collected, pinned, now);
        expireAnchor(source, query);
        assertGenerationProtected(gc, retired, pending, collected, pinned, now);
        takeOverQueryAnchor(source, query);
        assertThatThrownBy(() -> reader.pinActiveQueryReader(pinned)).isInstanceOf(MaterializationException.class);
        assertGenerationProtected(gc, retired, pending, collected, pinned, now);

        try (var connection = source.getConnection(); var drain = connection.prepareStatement("""
                UPDATE execution_anchor SET recovery_drain_state=2
                WHERE execution_id=? AND owner_id='successor' AND owner_incarnation='next-boot'
                    AND recovery_drain_state=1
                """)) {
            drain.setString(1, query);
            assertThat(drain.executeUpdate()).isOne();
        }
        // Even a drained predecessor does not release this pin until terminal cleanup consumes it.
        assertGenerationProtected(gc, retired, pending, collected, pinned, now);
        reader.releaseReaderPins(pinned.reader());
        assertThat(gc.findReaderPins(retired.id())).isEmpty();
        assertThat(gc.scanGenerationGcPage(now, now, 10).candidates()).extracting(Generation::id)
                .contains(retired.id());
        var dropped = new AtomicBoolean();
        assertThat(gc.collectGeneration(retired, pending, collected,
                () -> assertThat(dropped.compareAndSet(false, true)).isTrue())).isTrue();
        assertThat(dropped.get()).isTrue();
        assertThat(gc.findGeneration(retired.id()).orElseThrow().state()).isEqualTo(GenerationState.COLLECTED);
    }

    private static void assertGenerationProtected(MaterializationRepository gc, Generation retired,
            GcLedgerEntry pending, MaterializationEvent collected, ReaderPin pinned, Instant now) {
        assertThat(gc.purgeExpiredReaderPins(now, 1)).isZero();
        assertThat(gc.findReaderPins(retired.id())).containsExactly(pinned);
        assertThat(gc.scanGenerationGcPage(now, now, 10).candidates()).extracting(Generation::id)
                .doesNotContain(retired.id());
        assertThat(gc.collectGeneration(retired, pending, collected, () -> {
            throw new AssertionError("Generation drop reached an anchored reader");
        })).isFalse();
    }

    @Test
    void ordinaryCrashLeftoversAndExpiredRefreshReadersAreNotReleaseEvidence() throws Exception {
        exerciseConservativeRetention(MigratedPostgres.create());
    }

    static void exerciseConservativeRetention(DataSource dataSource) throws Exception {
        var repository = new JdbcMaterializationRepository(dataSource);
        var peer = new JdbcMaterializationRepository(dataSource);
        var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var object = objectId(uniqueTenant());
        var principal = new Principal("user:alice");
        var source = new SourceRef("iceberg", "lake", "raw", "orders");
        var snapshot = new SourceSnapshotRef("iceberg", "snap-1", "b".repeat(64), "c".repeat(64), now, true);
        var vector = new SourceVector(Map.of(source, snapshot), 1);
        var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE,
                IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var definition = definition(object, source, principal, now);
        var schedule = Schedule.scheduled(object, new TargetLag(Duration.ofMinutes(5)), now);
        var command = CommandId.random();
        repository.createObject(header, definition, schedule, command, definitionIntent(header, definition, schedule),
                event(MaterializationEventType.OBJECT_CREATED, object, principal, principal, now));
        var first = reserveRetentionAttempt(dataSource, repository, header, definition, vector,
                command, TriggerKind.CREATION, now);
        var head = publishRetentionAttempt(dataSource, repository, first, now);
        var second = reserveRetentionAttempt(dataSource, peer, head, definition, vector, CommandId.random(),
                TriggerKind.MANUAL, now.plusSeconds(1));
        head = publishRetentionAttempt(dataSource, peer, second, now.plusSeconds(1));
        var retired = repository.findGeneration(first.generation().id()).orElseThrow();
        assertThat(retired.state()).isEqualTo(GenerationState.RETIRED);

        var uncertain = reserveRetentionAttempt(dataSource, repository, head, definition, vector,
                CommandId.random(), TriggerKind.MANUAL, now.plusSeconds(2));
        var building = uncertain.attempt().markBuilding(now.plusSeconds(3));
        repository.markAttemptBuilding(building.id(), building.updatedAt());
        var quarantined = building.quarantine("uncertain execution", now.plusSeconds(4));
        repository.settleAttempt(building, quarantined, uncertain.generation().quarantine(),
                event(MaterializationEventType.ATTEMPT_QUARANTINED, object, principal, principal, now.plusSeconds(4)));
        var future = now.plusSeconds(120);
        assertThat(peer.findReclaimableSourcePins(future, future, 100)).isEmpty();
        repository.settleAttempt(quarantined, quarantined.abandon("output not established", now.plusSeconds(5)),
                uncertain.generation().quarantine(),
                event(MaterializationEventType.ATTEMPT_RECONCILED, object, principal, principal, now.plusSeconds(5)));
        assertThat(peer.findReclaimableSourcePins(future, future, 100)).isEmpty();
        for (var attempt : List.of(first.attempt().id(), second.attempt().id(), uncertain.attempt().id())) {
            try (var connection = dataSource.getConnection(); var query = connection.prepareStatement(
                    "SELECT state FROM materialization.source_pins WHERE attempt_id=?")) {
                query.setObject(1, attempt.value());
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo("ACQUIRED");
                    assertThat(rows.next()).isFalse();
                }
            }
        }

        var refreshReader = ReaderId.refreshAttempt(uncertain.attempt().id());
        var queryReader = ReaderId.query(new QueryId(uncertain.attempt().id().value().toString()));
        var expiredRefresh = new ReaderPin(retired.id(), refreshReader, "original-refresh",
                now.minusSeconds(1), now.minusSeconds(2));
        var expiredQuery = new ReaderPin(retired.id(), queryReader, "query", now.minusSeconds(1), now.minusSeconds(2));
        repository.pinReader(expiredRefresh);
        peer.pinReader(expiredQuery);
        assertThat(peer.purgeExpiredReaderPins(future, 1024)).isOne();
        assertThat(repository.findReaderPins(retired.id())).containsExactly(expiredRefresh);
        assertThat(peer.findCollectableGenerations(future, future, 100)).extracting(Generation::id)
                .doesNotContain(retired.id());
        var entry = GcLedgerEntry.pending(retired.id(), "stale collection observation", now);
        repository.recordGcDecision(entry);
        assertThat(peer.collectGeneration(retired, entry,
                event(MaterializationEventType.GC_COLLECTED, object, principal, principal, now), () -> {
                    throw new AssertionError("refresh reader was not explicitly released");
                })).isFalse();
        assertThat(repository.findGeneration(retired.id()).orElseThrow().state()).isEqualTo(GenerationState.RETIRED);
        // Explicit fixture release proves the reader predicate, without invoking physical collection.
        repository.releaseReaderPins(refreshReader);
        assertThat(peer.findReaderPins(retired.id())).isEmpty();
        assertThat(peer.findCollectableGenerations(future, future, 100)).extracting(Generation::id)
                .contains(retired.id());
    }

    private static RetentionAttempt reserveRetentionAttempt(DataSource dataSource, MaterializationRepository repository,
            MaterializationObject header, DefinitionRevision definition, SourceVector vector, CommandId command,
            TriggerKind trigger, Instant now) throws SQLException {
        return reserveRetentionAttempt(dataSource, repository, header, definition, vector, command, trigger, now,
                Optional.empty());
    }

    private static RetentionAttempt reserveRetentionAttempt(DataSource dataSource, MaterializationRepository repository,
            MaterializationObject header, DefinitionRevision definition, SourceVector vector, CommandId command,
            TriggerKind trigger, Instant now, Optional<ScheduleClaim> claim) throws SQLException {
        var authority = seedCoordinatorAuthority(dataSource);
        var fence = new ExecutionFence(authority.anchor(), CONTROL_EPOCH, now.plusSeconds(600));
        var candidate = candidateTable();
        var attemptId = AttemptId.random();
        var generationId = GenerationId.random();
        var attempt = RefreshAttempt.reserve(attemptId, command, header, definition, header.definer(),
                new RefreshAttempt.AttemptScope(Optional.empty(), RefreshKind.FULL, vector, trigger, fence, candidate), now);
        var generation = Generation.candidate(generationId, header.id(), header.incarnation(), definition.revision(),
                attemptId, Optional.empty(), candidate, RefreshKind.FULL, vector, now);
        var capability = new MaterializationWriteCapability(header.id(), header.incarnation(), definition.revision(),
                attemptId, candidate, generationId, vector.canonicalHash(), header.definer(), CONTROL_EPOCH,
                now, now.plusSeconds(600));
        var pins = vector.snapshots().entrySet().stream().map(entry -> SourcePin.acquired(attemptId,
                entry.getKey(), entry.getValue(), now.plusSeconds(10))).toList();
        repository.reserveAttempt(attempt, generation, pins, capability, attemptIntent(repository, attempt, claim),
                claim, reservationEvent(attempt, generation));
        return new RetentionAttempt(attempt, generation, authority);
    }

    private static MaterializationObject publishRetentionAttempt(DataSource dataSource,
            MaterializationRepository repository, RetentionAttempt fixture, Instant now) throws SQLException {
        var attempt = fixture.attempt();
        repository.markAttemptBuilding(attempt.id(), now);
        var evidence = new CommitEvidence("iceberg", Sha256Digests.sha256Hex(attempt.id().value().toString()),
                MANIFEST_HASH, "iceberg-v3", now);
        seedCommittedJournal(dataSource, fixture.authority(), attempt.object().tenant().value(), attempt.requesting(),
                attempt.candidateTable(), evidence, now);
        repository.recordCommitEvidence(attempt.id(), evidence, now);
        return repository.publish(new PublishCommand(attempt.object(), fixture.generation(), attempt, evidence, attempt.fence()),
                event(MaterializationEventType.GENERATION_PUBLISHED, attempt.object(), attempt.requesting(),
                        attempt.definer(), now)).object();
    }

    private record RetentionAttempt(RefreshAttempt attempt, Generation generation, Authority authority) { }

    @Test
    void admitsTenantCommandOnlyOnceAcrossIndependentObjects() throws Exception {
        exerciseCommandCollision(MigratedPostgres.create());
    }

    static void exerciseCommandCollision(DataSource dataSource) throws Exception {
        String tenant = uniqueTenant();
        var first = objectId(tenant);
        var second = new MaterializationId(first.tenant(), QualifiedName.parse("analytics.other_orders"));
        var command = CommandId.random();
        var principal = new Principal("user:alice");
        var source = new SourceRef("iceberg", "lake", "raw", "orders");
        var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var start = new CountDownLatch(1);
        var results = List.of(first, second).stream().map(object -> CompletableFuture.supplyAsync(() -> {
            try {
                if (!start.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("concurrent admission did not start");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            }
            var repo = new JdbcMaterializationRepository(dataSource);
            var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE,
                    IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL,
                    Optional.empty(), now);
            var definition = definition(object, source, principal, now);
            var schedule = Schedule.scheduled(object, new TargetLag(Duration.ofMinutes(5)), now);
            return catchThrowable(() -> repo.createObject(header, definition, schedule, command,
                    definitionIntent(header, definition, schedule),
                    event(MaterializationEventType.OBJECT_CREATED, object, principal, principal, now)));
        })).toList();
        start.countDown();
        var firstResult = results.get(0).get(15, TimeUnit.SECONDS);
        var secondResult = results.get(1).get(15, TimeUnit.SECONDS);
        assertThat(java.util.Arrays.asList(firstResult, secondResult)).containsOnlyOnce((Throwable) null);
        assertThat(firstResult == null ? secondResult : firstResult).isInstanceOf(MaterializationException.class);
        var winner = firstResult == null ? first : second;
        var loser = firstResult == null ? second : first;
        var repo = new JdbcMaterializationRepository(dataSource);
        assertThat(repo.findAttemptCommand(first.tenant(), command)).get().satisfies(receipt -> {
            assertThat(receipt.object()).isEqualTo(winner);
            assertThat(receipt.publication()).isEmpty();
        });
        assertThat(repo.findObject(winner)).isPresent();
        assertThat(repo.findObject(loser)).isEmpty();
        assertThat(repo.findDefinition(loser, 1)).isEmpty();
        assertThat(repo.findSchedule(loser)).isEmpty();
    }

    private static void exercisePublicationLifecycle(
            DataSource dataSource, Throwable failure, SQLException rollbackFailure) throws Exception {
        MaterializationRepository repository = new JdbcMaterializationRepository(dataSource);
        MaterializationCatalog catalog = new JdbcMaterializationCatalog(dataSource);

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        String tenant = uniqueTenant();
        MaterializationId object = objectId(tenant);
        Principal requester = new Principal("user:alice");
        Principal definer = new Principal("role:analytics");
        IncarnationId incarnation = IncarnationId.random();
        SourceRef source = new SourceRef("iceberg", "lake", "raw", "orders");
        SourceSnapshotRef snapshot = new SourceSnapshotRef(
                "iceberg", "snap-1", "b".repeat(64), "c".repeat(64), now, true);
        SourceVector vector = new SourceVector(Map.of(source, snapshot), 1);

        MaterializationObject header = MaterializationObject.creating(object,
                MaterializationKind.DYNAMIC_TABLE, incarnation, definer, SecurityMode.DEFINER,
                RefreshMode.FULL, Optional.empty(), now);
        DefinitionRevision definition = definition(object, source, definer, now);
        Schedule schedule = Schedule.scheduled(object, new TargetLag(Duration.ofMinutes(5)),
                now.minusSeconds(1));
        CommandId creationCommand = CommandId.random();
        repository.createObject(header, definition, schedule, creationCommand,
                definitionIntent(header, definition, schedule),
                event(MaterializationEventType.OBJECT_CREATED, object, requester, definer, now));

        assertThat(repository.findObject(object)).get()
                .satisfies(found -> {
                    assertThat(found.state()).isEqualTo(ObjectState.CREATING);
                    assertThat(found.revision()).isZero();
                    assertThat(found.incarnation()).isEqualTo(incarnation);
                });
        assertThat(catalog.findPublished(object)).isEmpty();
        long epochAfterCreate = catalog.registryEpoch(new TenantId(tenant));
        assertThat(epochAfterCreate).isPositive();
        var beforePublication = catalog.snapshot(object.tenant(), OptionalLong.of(epochAfterCreate));
        assertThat(beforePublication.revision()).isEqualTo(epochAfterCreate);
        assertThat(beforePublication.find(object.name())).isEmpty();
        assertThat(catalog.snapshot(object.tenant(), OptionalLong.of(epochAfterCreate)))
                .isSameAs(beforePublication);
        assertThat(repository.findDefinition(object, 1)).get()
                .satisfies(found -> assertThat(found.fingerprint())
                        .isEqualTo(definition.fingerprint()));

        Authority authority = seedCoordinatorAuthority(dataSource);
        ExecutionFence fence = new ExecutionFence(
                authority.anchor(), CONTROL_EPOCH, now.plus(Duration.ofMinutes(10)));
        PhysicalTableRef candidateTable = candidateTable();
        AttemptId attemptId = AttemptId.random();
        GenerationId generationId = GenerationId.random();
        RefreshAttempt attempt = RefreshAttempt.reserve(attemptId, creationCommand, header, definition, requester,
                new RefreshAttempt.AttemptScope(Optional.empty(), RefreshKind.FULL,
                        vector, TriggerKind.CREATION, fence, candidateTable), now);
        Generation candidate = Generation.candidate(generationId, object, incarnation, 1,
                attemptId, Optional.empty(), candidateTable, RefreshKind.FULL, vector, now);
        MaterializationWriteCapability capability = new MaterializationWriteCapability(object,
                incarnation, 1, attemptId, candidateTable, generationId, vector.canonicalHash(),
                definer, CONTROL_EPOCH, now, now.plus(Duration.ofMinutes(10)));
        repository.reserveAttempt(attempt, candidate,
                List.of(SourcePin.acquired(attemptId, source, snapshot,
                        now.plus(Duration.ofMinutes(30)))),
                capability, attemptIntent(repository, attempt, Optional.empty()),
                Optional.empty(),
                reservationEvent(attempt, candidate));

        assertThat(repository.findWriteCapability(attemptId)).get()
                .satisfies(found -> {
                    assertThat(found.candidateTable().qualifiedName())
                            .isEqualTo(candidateTable.qualifiedName());
                    assertThat(found.sourceVectorHash()).isEqualTo(vector.canonicalHash());
                });
        assertThat(repository.findActiveAttempt(object)).get()
                .satisfies(found -> assertThat(found.id()).isEqualTo(attemptId));
        assertThat(repository.findGeneration(generationId)).get()
                .satisfies(found -> assertThat(found.state())
                        .isEqualTo(GenerationState.CANDIDATE));

        var commits = new JdbcNativeMaterializationCommits(dataSource);
        assertThat(commits.capture(authority.anchor())).isEmpty();
        var written = new CommitEvidence("iceberg", "d".repeat(64), MANIFEST_HASH, "iceberg-v3", now);
        seedCommittedJournal(dataSource, authority, tenant, requester, candidateTable, written, now);
        assertThat(commits.journalState(authority.anchor())).contains("COMMITTED");
        // The coordinator purges the redo journal after retiring the write; evidence must
        // already be captured durably at that point.
        purgeJournal(dataSource, authority.anchor());
        assertThat(commits.journalState(authority.anchor())).isEmpty();
        var persisted = commits.capture(authority.anchor()).orElseThrow();
        assertThat(persisted.belongsTo(attempt)).isTrue();
        var evidence = persisted.evidence("iceberg");
        assertThat(evidence.commitFingerprint()).isEqualTo(written.commitFingerprint());
        assertThat(evidence.manifestHash()).isEqualTo(written.manifestHash());
        assertThat(persisted.matches(evidence)).isTrue();
        repository.recordCommitEvidence(attemptId, evidence, now);

        assertThat(repository.findAttempt(attemptId)).get()
                .satisfies(found -> {
                    assertThat(found.evidence()).contains(evidence);
                    assertThat(found.state()).isEqualTo(
                            org.pangrova.materialization.api.enums.AttemptState.COMMITTED);
                });
        assertThat(repository.findGeneration(generationId)).get()
                .satisfies(found -> assertThat(found.state())
                        .isEqualTo(GenerationState.COMMITTED));

        // The creation command owns both admission and publication: publishing must
        // upgrade its admission receipt instead of replaying it.
        CommandId publishCommand = creationCommand;
        PublishCommand command = new PublishCommand(object, candidate, attempt, evidence, fence);
        Instant publishedAt = now.plusSeconds(1);
        PublicationResult published = repository.publish(command, event(
                MaterializationEventType.GENERATION_PUBLISHED, object, requester, definer,
                publishedAt));

        assertThat(published.newlyPublished()).isTrue();
        assertThat(published.object().state()).isEqualTo(ObjectState.ACTIVE);
        assertThat(published.object().publishedGeneration()).contains(generationId);
        assertThat(published.generation().state()).isEqualTo(GenerationState.PUBLISHED);

        MaterializationObject head = repository.findObject(object).orElseThrow();
        assertThat(head.revision()).isEqualTo(1);
        assertThat(head.publishedGeneration()).contains(generationId);
        assertThat(repository.findPublishedGeneration(object)).get()
                .satisfies(found -> {
                    assertThat(found.id()).isEqualTo(generationId);
                    assertThat(found.evidence()).contains(evidence);
                });
        assertThat(repository.findAttempt(attemptId)).get()
                .satisfies(found -> assertThat(found.state())
                        .isEqualTo(org.pangrova.materialization.api.enums.AttemptState.PUBLISHED));

        PublishedMaterialization projection = catalog.findPublished(object).orElseThrow();
        assertThat(projection.generation()).isEqualTo(generationId);
        assertThat(projection.state()).isEqualTo(ObjectState.ACTIVE);
        assertThat(projection.physicalTable().qualifiedName())
                .isEqualTo(candidateTable.qualifiedName());
        assertThat(projection.refreshKind()).isEqualTo(RefreshKind.FULL);
        assertThat(projection.sources()).containsExactly(source);
        assertThat(catalog.listPublished(new TenantId(tenant))).containsExactly(projection);
        long publishedRevision = catalog.registryEpoch(object.tenant());
        assertThat(publishedRevision).isGreaterThan(epochAfterCreate);
        var otherCoordinator = new JdbcMaterializationCatalog(dataSource);
        var afterPublication = otherCoordinator.snapshot(object.tenant(), OptionalLong.of(publishedRevision));
        assertThat(afterPublication.revision()).isEqualTo(publishedRevision);
        assertThat(afterPublication.find(object.name())).contains(projection);
        assertThat(otherCoordinator.snapshot(object.tenant(), OptionalLong.of(publishedRevision)))
                .isSameAs(afterPublication);
        assertThat(catalog.snapshot(object.tenant(), OptionalLong.of(publishedRevision))
                .find(object.name())).contains(projection);
        assertThat(beforePublication.find(object.name())).isEmpty();
        assertThat(otherCoordinator.snapshot(new TenantId(uniqueTenant()), OptionalLong.empty()).revision()).isZero();

        CommandRecord receipt = repository.findCommand(new TenantId(tenant), publishCommand)
                .orElseThrow();
        assertThat(receipt.resultReference()).contains(generationId.value().toString());

        PublicationResult replayed = repository.publish(command, event(
                MaterializationEventType.GENERATION_PUBLISHED, object, requester, definer,
                publishedAt.plusSeconds(1)));
        assertThat(replayed.newlyPublished()).isFalse();
        assertThat(replayed.object().revision()).isEqualTo(1);
        assertThat(replayed.generation().id()).isEqualTo(generationId);
        assertReaderPinFailure(dataSource, repository, generationId, now, failure, rollbackFailure);
        assertReaderNamespacesIsolated(repository, generationId, now);
        assertSqlReaderCannotPinAfterTakeover(dataSource, repository, generationId, now);
        assertThat(repository.findObject(object).orElseThrow().revision()).isEqualTo(1);

        assertThat(repository.findAttemptCommand(object.tenant(), creationCommand).orElseThrow().publication())
                .get().satisfies(result -> {
                    assertThat(result.attempt()).isEqualTo(attemptId);
                    assertThat(result.generation()).isEqualTo(generationId);
                });

        Schedule claimed = repository.claimDueSchedule("scheduler-1", Duration.ofMinutes(1)).orElseThrow().schedule();
        assertThat(claimed.object()).isEqualTo(object);
        assertThat(claimed.lease()).get()
                .satisfies(lease -> assertThat(lease.owner()).isEqualTo("scheduler-1"));
        assertThat(repository.findSchedule(object)).get()
                .satisfies(found -> assertThat(found.version()).isEqualTo(1));

        head = assertPublishedDefinitionSurvivesRedefinition(repository, catalog, otherCoordinator,
                head, definition, projection, afterPublication, publishedAt.plusSeconds(3));

        assertSuspendedPublication(repository, catalog, otherCoordinator, head, projection,
                afterPublication, requester, publishedAt.plusSeconds(4));
    }

    private static void assertSuspendedPublication(MaterializationRepository repository,
            MaterializationCatalog catalog, MaterializationCatalog otherCoordinator, MaterializationObject head,
            PublishedMaterialization projection, MaterializationPublicationSnapshot afterPublication,
            Principal requester, Instant suspendedAt) {
        var object = head.id();
        var definer = head.definer();
        long publishedRevision = afterPublication.revision();
        repository.updateObject(head.transitionTo(ObjectState.SUSPENDED, head.revision(), suspendedAt),
                head.revision(), CommandId.random(), event(
                        MaterializationEventType.OBJECT_ALTERED, object, requester, definer, suspendedAt));
        long suspendedRevision = otherCoordinator.registryEpoch(object.tenant());
        assertThat(suspendedRevision).isGreaterThan(publishedRevision);
        var suspended = catalog.findPublished(object).orElseThrow();
        assertThat(suspended.state()).isEqualTo(ObjectState.SUSPENDED);
        assertThat(suspended.generation()).isEqualTo(projection.generation());
        assertThat(suspended.definitionRevision()).isEqualTo(projection.definitionRevision());
        assertThat(suspended.definitionSql()).isEqualTo(projection.definitionSql());
        assertThat(suspended.physicalTable()).isEqualTo(projection.physicalTable());
        assertThat(suspended.sourceVector()).isEqualTo(projection.sourceVector());
        assertThat(suspended.publishedAt()).isEqualTo(projection.publishedAt());
        assertThat(catalog.listPublished(object.tenant())).containsExactly(suspended);
        assertThat(catalog.snapshot(object.tenant(), OptionalLong.of(suspendedRevision)).find(object.name()))
                .contains(suspended);
        assertThat(otherCoordinator.snapshot(object.tenant(), OptionalLong.of(suspendedRevision)).find(object.name()))
                .contains(suspended);
        assertThat(afterPublication.find(object.name())).contains(projection);
        var suspendedHeader = repository.findObject(object).orElseThrow();
        var resumedAt = suspendedAt.plusSeconds(1);
        repository.updateObject(suspendedHeader.transitionTo(ObjectState.ACTIVE, suspendedHeader.revision(), resumedAt),
                suspendedHeader.revision(), CommandId.random(), event(
                        MaterializationEventType.OBJECT_ALTERED, object, requester, definer, resumedAt));
        long resumedRevision = catalog.registryEpoch(object.tenant());
        assertThat(resumedRevision).isGreaterThan(suspendedRevision);
        assertThat(otherCoordinator.snapshot(object.tenant(), OptionalLong.of(resumedRevision)).find(object.name()))
                .contains(projection);
    }

    private static MaterializationObject assertPublishedDefinitionSurvivesRedefinition(
            MaterializationRepository repository, MaterializationCatalog catalog,
            MaterializationCatalog otherCoordinator, MaterializationObject head, DefinitionRevision definition,
            PublishedMaterialization projection, MaterializationPublicationSnapshot afterPublication,
            Instant redefinedAt) {
        var object = head.id();
        var sql = definition.sql() + " WHERE total IS NOT NULL";
        var replacement = new DefinitionRevision(object, 2, sql, new DefinitionFingerprint(sql, "d".repeat(64)),
                definition.outputSchema(), definition.sources(), Set.of(), definition.policySnapshot(),
                definition.securityMode(), definition.definer(), definition.sessionProperties(), redefinedAt);
        var redefined = head.withDefinitionRevision(2, head.revision(), redefinedAt);
        repository.replaceDefinition(replacement, redefined, head.revision(), CommandId.random(), new DefinitionChange.Redefine(),
                event(MaterializationEventType.OBJECT_ALTERED, object, definition.definer(),
                        definition.definer(), redefinedAt));
        assertThat(repository.findObject(object).orElseThrow().definitionRevision()).isEqualTo(2);
        assertThat(repository.findDefinition(object, 2).orElseThrow().sql()).isEqualTo(sql);
        long redefinedRevision = catalog.registryEpoch(object.tenant());
        assertThat(redefinedRevision).isGreaterThan(afterPublication.revision());
        // The head describes the next definition; until refresh publishes it, readers see the old generation.
        assertThat(catalog.findPublished(object)).contains(projection);
        assertThat(catalog.listPublished(object.tenant())).containsExactly(projection);
        assertThat(catalog.snapshot(object.tenant(), OptionalLong.of(redefinedRevision)).find(object.name()))
                .contains(projection);
        assertThat(otherCoordinator.snapshot(object.tenant(), OptionalLong.of(redefinedRevision)).find(object.name()))
                .contains(projection);
        assertThat(afterPublication.find(object.name())).contains(projection);
        return redefined;
    }

    @ParameterizedTest
    @MethodSource("transactionFailures")
    void failedCreationLeavesNoPartialObject(Throwable failure, SQLException rollbackFailure) throws Exception {
        DataSource dataSource = MigratedPostgres.create();
        var repository = new JdbcMaterializationRepository(dataSource);
        var failingRepository = new JdbcMaterializationRepository(JdbcMutationFault.afterMutation(
                dataSource, "INSERT INTO materialization.objects ", failure, rollbackFailure));
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        MaterializationId object = objectId(uniqueTenant());
        Principal definer = new Principal("role:analytics");
        SourceRef source = new SourceRef("iceberg", "lake", "raw", "orders");
        MaterializationObject header = MaterializationObject.creating(object,
                MaterializationKind.DYNAMIC_TABLE, IncarnationId.random(), definer, SecurityMode.DEFINER,
                RefreshMode.FULL, Optional.empty(), now);
        DefinitionRevision definition = definition(object, source, definer, now);
        Schedule schedule = Schedule.scheduled(object, new TargetLag(Duration.ofMinutes(5)), now);
        Throwable caught = catchThrowable(() -> failingRepository.createObject(header, definition, schedule,
                CommandId.random(), definitionIntent(header, definition, schedule),
                event(MaterializationEventType.OBJECT_CREATED,
                        object, new Principal("user:alice"), definer, now)));

        assertThat(repository.findObject(object)).isEmpty();
        assertTransactionFailure(caught, failure, rollbackFailure);
    }

    private static void assertSqlReaderCannotPinAfterTakeover(DataSource dataSource,
            MaterializationRepository repository, GenerationId generation, Instant now) throws SQLException {
        String queryId = "pin-proof-" + java.util.UUID.randomUUID();
        var pin = new ReaderPin(generation, ReaderId.query(new QueryId(queryId)), "reader", now.plusSeconds(60), now);
        insertQueryAnchor(dataSource, queryId);
        repository.pinActiveQueryReader(pin);
        assertReaderPinCount(dataSource, pin, 1);
        takeOverQueryAnchor(dataSource, queryId);
        assertThat(catchThrowable(() -> repository.pinActiveQueryReader(pin))).isInstanceOf(
                MaterializationException.class);
        assertReaderPinCount(dataSource, pin, 1);
        repository.releaseReaderPin(generation, pin.reader());
        assertReaderPinCount(dataSource, pin, 0);
    }

    private static void insertQueryAnchor(DataSource dataSource, String queryId) throws SQLException {
        try (var connection = dataSource.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO execution_anchor (execution_id, owner_id, owner_incarnation, fencing_token,
                    acquired_at, expires_at)
                VALUES (?, 'prior', 'prior-boot', nextval('execution_anchor_token_seq'),
                    clock_timestamp(), clock_timestamp() + INTERVAL '1 minute')
                """)) {
            insert.setString(1, queryId);
            assertThat(insert.executeUpdate()).isOne();
        }
    }

    private static void takeOverQueryAnchor(DataSource dataSource, String queryId) throws SQLException {
        try (var connection = dataSource.getConnection(); var takeover = connection.prepareStatement("""
                UPDATE execution_anchor SET owner_id='successor', owner_incarnation='next-boot',
                    fencing_token=nextval('execution_anchor_token_seq'), recovery_drain_state=1,
                    acquired_at=clock_timestamp(), expires_at=clock_timestamp() + INTERVAL '1 minute',
                    version=version+1
                WHERE execution_id=?
                """)) {
            takeover.setString(1, queryId);
            assertThat(takeover.executeUpdate()).isOne();
        }
    }

    private static void assertReaderNamespacesIsolated(MaterializationRepository repository,
                                                      GenerationId generation, Instant now) {
        AttemptId attempt = AttemptId.random();
        var attemptReader = ReaderId.refreshAttempt(attempt);
        var queryReader = ReaderId.query(new QueryId(attempt.value().toString()));
        var queryPin = new ReaderPin(generation, queryReader, "query", now.plusSeconds(50), now);
        var attemptPin = new ReaderPin(generation, attemptReader, "refresh", now.plusSeconds(50), now);
        repository.pinReader(queryPin);
        repository.pinReader(attemptPin);
        repository.renewReaderPins(queryReader, now.plusSeconds(200), now.plusSeconds(10));
        assertThat(repository.findReaderPins(generation)).containsExactly(
                attemptPin, queryPin.renew(java.time.Duration.ofSeconds(190), now.plusSeconds(10)));
        repository.releaseReaderPins(attemptReader);
        assertThat(repository.findReaderPins(generation)).extracting(ReaderPin::reader).containsExactly(queryReader);
        repository.pinReader(attemptPin);
        repository.releaseReaderPin(generation, queryReader);
        assertThat(repository.findReaderPins(generation)).containsExactly(attemptPin);
        repository.pinReader(queryPin);
        repository.renewReaderPins(attemptReader, now.plusSeconds(200), now.plusSeconds(10));
        assertThat(repository.purgeExpiredReaderPins(now.plusSeconds(50), 1024)).isOne();
        assertThat(repository.findReaderPins(generation)).extracting(ReaderPin::reader)
                .containsExactly(attemptReader);
        repository.releaseReaderPins(queryReader);
        assertThat(repository.findReaderPins(generation)).hasSize(1);
        repository.releaseReaderPins(attemptReader);
        assertThat(repository.findReaderPins(generation)).isEmpty();
    }

    private static void assertReaderPinFailure(DataSource dataSource, MaterializationRepository repository,
            GenerationId generation, Instant now, Throwable failure, SQLException rollbackFailure) throws SQLException {
        var failingRepository = new JdbcMaterializationRepository(JdbcMutationFault.afterMutation(dataSource,
                "INSERT INTO materialization.reader_pins ", failure, rollbackFailure));
        ReaderPin pin = new ReaderPin(generation, ReaderId.query(new QueryId(java.util.UUID.randomUUID().toString())), "reader", now.plusSeconds(60), now);
        Throwable caught = catchThrowable(() -> failingRepository.pinReader(pin));
        assertReaderPinCount(dataSource, pin, 0);
        assertTransactionFailure(caught, failure, rollbackFailure);
        repository.pinReader(pin);
        assertReaderPinCount(dataSource, pin, 1);
        repository.releaseReaderPin(pin.generation(), pin.reader());
        assertReaderPinCount(dataSource, pin, 0);
        repository.renewReaderPins(pin.reader(), now.plusSeconds(360), now.plusSeconds(300));
        assertReaderPinCount(dataSource, pin, 0); // A late renewal must never recreate released pins.
        repository.releaseReaderPins(pin.reader());
        assertReaderPinCount(dataSource, pin, 0);
    }

    private static void assertReaderPinCount(DataSource dataSource, ReaderPin pin, int expected) throws SQLException {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT count(*) FROM materialization.reader_pins WHERE generation_id=? AND reader_kind=? AND reader_id=?")) {
            statement.setObject(1, pin.generation().value());
            statement.setString(2, pin.reader().kind().name());
            statement.setString(3, pin.reader().id());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isEqualTo(expected);
            }
        }
    }

    private static void assertTransactionFailure(Throwable caught, Throwable failure, SQLException rollbackFailure) {
        if (failure instanceof SQLException) {
            assertThat(caught).isInstanceOf(MaterializationException.class).hasCause(failure);
        } else {
            assertThat(caught).isSameAs(failure);
        }
        assertThat(failure.getSuppressed()).containsExactly(
                rollbackFailure == null ? new Throwable[0] : new Throwable[]{rollbackFailure});
    }

    private static Stream<Arguments> transactionFailures() {
        return Stream.of(false, true).flatMap(failRollback -> Stream.of(
                new SQLException("after mutation"), new IllegalStateException("after mutation"),
                new AssertionError("after mutation")).map(failure -> Arguments.of(failure,
                        failRollback ? new SQLException("rollback unavailable") : null)));
    }

    @Test
    void renamesEveryDurableSurfaceAndKeepsHistoricalReceipts() throws Exception {
        DataSource dataSource = MigratedPostgres.create();
        MaterializationRepository repository = new JdbcMaterializationRepository(dataSource);

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        String tenant = uniqueTenant();
        TenantId tenantId = new TenantId(tenant);
        MaterializationId upstream = new MaterializationId(tenantId,
                QualifiedName.parse("analytics.upstream_dt"));
        MaterializationId downstream = new MaterializationId(tenantId,
                QualifiedName.parse("analytics.downstream_mv"));
        MaterializationId renamed = new MaterializationId(tenantId,
                QualifiedName.parse("analytics.upstream_dt_v2"));
        Principal requester = new Principal("user:alice");
        Principal definer = new Principal("role:analytics");
        IncarnationId incarnation = IncarnationId.random();
        SourceRef source = new SourceRef("iceberg", "lake", "raw", "orders");

        CommandId creationCommand = CommandId.random();
        var initialHeader = MaterializationObject.creating(upstream, MaterializationKind.DYNAMIC_TABLE,
                incarnation, definer, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var initialDefinition = definition(upstream, source, definer, now);
        var initialSchedule = Schedule.manual(upstream);
        repository.createObject(initialHeader, initialDefinition, initialSchedule, creationCommand,
                definitionIntent(initialHeader, initialDefinition, initialSchedule),
                event(MaterializationEventType.OBJECT_CREATED, upstream, requester, definer, now));
        DefinitionRevision downstreamDefinition = new DefinitionRevision(downstream, 1,
                "SELECT * FROM " + upstream.name(),
                new DefinitionFingerprint("SELECT * FROM " + upstream.name(), "e".repeat(64)),
                new OutputSchema(List.of(
                        new ColumnDefinition("order_id", "BIGINT", false, 0))),
                Set.of(source),
                Set.of(new Dependency(upstream, downstream, 1,
                        org.pangrova.materialization.api.enums.DependencyKind.DIRECT)),
                new PolicySnapshot(Map.of(source, "f".repeat(64))),
                SecurityMode.DEFINER, definer, Map.of(), now);
        var downstreamHeader = MaterializationObject.creating(downstream, MaterializationKind.MATERIALIZED_VIEW,
                IncarnationId.random(), definer, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var downstreamSchedule = Schedule.manual(downstream);
        repository.createObject(downstreamHeader, downstreamDefinition, downstreamSchedule, CommandId.random(),
                definitionIntent(downstreamHeader, downstreamDefinition, downstreamSchedule),
                event(MaterializationEventType.OBJECT_CREATED, downstream, requester, definer, now));

        MaterializationObject header = repository.findObject(upstream).orElseThrow();
        MaterializationObject target = header.renamed(renamed, header.revision(),
                now.plusSeconds(1));
        CommandId renameCommand = CommandId.random();
        repository.renameObject(target, upstream, header.revision(), renameCommand,
                event(MaterializationEventType.OBJECT_ALTERED, renamed, requester, definer,
                        now.plusSeconds(1)));

        assertThat(repository.findObject(upstream)).isEmpty();
        assertThat(repository.findObject(renamed)).get()
                .satisfies(found -> {
                    assertThat(found.revision()).isEqualTo(1);
                    assertThat(found.incarnation()).isEqualTo(incarnation);
                    assertThat(found.definitionRevision()).isEqualTo(1);
                });
        assertThat(repository.findDefinition(renamed, 1)).isPresent();
        assertThat(repository.findSchedule(upstream)).isEmpty();
        assertThat(repository.findSchedule(renamed)).isPresent();
        assertThat(repository.findLiveDependents(renamed)).containsExactly(downstream);
        assertThat(repository.findCommand(tenantId, creationCommand)).get()
                .satisfies(receipt -> assertThat(receipt.resultReference())
                        .contains(upstream.name().toString()));
        assertThat(repository.findCommand(tenantId, renameCommand)).get()
                .satisfies(receipt -> assertThat(receipt.resultReference())
                        .contains(renamed.name().toString()));

        assertThatThrownBy(() -> repository.renameObject(header.renamed(renamed,
                        header.revision(), now.plusSeconds(2)), upstream, header.revision(),
                CommandId.random(), event(MaterializationEventType.OBJECT_ALTERED, renamed,
                        requester, definer, now.plusSeconds(2))))
                .isInstanceOf(MaterializationException.class);
    }

    @Test
    void boundedRecoveryScanSurvivesReopenAndDoesNotRevisitHeadFailuresForever() throws Exception {
        verifyBoundedRecoveryScan(MigratedPostgres.create());
    }

    static void verifyBoundedRecoveryScan(DataSource source) throws Exception {
        var repository = new JdbcMaterializationRepository(source);
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        Principal principal = new Principal("role:analytics");
        SourceRef reference = new SourceRef("iceberg", "lake", "raw", "events");
        var reserved = new java.util.ArrayList<RetentionAttempt>();
        for (int i = 0; i < 3; i++) {
            var object = objectId(uniqueTenant());
            var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE,
                    IncarnationId.random(), principal, SecurityMode.DEFINER, RefreshMode.FULL,
                    Optional.empty(), now);
            var definition = definition(object, reference, principal, now);
            var schedule = Schedule.manual(object);
            var command = CommandId.random();
            repository.createObject(header, definition, schedule, command,
                    definitionIntent(header, definition, schedule),
                    event(MaterializationEventType.OBJECT_CREATED, object, principal, principal, now));
            reserved.add(reserveRetentionAttempt(source, repository, header, definition,
                    scheduledVector(reference, now, 1), command, TriggerKind.CREATION, now));
        }
        reserved.sort(java.util.Comparator.comparing(row -> row.attempt().id().value().toString()));
        var live = reserved.get(0);
        var committed = reserved.get(1);
        var pending = reserved.get(2);
        var evidence = new CommitEvidence("iceberg",
                Sha256Digests.sha256Hex(committed.attempt().id().value().toString()), MANIFEST_HASH, "iceberg-v3", now);
        repository.markAttemptBuilding(committed.attempt().id(), now);
        seedCommittedJournal(source, committed.authority(), committed.attempt().object().tenant().value(),
                principal, committed.attempt().candidateTable(), evidence, now);
        repository.recordCommitEvidence(committed.attempt().id(), evidence, now);
        expireAnchor(source, committed.authority().anchor());
        repository.markAttemptBuilding(pending.attempt().id(), now);
        expireAnchor(source, pending.authority().anchor());

        Instant cutoff = now.minusSeconds(60);
        var first = repository.scanReconciliationPage(cutoff, 1);
        assertThat(first.visited()).isOne();
        assertThat(first.lastVisited()).contains(live.attempt().id());
        assertThat(first.upper()).contains(pending.attempt().id());
        assertThat(first.candidates()).isEmpty();
        assertThat(first.exhausted()).isFalse();
        var peer = new JdbcMaterializationRepository(source);
        assertThat(peer.scanReconciliationPage(cutoff, 1)).isEqualTo(first);
        assertThat(repository.completeReconciliationPage(first)).isTrue();
        assertThat(peer.completeReconciliationPage(first)).isFalse();

        var second = peer.scanReconciliationPage(cutoff, 1);
        assertThat(second.visited()).isOne();
        assertThat(second.candidates()).singleElement().satisfies(candidate -> {
            assertThat(candidate.id()).isEqualTo(committed.attempt().id());
            assertThat(candidate.evidence()).contains(evidence);
        });
        // A failed recovery leaves its original committed attempt unchanged but must not pin the cursor.
        assertThat(peer.completeReconciliationPage(second)).isTrue();
        var reopened = new JdbcMaterializationRepository(source);
        var third = reopened.scanReconciliationPage(cutoff, 1);
        assertThat(third.candidates()).extracting(RefreshAttempt::id).containsExactly(pending.attempt().id());
        assertThat(third.exhausted()).isTrue();
        assertThat(reopened.completeReconciliationPage(third)).isTrue();

        expireAnchor(source, live.authority().anchor());
        var next = new JdbcMaterializationRepository(source).scanReconciliationPage(cutoff, 3);
        assertThat(next.visited()).isEqualTo(3);
        assertThat(next.candidates()).extracting(RefreshAttempt::id).containsExactly(
                live.attempt().id(), committed.attempt().id(), pending.attempt().id());
        assertThat(next.exhausted()).isTrue();
        assertThat(reopened.completeReconciliationPage(next)).isTrue();
    }

    @Test
    void rejectsExpiredFenceAndConflictingEvidence() throws Exception {
        DataSource dataSource = MigratedPostgres.create();
        MaterializationRepository repository = new JdbcMaterializationRepository(dataSource);

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        String tenant = uniqueTenant();
        MaterializationId object = objectId(tenant);
        Principal requester = new Principal("user:bob");
        Principal definer = new Principal("role:analytics");
        IncarnationId incarnation = IncarnationId.random();
        SourceRef source = new SourceRef("paimon", "lake", "raw", "events");
        SourceSnapshotRef snapshot = new SourceSnapshotRef(
                "paimon", "snap-9", "b".repeat(64), "c".repeat(64), now, true);
        SourceVector vector = new SourceVector(Map.of(source, snapshot), 1);

        MaterializationObject header = MaterializationObject.creating(object,
                MaterializationKind.MATERIALIZED_VIEW, incarnation, definer, SecurityMode.DEFINER,
                RefreshMode.FULL, Optional.empty(), now);
        var initialDefinition = definition(object, source, definer, now);
        var initialSchedule = Schedule.manual(object);
        repository.createObject(header, initialDefinition, initialSchedule, CommandId.random(),
                definitionIntent(header, initialDefinition, initialSchedule),
                event(MaterializationEventType.OBJECT_CREATED, object, requester, definer, now));

        Authority authority = seedCoordinatorAuthority(dataSource);
        ExecutionFence fence = new ExecutionFence(
                authority.anchor(), CONTROL_EPOCH, now.plus(Duration.ofMinutes(10)));
        PhysicalTableRef candidateTable = candidateTable();
        AttemptId attemptId = AttemptId.random();
        GenerationId generationId = GenerationId.random();
        RefreshAttempt attempt = RefreshAttempt.reserve(attemptId, CommandId.random(), header,
                definition(object, source, definer, now), requester,
                new RefreshAttempt.AttemptScope(Optional.empty(), RefreshKind.FULL,
                        vector, TriggerKind.MANUAL, fence, candidateTable), now);
        Generation candidate = Generation.candidate(generationId, object, incarnation, 1,
                attemptId, Optional.empty(), candidateTable, RefreshKind.FULL, vector, now);
        MaterializationWriteCapability capability = new MaterializationWriteCapability(object,
                incarnation, 1, attemptId, candidateTable, generationId, vector.canonicalHash(),
                definer, CONTROL_EPOCH, now, now.plus(Duration.ofMinutes(10)));
        repository.reserveAttempt(attempt, candidate,
                List.of(SourcePin.acquired(attemptId, source, snapshot,
                        now.plus(Duration.ofMinutes(30)))),
                capability, attemptIntent(repository, attempt, Optional.empty()),
                Optional.empty(),
                reservationEvent(attempt, candidate));

        CommitEvidence evidence = new CommitEvidence("paimon", "e".repeat(64), MANIFEST_HASH,
                "paimon-v1", now);
        seedCommittedJournal(dataSource, authority, tenant, requester, candidateTable,
                evidence, now);
        repository.recordCommitEvidence(attemptId, evidence, now);

        assertThat(repository.scanReconciliationPage(now.plusSeconds(1), 64).candidates())
                .extracting(RefreshAttempt::id)
                .doesNotContain(attemptId);

        CommitEvidence conflicting = new CommitEvidence("paimon", "f".repeat(64), MANIFEST_HASH,
                "paimon-v1", now);
        assertThatThrownBy(() -> repository.recordCommitEvidence(attemptId, conflicting, now))
                .isInstanceOfSatisfying(MaterializationException.class,
                        failure -> assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_EVIDENCE_MISMATCH));

        expireAnchor(dataSource, authority.anchor());
        assertThat(repository.scanReconciliationPage(now.plusSeconds(1), 64).candidates())
                .filteredOn(reconciled -> reconciled.id().equals(attemptId))
                .singleElement().satisfies(reconciled ->
                        assertThat(reconciled.evidence()).contains(evidence));
        PublishCommand command = new PublishCommand(object, candidate, attempt, evidence, fence);
        assertThatThrownBy(() -> repository.publish(command, event(
                MaterializationEventType.GENERATION_PUBLISHED, object, requester, definer,
                now.plusSeconds(1))))
                .isInstanceOfSatisfying(MaterializationException.class,
                        failure -> assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_FENCE_REJECTED));

        MaterializationObject head = repository.findObject(object).orElseThrow();
        assertThat(head.revision()).isZero();
        assertThat(head.state()).isEqualTo(ObjectState.CREATING);
        assertThat(repository.findGeneration(generationId)).get()
                .satisfies(found -> assertThat(found.state())
                        .isEqualTo(GenerationState.COMMITTED));
    }

    @Test
    void projectsSystemSurfacesAndTriggersDependentsOnPublication() throws Exception {
        DataSource dataSource = MigratedPostgres.create();
        MaterializationRepository repository = new JdbcMaterializationRepository(dataSource);

        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        String tenant = uniqueTenant();
        TenantId tenantId = new TenantId(tenant);
        MaterializationId upstream = new MaterializationId(tenantId,
                QualifiedName.parse("analytics.upstream_dt"));
        MaterializationId downstream = new MaterializationId(tenantId,
                QualifiedName.parse("analytics.downstream_mv"));
        Principal requester = new Principal("user:alice");
        Principal definer = new Principal("role:analytics");
        IncarnationId incarnation = IncarnationId.random();
        SourceRef source = new SourceRef("iceberg", "lake", "raw", "orders");
        SourceSnapshotRef snapshot = new SourceSnapshotRef(
                "iceberg", "snap-1", "b".repeat(64), "c".repeat(64), now, true);
        SourceVector vector = new SourceVector(Map.of(source, snapshot), 1);

        MaterializationObject upstreamHeader = MaterializationObject.creating(upstream,
                MaterializationKind.DYNAMIC_TABLE, incarnation, definer,
                SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var upstreamDefinition = definition(upstream, source, definer, now);
        var upstreamSchedule = Schedule.scheduled(upstream, new TargetLag(Duration.ofMinutes(5)), now.minusSeconds(1));
        repository.createObject(upstreamHeader, upstreamDefinition, upstreamSchedule, CommandId.random(),
                definitionIntent(upstreamHeader, upstreamDefinition, upstreamSchedule),
                event(MaterializationEventType.OBJECT_CREATED, upstream, requester, definer, now));
        DefinitionRevision downstreamDefinition = new DefinitionRevision(downstream, 1,
                "SELECT * FROM " + upstream.name(),
                new DefinitionFingerprint("SELECT * FROM " + upstream.name(), "d".repeat(64)),
                new OutputSchema(List.of(
                        new ColumnDefinition("order_id", "BIGINT", false, 0))),
                Set.of(source),
                Set.of(new Dependency(upstream, downstream, 1,
                        org.pangrova.materialization.api.enums.DependencyKind.DIRECT)),
                new PolicySnapshot(Map.of(source, "c".repeat(64))),
                SecurityMode.DEFINER, definer, Map.of(), now);
        Instant downstreamDue = now.plus(Duration.ofHours(1));
        var downstreamHeader = MaterializationObject.creating(downstream, MaterializationKind.MATERIALIZED_VIEW,
                IncarnationId.random(), definer, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        var downstreamSchedule = Schedule.scheduled(downstream, new TargetLag(Duration.ofMinutes(1)), downstreamDue);
        repository.createObject(downstreamHeader, downstreamDefinition, downstreamSchedule, CommandId.random(),
                definitionIntent(downstreamHeader, downstreamDefinition, downstreamSchedule),
                event(MaterializationEventType.OBJECT_CREATED, downstream, requester, definer, now));

        assertThat(repository.listStatuses(tenantId))
                .extracting(status -> status.object().id().name().toString())
                .containsExactly("analytics.downstream_mv", "analytics.upstream_dt");
        assertThat(repository.findDependencies(tenantId, Optional.of(downstream)))
                .singleElement()
                .satisfies(edge -> {
                    assertThat(edge.upstream()).isEqualTo(upstream);
                    assertThat(edge.downstream()).isEqualTo(downstream);
                    assertThat(edge.downstreamDefinitionRevision()).isEqualTo(1);
                });

        Authority authority = seedCoordinatorAuthority(dataSource);
        ExecutionFence fence = new ExecutionFence(
                authority.anchor(), CONTROL_EPOCH, now.plus(Duration.ofMinutes(10)));
        PhysicalTableRef candidateTable = candidateTable();
        AttemptId attemptId = AttemptId.random();
        GenerationId generationId = GenerationId.random();
        RefreshAttempt attempt = RefreshAttempt.reserve(attemptId, CommandId.random(), upstreamHeader,
                definition(upstream, source, definer, now), requester,
                new RefreshAttempt.AttemptScope(Optional.empty(), RefreshKind.FULL,
                        vector, TriggerKind.MANUAL, fence, candidateTable), now);
        Generation candidate = Generation.candidate(generationId, upstream, incarnation, 1,
                attemptId, Optional.empty(), candidateTable, RefreshKind.FULL, vector,
                now);
        MaterializationWriteCapability capability = new MaterializationWriteCapability(upstream,
                incarnation, 1, attemptId, candidateTable, generationId, vector.canonicalHash(),
                definer, CONTROL_EPOCH, now, now.plus(Duration.ofMinutes(10)));
        repository.reserveAttempt(attempt, candidate,
                List.of(SourcePin.acquired(attemptId, source, snapshot,
                        now.plus(Duration.ofMinutes(30)))),
                capability, attemptIntent(repository, attempt, Optional.empty()),
                Optional.empty(),
                reservationEvent(attempt, candidate));
        CommitEvidence evidence = new CommitEvidence("iceberg", "a".repeat(64), MANIFEST_HASH,
                "iceberg-v3", now);
        seedCommittedJournal(dataSource, authority, tenant, requester, candidateTable, evidence,
                now);
        repository.recordCommitEvidence(attemptId, evidence, now);
        Instant publishedAt = now.plusSeconds(1);
        repository.publish(new PublishCommand(upstream, candidate, attempt, evidence, fence),
                event(MaterializationEventType.GENERATION_PUBLISHED, upstream, requester, definer,
                        publishedAt));

        assertThat(repository.findAttempts(tenantId, Optional.of(upstream), 10))
                .extracting(RefreshAttempt::id)
                .containsExactly(attemptId);
        assertThat(repository.findAttempts(tenantId, Optional.of(downstream), 10)).isEmpty();
        assertThat(repository.findSchedule(downstream)).get()
                .satisfies(schedule -> {
                    assertThat(schedule.nextDueAt()).contains(publishedAt);
                    assertThat(schedule.version()).isEqualTo(1);
                });

        repository.recordGcDecision(GcLedgerEntry.pending(
                generationId, "retired generation", publishedAt));
        assertThat(repository.findGcHistory(tenantId, Optional.of(upstream), 10))
                .singleElement()
                .satisfies(entry -> {
                    assertThat(entry.object()).isEqualTo(upstream);
                    assertThat(entry.generation()).isEqualTo(generationId);
                    assertThat(entry.state()).isEqualTo(GcState.PENDING);
                });
    }

    private static AttemptCommandIntent.Definition definitionIntent(MaterializationObject header,
            DefinitionRevision definition, Schedule schedule) {
        return new AttemptCommandIntent.Definition(MaterializationDefinitionOperation.CREATE,
                header.kind(), definition.binding().canonicalSql(), definition.definer(), definition.definerGroups(),
                definition.securityMode(), header.refreshMode(), header.incrementalStrategy(), schedule.targetLag(),
                definition.sessionProperties(), false);
    }

    private static AttemptCommandIntent attemptIntent(MaterializationRepository repository, RefreshAttempt attempt,
            Optional<org.pangrova.materialization.api.domain.ScheduleClaim> claim) {
        return repository.findAttemptCommand(attempt.object().tenant(), attempt.commandId())
                .flatMap(org.pangrova.materialization.api.port.AttemptCommandReceipt::intent)
                .orElseGet(() -> new AttemptCommandIntent.Refresh(attempt.trigger(),
                        claim.flatMap(value -> value.schedule().nextDueAt())));
    }

    private static DefinitionRevision definition(MaterializationId object, SourceRef source,
            Principal definer, Instant now) {
        return new DefinitionRevision(object, 1,
                "SELECT order_id, total FROM " + source.catalog() + "." + source.schema() + "."
                        + source.table(),
                new DefinitionFingerprint(
                        "SELECT order_id, total FROM " + source.catalog() + "." + source.schema()
                                + "." + source.table(),
                        "a".repeat(64)),
                new OutputSchema(List.of(
                        new ColumnDefinition("order_id", "BIGINT", false, 0),
                        new ColumnDefinition("total", "DECIMAL(18,2)", true, 1))),
                Set.of(source), Set.<Dependency>of(),
                new PolicySnapshot(Map.of(source, "c".repeat(64))),
                SecurityMode.DEFINER, definer, Map.of(), now);
    }

    private static MaterializationEvent reservationEvent(RefreshAttempt attempt, Generation candidate) {
        return new MaterializationEvent(UUID.randomUUID().toString(), MaterializationEventType.ATTEMPT_RESERVED,
                attempt.object(), Optional.of(attempt.commandId()), Optional.of(attempt.id()), Optional.of(candidate.id()),
                Optional.empty(), attempt.requesting(), attempt.definer(), "reserved", attempt.createdAt());
    }

    private static MaterializationEvent event(MaterializationEventType type,
            MaterializationId object, Principal requester, Principal effective, Instant now) {
        return new MaterializationEvent(UUID.randomUUID().toString(), type, object,
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                requester, effective, "", now);
    }

    private static MaterializationId objectId(String tenant) {
        return new MaterializationId(new TenantId(tenant),
                QualifiedName.parse("analytics.daily_orders"));
    }

    private static String uniqueTenant() {
        return "t_" + UUID.randomUUID().toString().replace("-", "");
    }

    private static PhysicalTableRef candidateTable() {
        return new PhysicalTableRef("lake", "__pangrova_materializations",
                "__pg_mat_" + UUID.randomUUID().toString().replace("-", ""));
    }

    private static Authority seedCoordinatorAuthority(DataSource dataSource) throws SQLException {
        return seedCoordinatorAuthority(dataSource, CONTROL_EPOCH, "coordinator-1", "incarnation-1", 11);
    }

    private static Authority seedCoordinatorAuthority(DataSource dataSource, long epoch, String coordinator,
            String incarnation, long token) throws SQLException {
        String anchor = "anchor-" + UUID.randomUUID();
        try (Connection connection = dataSource.getConnection()) {
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO distributed_lease (lease_key, holder_id, epoch, acquired_at, "
                            + "expires_at, version) VALUES ('coordinator_leader', ?, "
                            + "?, clock_timestamp(), clock_timestamp() + interval '1 hour', 1) "
                            + "ON CONFLICT (lease_key) DO UPDATE SET epoch=EXCLUDED.epoch, "
                            + "holder_id=EXCLUDED.holder_id, "
                            + "expires_at=EXCLUDED.expires_at")) {
                statement.setString(1, coordinator);
                statement.setLong(2, epoch);
                statement.executeUpdate();
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO execution_anchor (execution_id, owner_id, owner_incarnation, "
                            + "fencing_token, acquired_at, expires_at, version) VALUES "
                            + "(?, ?, ?, ?, clock_timestamp(), "
                            + "clock_timestamp() + interval '1 hour', 1)")) {
                statement.setString(1, anchor);
                statement.setString(2, coordinator);
                statement.setString(3, incarnation);
                statement.setLong(4, token);
                statement.executeUpdate();
            }
        }
        return new Authority(anchor);
    }

    private static void seedCommittedJournal(DataSource dataSource, Authority authority,
            String tenant, Principal principal, PhysicalTableRef candidate,
            CommitEvidence evidence, Instant committedAt) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "INSERT INTO write_commit_journal (query_id, catalog_name, table_name, state, "
                             + "timestamp_ms, idempotency_key, owner_id, owner_incarnation, "
                             + "execution_fencing_token, tenant_id, base_snapshot_id, "
                             + "write_output_binding, commit_fingerprint, published_version, "
                             + "manifest_sha256, principal, deferred_authorization_scope, "
                             + "write_mode) VALUES (?, ?, ?, 'COMMITTED', ?, ?, 'coordinator-1', "
                             + "'incarnation-1', 11, ?, -1, ?, ?, 1, ?, ?, ?, 'INSERT')")) {
            statement.setString(1, authority.anchor());
            statement.setString(2, candidate.catalog());
            statement.setString(3, candidate.schema() + "." + candidate.table());
            statement.setLong(4, committedAt.toEpochMilli());
            statement.setString(5, authority.anchor());
            statement.setString(6, tenant);
            statement.setBytes(7, ("binding:" + authority.anchor()).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            statement.setString(8, evidence.commitFingerprint());
            statement.setBytes(9, MANIFEST);
            statement.setString(10, principal.name());
            statement.setBytes(11, new byte[] {1});
            statement.executeUpdate();
        }
    }

    private static void purgeJournal(DataSource dataSource, String queryId) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "DELETE FROM write_commit_journal WHERE query_id=?")) {
            statement.setString(1, queryId);
            statement.executeUpdate();
        }
    }

    private static void expireAnchor(DataSource dataSource, String anchor) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "UPDATE execution_anchor SET expires_at=clock_timestamp() - interval '1 minute' "
                             + "WHERE execution_id=?")) {
            statement.setString(1, anchor);
            statement.executeUpdate();
        }
    }

    private static byte[] manifestBytes() {
        byte[] bytes = new byte[32];
        java.util.Arrays.fill(bytes, (byte) 1);
        return bytes;
    }

    private record Authority(String anchor) {}
}
