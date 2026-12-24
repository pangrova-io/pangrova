package org.pangrova.persistence.query.postgresql.state;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionRetirement;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.ManagedSourceReadSet;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual PostgreSQL issuance transaction and read-root evidence, with synthetic task receipts only. */
class JournalManagedSourceReadRootsTest {
    @Test
    void rootsCommitWithExactIssuanceAndSurviveJournalRetentionUntilActualDrainEvidence() throws Exception {
        exerciseLegacy(MigratedPostgres.create());
    }

    private static TaskIssuance seedIssuance(DataSource source) throws Exception {
        String inc = UUID.randomUUID().toString();
        String fingerprint = "a".repeat(64);
        String attempt = "b".repeat(64);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision) "
                    + "VALUES ('reads','CONNECTOR','lance','ACTIVE','{\"warehouse\":\"/tmp/reads\"}','" + inc + "',1)");
            statement.execute("INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,"
                    + "catalog_incarnation,catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,"
                    + "generation,base_revision,base_version,state,manifest_relative_path,published_version,schema_sha256,"
                    + "manifest_sha256,manifest_size,naming_scheme,row_count,payload,intent_owner_id,"
                    + "intent_owner_incarnation,intent_owner_token) VALUES ('" + fingerprint + "','publication','reads','"
                    + inc + "',1,'tenant','db','records','table-id','/tmp/reads/table.lance',1,1,0,'ACCEPTED',"
                    + "'_pangrova/prepared/" + fingerprint + ".manifest',1,decode(repeat('ab',32),'hex'),"
                    + "decode(repeat('cd',32),'hex'),1024,'V2',2,decode('01','hex'),'owner','process',1)");
            statement.execute("INSERT INTO execution_anchor(execution_id,owner_id,owner_incarnation,fencing_token,"
                    + "acquired_at,expires_at) VALUES ('query','coordinator','process',1,clock_timestamp(),"
                    + "clock_timestamp()+interval '10 minutes')");
        }
        var membership = new ManagedSourceReadSet.Membership("reads", inc, 1, "tenant", "table-id", 1,
                "/tmp/reads/table.lance", 1, fingerprint, 1, "_pangrova/prepared/" + fingerprint + ".manifest",
                "cd".repeat(32), "ab".repeat(32), 1024, "V2");
        return new TaskIssuance("worker", 8080, "process", 1, new byte[]{1}, null,
                new ManagedSourceReadSet(attempt, List.of(membership)));
    }

    static void exerciseLegacy(DataSource source) throws Exception {
        var issuance = seedIssuance(source);
        var membership = issuance.managedSourceReads().memberships().get(0);
        String attempt = issuance.managedSourceReads().attemptSha256();
        String receipt = "c".repeat(64);
        var event = event("task-1", issuance);
        var other = event("task-2", issuance);
        var retained = event("task-retained", issuance);
        try (var connection = source.getConnection()) {
            JournalTaskIssuanceSql.commit(connection, List.of(event, other, retained));
            JournalTaskIssuanceSql.commit(connection, List.of(event, other, retained));
        }
        assertThat(active(source)).isEqualTo(3);
        var changed = new ManagedSourceReadSet.Membership(membership.catalog(), membership.incarnation(),
                membership.revision(), membership.tenant(), membership.tableId(), membership.generation(),
                membership.datasetUri(), membership.version(), membership.fingerprint(), membership.originRevision(),
                membership.manifestPath(), "ff".repeat(32), membership.schemaSha256(), membership.manifestSize(),
                membership.namingScheme());
        var invalid = event("task-invalid", new TaskIssuance("worker", 8080, "process", 1, new byte[]{2}, null,
                new ManagedSourceReadSet(attempt, List.of(changed))));
        try (var connection = source.getConnection()) {
            assertThatThrownBy(() -> JournalTaskIssuanceSql.commit(connection, List.of(invalid)))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThat(active(source)).isEqualTo(3);
        try (var connection = source.getConnection();
             var statement = connection.createStatement();
             var result = statement.executeQuery("SELECT count(*) FROM task_state_journal WHERE task_id='task-invalid'")) {
            assertThat(result.next()).isTrue();
            assertThat(result.getLong(1)).isZero();
        }
        try (var connection = source.getConnection()) {
            assertThatThrownBy(() -> JournalManagedSourceReadRoots.drain(connection, "query", "task-1",
                    "wrong-process", 1, attempt, receipt)).isInstanceOf(IllegalStateException.class);
        }
        assertThat(active(source)).isEqualTo(3);
        try (var connection = source.getConnection()) {
            JournalManagedSourceReadRoots.drain(connection, "query", "task-1", "process", 1, attempt, receipt);
            JournalManagedSourceReadRoots.drain(connection, "query", "task-1", "process", 1, attempt, receipt);
        }
        assertThat(active(source)).isEqualTo(2);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            // Existing recovery receipt publication is the authority; expiry and retention are not.
            statement.execute("UPDATE task_state_journal SET recovery_drain_receipt=decode('0102','hex') "
                    + "WHERE task_id='task-2'");
            assertThatThrownBy(() -> statement.execute("DELETE FROM task_state_journal WHERE query_id='query'"))
                    .isInstanceOf(SQLException.class).hasMessageContaining("physical drain");
            // Drained issuance can retire while the durable snapshot roots remain held.
            assertThat(statement.executeUpdate("DELETE FROM task_state_journal WHERE task_id IN ('task-1','task-2')"))
                    .isEqualTo(2);
        }
        // The unjoined root and its original network issuance must survive retention.
        assertThat(count(source, "SELECT count(*) FROM task_state_journal WHERE task_id='task-retained'")).isOne();
        assertThat(active(source)).isEqualTo(1);
        try (var connection = source.getConnection()) {
            JournalManagedSourceReadRoots.drain(connection, "query", "task-retained", "process", 1, attempt, receipt);
        }
        assertThat(active(source)).isZero();
        execute(source, "DELETE FROM task_state_journal WHERE task_id='task-retained'");
        requireExactRetirement(source, membership, attempt);
    }

    private static void requireLiveOriginalRootFence(DataSource source, ExecutionAnchor owner) throws Exception {
        // This is the same row lock used by exact Stage input admission. If retirement races while
        // the original proof is being joined, it must not mark the root drained or release its pin.
        try (var original = source.getConnection(); var retirement = source.getConnection()) {
            original.setAutoCommit(false);
            retirement.setAutoCommit(false);
            try (var lock = original.prepareStatement("""
                    SELECT 1 FROM managed_source_task_read_roots
                    WHERE execution_id=? AND execution_drained_at IS NULL FOR SHARE
                    """)) {
                lock.setString(1, owner.executionId());
                try (var rows = lock.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                }
            }
            try (var bound = retirement.createStatement()) {
                bound.execute("SET LOCAL lock_timeout = '150ms'");
            }
            assertThatThrownBy(() -> JdbcExecutionRetirement.retireQuery(retirement, owner))
                    .isInstanceOfSatisfying(SQLException.class, error -> assertThat(error.getSQLState())
                            .isEqualTo("55P03"));
            retirement.rollback();
            assertThat(held(source)).isEqualTo(3);
            original.commit();
        }
    }

    private static void requireExactRetirement(DataSource source, ManagedSourceReadSet.Membership membership,
            String attempt) throws Exception {
        // Joined task receipts alone must not release the source while this execution can issue new participants.
        assertThat(held(source)).isEqualTo(3);
        var now = Instant.now();
        var wrongOwner = new ExecutionAnchor("query", "coordinator", "wrong-process", 1, now, now.plusSeconds(600));
        var owner = new ExecutionAnchor("query", "coordinator", "process", 1, now, now.plusSeconds(600));
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(JdbcExecutionRetirement.retireQuery(connection, wrongOwner)).isFalse();
            connection.commit();
        }
        assertThat(held(source)).isEqualTo(3);
        requireLiveOriginalRootFence(source, owner);
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(JdbcExecutionRetirement.retireQuery(connection, owner)).isTrue();
            connection.commit();
        }
        assertThat(held(source)).isZero();
        assertThatThrownBy(() -> execute(source, "UPDATE managed_source_task_read_roots SET drained_at=NULL,"
                + "drain_receipt_sha256=NULL,execution_drained_at=NULL")).isInstanceOf(SQLException.class)
                .hasMessageContaining("irreversible drain evidence");
        assertThatThrownBy(() -> execute(source, "UPDATE managed_source_task_read_roots SET execution_drained_at=NULL"))
                .isInstanceOf(SQLException.class).hasMessageContaining("irreversible drain evidence");
        assertThatThrownBy(() -> execute(source, "DELETE FROM managed_source_task_read_roots"))
                .isInstanceOf(SQLException.class).hasMessageContaining("irreversible");
        assertThatThrownBy(() -> execute(source, "TRUNCATE managed_source_task_read_roots"))
                .isInstanceOf(SQLException.class).hasMessageContaining("irreversible");
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("INSERT INTO execution_anchor(execution_id,owner_id,owner_incarnation,fencing_token,"
                    + "acquired_at,expires_at) VALUES ('query','coordinator','process',2,clock_timestamp(),"
                    + "clock_timestamp()+interval '10 minutes')");
        }
        var late = event("task-late", new TaskIssuance("worker", 8080, "process", 2, new byte[]{3}, null,
                new ManagedSourceReadSet(attempt, List.of(membership))));
        try (var connection = source.getConnection()) {
            assertThatThrownBy(() -> JournalTaskIssuanceSql.commit(connection, List.of(late)))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThat(held(source)).isZero();
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var result = statement.executeQuery("SELECT count(*) FROM managed_source_task_read_roots")) {
            assertThat(result.next()).isTrue();
            assertThat(result.getLong(1)).isEqualTo(3);
        }
        // Even if a caller incorrectly asks for local retirement before real drain, retain the anchor and roots.
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("INSERT INTO execution_anchor(execution_id,owner_id,owner_incarnation,fencing_token,"
                    + "acquired_at,expires_at) VALUES ('unknown-query','coordinator','process',3,clock_timestamp(),"
                    + "clock_timestamp()+interval '10 minutes')");
        }
        var unknown = new TaskStateEvent(JournalEventContext.create(System.currentTimeMillis(), "coordinator"),
                "unknown-query", "unknown-task", "worker-id", "SCHEDULED", 1, 0,
                new TaskIssuance("worker", 8080, "process", 3, new byte[]{4}, null,
                        new ManagedSourceReadSet(attempt, List.of(membership))));
        try (var connection = source.getConnection()) {
            JournalTaskIssuanceSql.commit(connection, List.of(unknown));
        }
        var unknownOwner = new ExecutionAnchor("unknown-query", "coordinator", "process", 3, now, now.plusSeconds(600));
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(JdbcExecutionRetirement.retireQuery(connection, unknownOwner)).isFalse();
            connection.commit();
        }
        assertThat(held(source)).isEqualTo(1);
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var result = statement.executeQuery("SELECT count(*) FROM execution_anchor WHERE execution_id='unknown-query'")) {
            assertThat(result.next()).isTrue();
            assertThat(result.getLong(1)).isEqualTo(1);
        }
    }

    @Test
    void newSourceRouteCannotBeStrippedFromAnIssuedRead() throws Exception {
        exerciseScoped(MigratedPostgres.create());
    }

    static void exerciseScoped(DataSource source) throws Exception {
        String inc = UUID.randomUUID().toString();
        String fingerprint = "a".repeat(64);
        String attempt = "b".repeat(64);
        String scope = "d".repeat(64);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision) "
                    + "VALUES ('reads','CONNECTOR','lance','ACTIVE','{}','" + inc + "',1)");
            statement.execute("INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,"
                    + "catalog_incarnation,catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,"
                    + "generation,base_revision,base_version,state,manifest_relative_path,published_version,schema_sha256,"
                    + "manifest_sha256,manifest_size,naming_scheme,row_count,payload,intent_owner_id,"
                    + "intent_owner_incarnation,intent_owner_token,exact_revision_scope_sha256,exact_objects_sha256)"
                    + " VALUES ('" + fingerprint + "','publication','reads','"
                    + inc + "',1,'tenant','db','records','table-id','s3://bucket/reads/table.lance',1,1,0,'ACCEPTED',"
                    + "'_pangrova/prepared/" + fingerprint + ".manifest',1,decode(repeat('ab',32),'hex'),"
                    + "decode(repeat('cd',32),'hex'),1024,'V2',2,decode('01','hex'),'owner','process',1,'"
                    + scope + "',decode(repeat('ef',32),'hex'))");
            statement.execute("INSERT INTO execution_anchor(execution_id,owner_id,owner_incarnation,fencing_token,"
                    + "acquired_at,expires_at) VALUES ('query','coordinator','process',1,clock_timestamp(),"
                    + "clock_timestamp()+interval '10 minutes')");
        }
        var legacy = new ManagedSourceReadSet.Membership("reads", inc, 1, "tenant", "table-id", 1,
                "s3://bucket/reads/table.lance", 1, fingerprint, 1, "_pangrova/prepared/" + fingerprint + ".manifest",
                "cd".repeat(32), "ab".repeat(32), 1024, "V2");
        var actual = new ManagedSourceReadSet.Membership(legacy.catalog(), legacy.incarnation(), legacy.revision(),
                legacy.tenant(), legacy.tableId(), legacy.generation(), legacy.datasetUri(), legacy.version(),
                legacy.fingerprint(), legacy.originRevision(), legacy.manifestPath(), legacy.manifestSha256(),
                legacy.schemaSha256(), legacy.manifestSize(), legacy.namingScheme(), scope);
        try (var connection = source.getConnection()) {
            var stripped = event("stripped", new TaskIssuance("worker", 8080, "process", 1, new byte[]{1}, null,
                    new ManagedSourceReadSet(attempt, List.of(legacy))));
            assertThatThrownBy(() -> JournalTaskIssuanceSql.commit(connection, List.of(stripped)))
                    .isInstanceOf(IllegalStateException.class);
            var admitted = event("admitted", new TaskIssuance("worker", 8080, "process", 1, new byte[]{2}, null,
                    new ManagedSourceReadSet(attempt, List.of(actual))));
            JournalTaskIssuanceSql.commit(connection, List.of(admitted));
        }
        assertThat(active(source)).isOne();
    }

    @Test
    void recoveryRequiresExactOriginalIssuanceAndPhysicalReceipt() throws Exception {
        exerciseRecovery(MigratedPostgres.create());
    }

    static void exerciseRecovery(DataSource source) throws Exception {
        var claim = seedRecovery(source);
        seedIndexHolds(source);
        assertThatThrownBy(() -> execute(source, "UPDATE task_state_journal SET managed_source_reads=NULL"))
                .isInstanceOf(SQLException.class).hasMessageContaining("physical drain");
        assertThatThrownBy(() -> execute(source, "TRUNCATE task_state_journal"))
                .isInstanceOf(SQLException.class).hasMessageContaining("undrained managed source issuance");
        assertThatThrownBy(() -> execute(source, "UPDATE managed_source_task_read_roots SET task_id='changed'"))
                .isInstanceOf(SQLException.class).hasMessageContaining("irreversible");
        assertThatThrownBy(() -> execute(source,
                "UPDATE managed_source_task_read_roots SET drained_at=clock_timestamp(),"
                + "drain_receipt_sha256=repeat('e',64),execution_drained_at=clock_timestamp()"))
                .isInstanceOf(SQLException.class).hasMessageContaining("irreversible");
        assertThat(confirm(source, claim)).isEqualTo(RecoveredTaskDrainOutcome.PENDING_RECEIPTS);
        assertThat(new JdbcExecutionAnchorStore(source).releaseDrainedQuery(claim, false)).isFalse();
        assertThat(releasedSourcePins(source)).isZero();
        assertThat(count(source, "SELECT count(*) FROM execution_anchor WHERE recovery_drain_state=1")).isOne();
        assertThat(terminal(source)).isZero();
        try (var connection = source.getConnection()) {
            var attempts = JournalTaskDrainSql.pending(connection, claim, 0);
            assertThat(attempts).hasSize(1);
            assertThat(JournalTaskDrainSql.retain(connection, claim, List.of(
                    new RecoveredTaskDrainJournal.DrainReceipt(attempts.get(0).rowId(), new byte[]{1, 2})))).isTrue();
            assertThat(JournalTaskDrainSql.pending(connection, claim, 0)).isEmpty();
        }
        assertThat(active(source)).isZero();
        assertThat(held(source)).isOne();
        assertThat(confirm(source, claim)).isEqualTo(RecoveredTaskDrainOutcome.CONFIRMED);
        assertThat(terminal(source)).isOne();
        assertThat(confirm(source, claim)).isEqualTo(RecoveredTaskDrainOutcome.CONFIRMED);
        assertThat(new JdbcExecutionAnchorStore(source).releaseDrainedQuery(claim, false)).isTrue();
        assertThat(releasedSourcePins(source)).isEqualTo(3);
        assertThat(count(source, """
                SELECT count(DISTINCT owner_namespace) FROM managed_source_retained_snapshot_pins
                WHERE owner_namespace IN ('index-read:query', 'scalar-read:query', 'stage-file-read:query')
                  AND owner_generation=0
                  AND owner_attempt=fingerprint AND released_at IS NOT NULL
                """)).isEqualTo(3);
        assertThat(held(source)).isZero();
        assertThat(count(source, "SELECT count(*) FROM managed_source_task_read_roots")).isOne();
        assertThat(count(source, "SELECT count(*) FROM task_state_journal")).isZero();
    }

    @Test
    void recoveryReleasesIndexHoldFromOriginalQueuedQueryThatIssuedNoWorker() throws Exception {
        exerciseIndexRecoveryWithoutWorker(MigratedPostgres.create());
    }

    static void exerciseIndexRecoveryWithoutWorker(DataSource source) throws Exception {
        seedIssuance(source);
        seedIndexHolds(source);
        execute(source, "INSERT INTO query_state_journal(query_id,state,timestamp_ms,event_id)"
                + " VALUES ('query','QUEUED',1,gen_random_uuid())");
        var claim = claimQueryRecovery(source);
        try (var connection = source.getConnection()) {
            assertThat(JournalTaskDrainSql.observed(connection, Set.of("query", "unseen"))).containsExactly("query");
            assertThat(JournalTaskDrainSql.pending(connection, claim, 0)).isEmpty();
        }
        assertThat(confirm(source, claim)).isEqualTo(RecoveredTaskDrainOutcome.CONFIRMED);
        assertThat(new JdbcExecutionAnchorStore(source).releaseDrainedQuery(claim, false)).isTrue();
        assertThat(releasedSourcePins(source)).isEqualTo(3);
        assertThat(count(source, """
                SELECT count(DISTINCT owner_namespace) FROM managed_source_retained_snapshot_pins
                WHERE owner_namespace IN ('index-read:query', 'scalar-read:query', 'stage-file-read:query')
                  AND owner_generation=0
                  AND owner_attempt=fingerprint AND released_at IS NOT NULL
                """)).isEqualTo(3);
    }

    @Test
    void liveRetirementReleasesOnlyItsOriginalStageFilePin() throws Exception {
        exerciseLiveStageFileRetirement(MigratedPostgres.create());
    }

    static void exerciseLiveStageFileRetirement(DataSource source) throws Exception {
        seedIssuance(source);
        seedIndexHolds(source);
        var now = Instant.now();
        var store = new JdbcExecutionAnchorStore(source);
        var stale = new ExecutionAnchor("query", "coordinator", "stale-process", 1, now, now.plusSeconds(600));
        var owner = new ExecutionAnchor("query", "coordinator", "process", 1, now, now.plusSeconds(600));
        assertThat(store.releaseLocallyDrainedQuery(stale)).isFalse();
        assertThat(releasedSourcePins(source)).isZero();
        assertThat(store.releaseLocallyDrainedQuery(owner)).isTrue();
        assertThat(releasedSourcePins(source)).isOne();
        assertThat(count(source, """
                SELECT count(*) FROM managed_source_retained_snapshot_pins
                WHERE owner_namespace='stage-file-read:query' AND owner_generation=0
                  AND owner_attempt=fingerprint AND released_at IS NOT NULL
                """)).isOne();
        assertThat(store.releaseLocallyDrainedQuery(owner)).isFalse();
        assertThat(releasedSourcePins(source)).isOne();
    }

    private static void seedIndexHolds(DataSource source) throws SQLException {
        execute(source, """
                INSERT INTO managed_source_retained_snapshot_pins
                    (catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint,
                     owner_namespace,owner_generation,owner_attempt)
                SELECT p.catalog_name,p.catalog_incarnation,p.tenant_id,p.table_id,p.published_version,
                       p.fingerprint,owners.namespace,owners.generation,
                       CASE WHEN owners.matching_attempt THEN p.fingerprint ELSE repeat('e',64) END
                FROM managed_source_publications p CROSS JOIN (VALUES
                    ('index-read:query',0,true), ('index-read:other',0,true),
                    ('index-read:query',1,true), ('index-read:query',0,false),
                    ('scalar-read:query',0,true), ('scalar-read:other',0,true),
                    ('scalar-read:query',1,true), ('scalar-read:query',0,false),
                    ('stage-file-read:query',0,true), ('stage-file-read:other',0,true),
                    ('stage-file-read:query',1,true), ('stage-file-read:query',0,false),
                    ('blob-read:query',0,true)) owners(namespace,generation,matching_attempt)
                """);
    }

    private static long releasedSourcePins(DataSource source) throws SQLException {
        return count(source, "SELECT count(*) FROM managed_source_retained_snapshot_pins WHERE released_at IS NOT NULL");
    }

    @Test
    void upgradeCannotReuseCachedConfirmationWithLostOriginalIssuance() throws Exception {
        exerciseUpgradeMissing(SharedPostgres.isolatedDataSource());
    }

    static void exerciseUpgradeMissing(DataSource source) throws Exception {
        migrate184(source);
        var claim = seedRecovery(source, true);
        // This deletion was permitted under V170 despite the independent undrained root.
        execute(source, "DELETE FROM task_state_journal");
        assertThat(active(source)).isOne();
        execute(source, "UPDATE execution_anchor SET recovery_drain_state=2");
        migrate185(source);
        assertThat(confirm(source, claim)).isEqualTo(RecoveredTaskDrainOutcome.MISSING_ISSUANCE);
        assertThat(terminal(source)).isZero();
        assertThat(new JdbcExecutionAnchorStore(source).releaseDrainedQuery(claim, false)).isFalse();
        assertThat(held(source)).isOne();
        execute(source, "DELETE FROM query_state_journal");
        try (var connection = source.getConnection()) {
            // A retained source root is itself recovery work, even if the old
            // journal no longer has a query or task row.
            assertThat(JournalTaskDrainSql.observed(connection, Set.of("query", "unseen"))).containsExactly("query");
        }
        assertThat(confirm(source, claim)).isEqualTo(RecoveredTaskDrainOutcome.MISSING_ISSUANCE);
    }

    @Test
    void upgradeRejectsMismatchedHistoricalIssuanceInsteadOfInventingDrain() throws Exception {
        exerciseUpgradeMismatch(SharedPostgres.isolatedDataSource());
    }

    static void exerciseUpgradeMismatch(DataSource source) throws Exception {
        migrate184(source);
        var claim = seedRecovery(source, true);
        execute(source, "UPDATE task_state_journal SET managed_source_reads=NULL");
        migrate185(source);
        assertThat(confirm(source, claim)).isEqualTo(RecoveredTaskDrainOutcome.MISSING_ISSUANCE);
        try (var connection = source.getConnection()) {
            assertThat(JournalTaskDrainSql.pending(connection, claim, 0)).isEmpty();
            // Even a stale receipt submitted independently of the now-fenced pending selector must fail atomically.
            var receipt = new RecoveredTaskDrainJournal.DrainReceipt(
                    count(source, "SELECT id FROM task_state_journal"), new byte[]{1, 2});
            assertThatThrownBy(() -> JournalTaskDrainSql.retain(connection, claim, List.of(receipt)))
                    .isInstanceOf(SQLException.class).hasMessageContaining("differs from retained source issuance");
        }
        assertThat(count(source, "SELECT count(*) FROM task_state_journal WHERE recovery_drain_receipt IS NULL"))
                .isOne();
        assertThat(active(source)).isOne();
        assertThat(terminal(source)).isZero();
    }

    private static void migrate184(DataSource source) {
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("184").load().migrate();
    }

    private static void migrate185(DataSource source) {
        var migration = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("185").load();
        assertThat(migration.migrate().migrationsExecuted).isOne();
        assertThat(migration.validateWithResult().validationSuccessful).isTrue();
        assertThat(migration.migrate().migrationsExecuted).isZero();
        // Current DAO references current V204+ columns. Genuine old fixture remains untouched;
        // advance the schema instead of executing a new writer against an earlier schema.
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
    }

    private static ExecutionAnchor seedRecovery(DataSource source) throws Exception {
        return seedRecovery(source, false);
    }

    private static ExecutionAnchor seedRecovery(DataSource source, boolean historical) throws Exception {
        var issuance = seedIssuance(source);
        var event = event("task-recover", issuance);
        if (historical) seedHistoricalIssuance(source, event);
        else {
            try (var connection = source.getConnection()) {
                JournalTaskIssuanceSql.commit(connection, List.of(event));
            }
        }
        execute(source, "INSERT INTO query_state_journal(query_id,state,timestamp_ms,event_id)"
                + " VALUES ('query','QUEUED',1,gen_random_uuid())");
        return claimQueryRecovery(source);
    }

    private static ExecutionAnchor claimQueryRecovery(DataSource source) throws SQLException {
        execute(source, "UPDATE execution_anchor SET owner_id='recovery',owner_incarnation='recovery-process',"
                + "fencing_token=2,recovery_drain_state=1");
        var now = Instant.now();
        return new ExecutionAnchor("query", "recovery", "recovery-process", 2, now, now.plusSeconds(600));
    }

    /** Actual pre-V221 table shape only for migration fixtures, never a production compatibility writer. */
    private static void seedHistoricalIssuance(DataSource source, TaskStateEvent event) throws SQLException {
        var issuance = event.issuance();
        var reads = issuance.managedSourceReads();
        try (var c = source.getConnection()) {
            c.setAutoCommit(false);
            try (var task = c.prepareStatement("""
                    INSERT INTO task_state_journal(event_id,query_id,task_id,worker_id,state,stage_id,report_sequence,
                        timestamp_ms,coordinator_id,worker_host,worker_http_port,owner_incarnation,owner_fencing_token,
                        admission_seal,managed_source_reads)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?::jsonb)
                    """);
                 var root = c.prepareStatement("""
                    INSERT INTO managed_source_task_read_roots(issuance_event_id,execution_id,task_id,owner_incarnation,
                        owner_fencing_token,attempt_sha256,fingerprint) VALUES (?,?,?,?,?,?,?)
                    """)) {
                task.setObject(1, event.context().eventId());
                task.setString(2, event.queryId());
                task.setString(3, event.taskId());
                task.setString(4, event.workerId());
                task.setString(5, event.state());
                task.setInt(6, event.stageId());
                task.setLong(7, event.reportSequence());
                task.setLong(8, event.context().timestampMs());
                task.setString(9, event.context().coordinatorId());
                task.setString(10, issuance.workerHost());
                task.setInt(11, issuance.workerHttpPort());
                task.setString(12, issuance.ownerIncarnation());
                task.setLong(13, issuance.fencingToken());
                task.setBytes(14, issuance.admissionSeal());
                task.setString(15, org.pangrova.common.json.CanonicalJsonMapper.writeValueAsStringUnchecked(reads));
                task.executeUpdate();
                root.setObject(1, event.context().eventId());
                root.setString(2, event.queryId());
                root.setString(3, event.taskId());
                root.setString(4, issuance.ownerIncarnation());
                root.setLong(5, issuance.fencingToken());
                root.setString(6, reads.attemptSha256());
                root.setString(7, reads.memberships().get(0).fingerprint());
                root.executeUpdate();
            }
            c.commit();
        }
    }

    @Test
    void exactLanceRootAndJournalRemainUnchangedAcrossV221() throws Exception {
        exerciseV221Upgrade(SharedPostgres.isolatedDataSource());
    }

    static void exerciseV221Upgrade(DataSource source) throws Exception {
        var previous = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("220").load();
        previous.migrate();
        var issuance = seedIssuance(source);
        var original = event("before-v221", issuance);
        seedHistoricalIssuance(source, original);
        // This regression qualifies the exact V220 -> V221 transition, not future migrations.
        var migrator = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("221").load();
        assertThat(migrator.migrate().migrationsExecuted).isOne();
        assertThat(migrator.validateWithResult().validationSuccessful).isTrue();
        assertThat(migrator.migrate().migrationsExecuted).isZero();
        assertThat(count(source, "SELECT count(*) FROM information_schema.columns "
                + "WHERE table_schema=current_schema() AND table_name='managed_source_task_read_roots' "
                + "AND column_name='source_format' AND column_default IS NULL")).isOne();
        try (var c = source.getConnection(); var statement = c.prepareStatement("""
                SELECT r.source_format,r.lance_fingerprint,r.paimon_fingerprint,r.drained_at,
                    r.execution_drained_at,t.* FROM managed_source_task_read_roots r
                JOIN task_state_journal t ON t.event_id=r.issuance_event_id
                WHERE r.issuance_event_id=?
                """)) {
            statement.setObject(1, original.context().eventId());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString("source_format")).isEqualTo("LANCE");
                assertThat(rows.getString("lance_fingerprint")).isEqualTo(issuance.managedSourceReads()
                        .memberships().get(0).fingerprint());
                assertThat(rows.getString("paimon_fingerprint")).isNull();
                assertThat(rows.getTimestamp("drained_at")).isNull();
                assertThat(rows.getTimestamp("execution_drained_at")).isNull();
                assertThat(JournalEventSql.readTask(rows).issuance()).isEqualTo(issuance);
                assertThat(rows.next()).isFalse();
            }
        }
        assertThat(held(source)).isOne();
        try (var c = source.getConnection()) {
            JournalManagedSourceReadRoots.drain(c, "query", "before-v221", "process", 1,
                    issuance.managedSourceReads().attemptSha256(), "c".repeat(64));
        }
        assertThat(active(source)).isZero();
        assertThat(held(source)).isOne();
    }

    private static RecoveredTaskDrainOutcome confirm(DataSource source, ExecutionAnchor claim) throws Exception {
        try (var connection = source.getConnection()) {
            return JournalTaskDrainSql.confirm(connection, claim);
        }
    }

    private static long terminal(DataSource source) throws SQLException {
        return count(source, "SELECT count(*) FROM query_state_journal "
                + "WHERE state IN ('FINISHED','FAILED','CANCELLED')");
    }

    private static long count(DataSource source, String sql) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var result = statement.executeQuery(sql)) {
            assertThat(result.next()).isTrue();
            return result.getLong(1);
        }
    }

    private static void execute(DataSource source, String sql) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static TaskStateEvent event(String taskId, TaskIssuance issuance) {
        return new TaskStateEvent(JournalEventContext.create(System.currentTimeMillis(), "coordinator"),
                "query", taskId, "worker-id", "SCHEDULED", 1, 0, issuance);
    }

    private static long held(DataSource source) throws Exception {
        try (Connection connection = source.getConnection(); var statement = connection.createStatement();
             var result = statement.executeQuery(
                     "SELECT count(*) FROM managed_source_task_read_roots WHERE execution_drained_at IS NULL")) {
            result.next();
            return result.getLong(1);
        }
    }

    private static long active(DataSource source) throws Exception {
        try (Connection connection = source.getConnection(); var statement = connection.createStatement();
             var result = statement.executeQuery(
                     "SELECT count(*) FROM managed_source_task_read_roots WHERE drained_at IS NULL")) {
            result.next();
            return result.getLong(1);
        }
    }
}
