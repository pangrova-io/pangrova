package org.pangrova.testing.integration.control.file;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.file.importing.StageImportPreparationDispatcher;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual pre-mode migration barrier and current explicit mode; never reinterprets historical JSON or roots. */
class StagePublicationModeMigrationIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);

    @Test
    void unresolvedPreModeSubmissionBlocksUpgradeWithoutEditingItsOriginalBytes() throws Exception {
        DataSource db = previous();
        var old = submission(StagePublicationMode.GOVERNED_CONTENT);
        String historical = insertHistoricalNoIoJob(db, old, false);
        var migration = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("222").load();
        assertThatThrownBy(migration::migrate).isInstanceOf(FlywayException.class)
                .hasMessageContaining("Unresolved Stage work has no single immutable publication mode");
        assertThat(rawSubmission(db, old.importId())).isEqualTo(historical);
        assertThat(Flyway.configure().dataSource(db).locations("classpath:db/migration").target("221").load()
                .info().current().getVersion().getVersion()).isEqualTo("221");
    }

    @Test
    void drainedHistoricalCancellationIsRetainedAndCurrentModeQueuesRemainDisjoint() throws Exception {
        DataSource db = previous();
        var old = submission(StagePublicationMode.GOVERNED_CONTENT);
        String historical = insertHistoricalNoIoJob(db, old, true);
        var migration = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("222").load();
        assertThat(migration.migrate().migrationsExecuted).isOne();
        migration.validate();
        assertThat(migration.migrate().migrationsExecuted).isZero();
        var current = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
        current.migrate();
        current.validate();
        assertThat(current.migrate().migrationsExecuted).isZero();
        assertThat(rawSubmission(db, old.importId())).isEqualTo(historical);
        var jobs = new JdbcStageImportJobStore(db, new JdbcExecutionTransactionFence());
        // No old-mode decoder or default: historical evidence remains present but is not executable.
        assertThatThrownBy(() -> jobs.find(old.importId(), "tenant", "alice"))
                .isInstanceOf(FileStorageException.class);
        var governed = submission(StagePublicationMode.GOVERNED_CONTENT);
        var exact = submission(StagePublicationMode.EXACT_VERSIONED);
        jobs.submit(governed, USER);
        jobs.submit(exact, USER);
        assertThat(jobs.runnable(StagePublicationMode.GOVERNED_CONTENT, 10)).containsExactly(governed.importId());
        assertThat(jobs.runnable(StagePublicationMode.EXACT_VERSIONED, 10)).containsExactly(exact.importId());
    }

    @Test
    void privateExactManifestCannotEnterGovernedSchedulerOrJournal() throws Exception {
        DataSource db = MigratedPostgres.create();
        var root = StageExactJoinedTaskIntegrationTest.exactDestination("https://oss.example.test");
        var source = new StageImportManifest.Source("file.bin", "fixture-original", "", 0);
        var opened = StageOriginalLateReceiptIntegrationTest.openManifest(db, root, "incoming", List.of(source));
        assertThat(opened.manifest().publicationMode()).isEqualTo(StagePublicationMode.EXACT_VERSIONED);
        try (var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider(), "fixture");
                var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 50, 24, 1000))) {
            var planner = new StageImportPreparationDispatcher(opened.store(), journal, db,
                    new WorkerManager(new InMemoryWorkerRegistry()), remote, () -> 1L);
            assertThatThrownBy(() -> planner.prepare(opened.manifest(), source, USER, opened.owner()))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Stage preparation mode differs from immutable manifest");
        }
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT COUNT(*) FROM task_state_journal WHERE query_id=?")) {
            query.setString(1, opened.manifest().executionId());
            try (var rows = query.executeQuery()) {
                rows.next();
                assertThat(rows.getInt(1)).isZero();
            }
        }
    }

    private static DataSource previous() throws Exception {
        DataSource db = SharedPostgres.isolatedDataSource();
        var previous = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("221").load();
        previous.migrate();
        assertThat(previous.info().current().getVersion().getVersion()).isEqualTo("221");
        return db;
    }

    /** Prior no-work job schema fixture: no manifest, task, provider receipt or physical root is invented. */
    private static String insertHistoricalNoIoJob(DataSource db, StageImportJobStore.Submission value,
            boolean drained) throws Exception {
        ObjectNode prior = JsonMapperFactory.create().valueToTree(value);
        prior.remove("publicationMode");
        try (var connection = db.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO stage_import_jobs(import_id,tenant_id,principal,execution_id,submission_json,
                    cancel_requested,terminal) VALUES(?,?,?,?,?::jsonb,?,?)
                """)) {
            insert.setObject(1, value.importId());
            insert.setString(2, value.tenantId());
            insert.setString(3, value.principal());
            insert.setString(4, value.executionId());
            insert.setString(5, prior.toString());
            insert.setBoolean(6, drained);
            insert.setString(7, drained ? "ABORTED" : null);
            insert.executeUpdate();
        }
        return rawSubmission(db, value.importId());
    }

    private static String rawSubmission(DataSource db, UUID id) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT submission_json::text FROM stage_import_jobs WHERE import_id=?")) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getString(1);
            }
        }
    }

    private static StageImportJobStore.Submission submission(StagePublicationMode mode) {
        var target = new StageImportJobStore.Destination("table-id",
                new StageImportRows.Target("lake", "data", "table", "file"),
                "physical", "catalog-incarnation", 1, 0);
        return new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, target, Sha256Digests.sha256Hex("root"),
                mode, StageSourceSelection.discoverCurrent(List.of("file.bin")));
    }
}
