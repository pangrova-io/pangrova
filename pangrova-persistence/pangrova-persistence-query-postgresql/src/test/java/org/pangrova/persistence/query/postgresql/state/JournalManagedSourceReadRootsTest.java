package org.pangrova.persistence.query.postgresql.state;

import org.junit.jupiter.api.Test;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionRetirement;
import org.pangrova.query.api.journal.ManagedSourceReadSet;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual PostgreSQL issuance transaction and read-root evidence, with synthetic task receipts only. */
class JournalManagedSourceReadRootsTest {
    @Test
    void rootsCommitWithExactIssuanceAndSurviveJournalRetentionUntilActualDrainEvidence() throws Exception {
        exerciseLegacy(MigratedPostgres.create());
    }

    static void exerciseLegacy(DataSource source) throws Exception {
        String inc = UUID.randomUUID().toString();
        String fingerprint = "a".repeat(64);
        String attempt = "b".repeat(64);
        String receipt = "c".repeat(64);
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
        var issuance = new TaskIssuance("worker", 8080, "process", 1, new byte[]{1}, null,
                new ManagedSourceReadSet(attempt, List.of(membership)));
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
            statement.execute("DELETE FROM task_state_journal WHERE query_id='query'");
        }
        // An unjoined root survives even if its task journal was independently retained/purged.
        assertThat(active(source)).isEqualTo(1);
        try (var connection = source.getConnection()) {
            JournalManagedSourceReadRoots.drain(connection, "query", "task-retained", "process", 1, attempt, receipt);
        }
        assertThat(active(source)).isZero();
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
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(JdbcExecutionRetirement.retireQuery(connection, owner)).isTrue();
            connection.commit();
        }
        assertThat(held(source)).isZero();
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
