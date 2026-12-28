package org.pangrova.persistence.query.postgresql.lineage;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.OwnedFact;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.Scope;
import org.pangrova.persistence.query.postgresql.audit.JdbcQueryAuditStore;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcLineageQueryRepositoryIntegrationTest {
    private static final String NAMESPACE = "test-lineage";
    private static final String SOURCE = "training.source";
    private static final String TARGET = "training.target";
    private static final Scope ALICE = new Scope(NAMESPACE, "tenant-a", "alice");
    private static final Scope OTHER_TENANT = new Scope(NAMESPACE, "tenant-b", "alice");
    private static final Scope BOB = new Scope(NAMESPACE, "tenant-a", "bob");

    @Test
    void appliesTheLimitAfterScopingToTheActiveTenantAndPrincipal() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("lineage_page_owner");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        var outbox = new JdbcQueryLineageOutbox(db);
        var audit = new JdbcQueryAuditStore(db);
        addTerminal(outbox, audit, "first-owned", "tenant-a", "alice", 1000);
        addTerminal(outbox, audit, "second-owned", "tenant-a", "alice", 2000);
        addTerminal(outbox, audit, "other-principal", "tenant-a", "bob", 3000);
        addTerminal(outbox, audit, "other-tenant", "tenant-b", "alice", 4000);
        outbox.append(fact("no-audit-owner", 5000));

        var repository = new JdbcLineageQueryRepository(db);
        assertThat(repository.findByQueryId(ALICE, "first-owned"))
                .contains(new OwnedFact(ALICE, fact("first-owned", 1000)));
        assertThat(repository.findByQueryId(BOB, "first-owned")).isEmpty();
        assertThat(repository.findByQueryId(OTHER_TENANT, "first-owned")).isEmpty();
        assertThat(repository.findByQueryId(new Scope("other", "tenant-a", "alice"), "first-owned")).isEmpty();
        assertThat(repository.findByQueryId(ALICE, "no-audit-owner")).isEmpty();
        assertThat(repository.findBySourceDataset(ALICE, TARGET, 1)).isEmpty();
        assertThat(repository.findByTargetDataset(ALICE, SOURCE, 1)).isEmpty();
        assertThatThrownBy(() -> repository.findBySourceDataset(ALICE, SOURCE, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> repository.findByTargetDataset(ALICE, TARGET, 101))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(repository.findBySourceDataset(ALICE, SOURCE, 1))
                .extracting(row -> row.fact().queryId()).containsExactly("second-owned");
        assertThat(repository.findByTargetDataset(ALICE, TARGET, 2))
                .extracting(row -> row.fact().queryId()).containsExactly("second-owned", "first-owned");
        assertThat(repository.findByTargetDataset(OTHER_TENANT, TARGET, 2))
                .extracting(row -> row.fact().queryId()).containsExactly("other-tenant");
    }

    @Test
    void refusesAChangedOutboxIdentityAndSkipsUnauditedPayloads() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("lineage_identity");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        var outbox = new JdbcQueryLineageOutbox(db);
        var audit = new JdbcQueryAuditStore(db);
        addTerminal(outbox, audit, "owned", "tenant-a", "alice", 1000);
        var damaged = List.of("wrong-query", "wrong-event", "wrong-namespace", "wrong-phase");
        for (var id : damaged) addTerminal(outbox, audit, id, "tenant-a", "alice", 500);
        outbox.append(fact("unaudited", 2000));
        try (var connection = db.getConnection(); var update = connection.createStatement()) {
            assertThat(update.executeUpdate(
                    "UPDATE query_lineage_outbox SET created_at_ms = 7 WHERE query_id = 'owned'")).isOne();
            assertThat(update.executeUpdate(
                    "UPDATE query_lineage_outbox SET payload = '{}' WHERE query_id = 'unaudited'")).isOne();
            assertThat(update.executeUpdate("""
                    UPDATE query_lineage_outbox SET payload = jsonb_set(payload, '{queryId}', '"owned"')
                    WHERE query_id = 'wrong-query'
                    """)).isOne();
            assertThat(update.executeUpdate("""
                    UPDATE query_lineage_outbox SET event_id = '00000000-0000-0000-0000-000000000000'
                    WHERE query_id = 'wrong-event'
                    """)).isOne();
            assertThat(update.executeUpdate("""
                    UPDATE query_lineage_outbox SET payload = jsonb_set(payload, '{namespace}', '"other"')
                    WHERE query_id = 'wrong-namespace'
                    """)).isOne();
            assertThat(update.executeUpdate("""
                    UPDATE query_lineage_outbox SET payload = jsonb_set(payload, '{phase}', '"START"')
                    WHERE query_id = 'wrong-phase'
                    """)).isOne();
        }
        var repository = new JdbcLineageQueryRepository(db);
        for (var id : damaged) {
            assertThatThrownBy(() -> repository.findByQueryId(ALICE, id))
                    .hasRootCauseInstanceOf(java.sql.SQLException.class);
        }
        assertThatThrownBy(() -> repository.findBySourceDataset(ALICE, SOURCE, 1))
                .hasRootCauseInstanceOf(java.sql.SQLException.class);
        assertThatThrownBy(() -> repository.findByQueryId(ALICE, "owned"))
                .hasRootCauseInstanceOf(java.sql.SQLException.class);
        assertThat(repository.findByQueryId(BOB, "owned")).isEmpty();
        assertThat(repository.findByQueryId(OTHER_TENANT, "owned")).isEmpty();
        assertThat(repository.findByQueryId(ALICE, "unaudited")).isEmpty();
    }

    private static void addTerminal(JdbcQueryLineageOutbox outbox, JdbcQueryAuditStore audit,
            String queryId, String tenant, String principal, long timestamp) {
        outbox.append(fact(queryId, timestamp));
        audit.save(QueryAuditRecord.terminal(queryId, principal, "SELECT 1", tenant, 0, null, 0,
                Instant.ofEpochMilli(timestamp), true));
    }

    private static QueryLineageFact fact(String queryId, long timestamp) {
        var source = new QueryLineageMetadata.Dataset(NAMESPACE, SOURCE, List.of(), null);
        var target = new QueryLineageMetadata.Dataset(NAMESPACE, TARGET, List.of(), null);
        return new QueryLineageFact(NAMESPACE, queryId, LineageEventType.COMPLETE, timestamp,
                "SELECT 1", null, new QueryLineageMetadata(List.of(source), List.of(target)));
    }
}
