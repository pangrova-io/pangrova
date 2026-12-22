package org.pangrova.persistence.query.postgresql.lineage;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.persistence.query.postgresql.audit.JdbcQueryAuditStore;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcLineageQueryRepositoryIntegrationTest {
    private static final String NAMESPACE = "test-lineage";
    private static final String SOURCE = "training.source";
    private static final String TARGET = "training.target";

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
        assertThat(repository.findBySourceDataset(NAMESPACE, SOURCE, "tenant-a", "alice", 1))
                .extracting(QueryLineageFact::queryId).containsExactly("second-owned");
        assertThat(repository.findByTargetDataset(NAMESPACE, TARGET, "tenant-a", "alice", 2))
                .extracting(QueryLineageFact::queryId).containsExactly("second-owned", "first-owned");
        assertThat(repository.findByTargetDataset(NAMESPACE, TARGET, "tenant-b", "alice", 2))
                .extracting(QueryLineageFact::queryId).containsExactly("other-tenant");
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
