package org.pangrova.persistence.table.postgresql.maintenance;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class JdbcCompactionPageAuthorityTest {
    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    private PGSimpleDataSource dataSource;
    private JdbcCompactionPageAuthority authority;

    @BeforeEach
    void setUp() throws Exception {
        dataSource = new PGSimpleDataSource();
        dataSource.setUrl(postgres.getJdbcUrl());
        dataSource.setUser(postgres.getUsername());
        dataSource.setPassword(postgres.getPassword());

        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE compaction_pages (" +
                    "run_id UUID NOT NULL, " +
                    "page_ordinal BIGINT NOT NULL, " +
                    "page_json TEXT NOT NULL, " +
                    "issued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), " +
                    "settled_at TIMESTAMPTZ, " +
                    "PRIMARY KEY (run_id, page_ordinal))");
            stmt.execute("CREATE TABLE compaction_group_attempts (" +
                    "attempt_id UUID PRIMARY KEY, " +
                    "run_id UUID NOT NULL, " +
                    "page_ordinal BIGINT NOT NULL, " +
                    "group_ordinal BIGINT NOT NULL, " +
                    "attempt_json TEXT NOT NULL, " +
                    "receipt_json TEXT, " +
                    "created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), " +
                    "FOREIGN KEY (run_id, page_ordinal) REFERENCES compaction_pages(run_id, page_ordinal))");
        }

        authority = new JdbcCompactionPageAuthority(dataSource);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (dataSource != null) {
            try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS compaction_group_attempts");
                stmt.execute("DROP TABLE IF EXISTS compaction_pages");
            }
        }
    }

    @Test
    void loadReturnsEmptyWhenNoPageIssued() {
        var run = createRun();
        var cursor = createCursor(run, 0L);

        Optional<CompactionPageAuthority.State> state = authority.load(cursor);

        assertTrue(state.isEmpty());
    }

    @Test
    void issueCreatesNewPageState() {
        var run = createRun();
        var page = createPage(run, 0L, List.of());

        CompactionPageAuthority.State state = authority.issue(page);

        assertEquals(page, state.issued().page());
        assertTrue(state.issued().attempts().isEmpty());
        assertTrue(state.settled().isEmpty());
    }

    @Test
    void loadReturnsIssuedPage() {
        var run = createRun();
        var page = createPage(run, 0L, List.of());
        authority.issue(page);

        var cursor = createCursor(run, 0L);
        Optional<CompactionPageAuthority.State> loaded = authority.load(cursor);

        assertTrue(loaded.isPresent());
        assertEquals(page, loaded.get().issued().page());
    }

    @Test
    void settleAfterDrainsMarksPageSettled() {
        var run = createRun();
        var page = createPage(run, 0L, List.of());
        var state = authority.issue(page);

        CompactionPageAuthority.State settled = authority.settleAfterDrains(state.issued(), List.of());

        assertEquals(page, settled.issued().page());
        assertTrue(settled.settled().isPresent());
        assertTrue(settled.settled().get().isEmpty());
    }

    @Test
    void issueIsIdempotentForSamePage() {
        var run = createRun();
        var page = createPage(run, 0L, List.of());

        CompactionPageAuthority.State first = authority.issue(page);
        CompactionPageAuthority.State second = authority.issue(page);

        assertEquals(first.issued().page(), second.issued().page());
    }

    private ConnectorMaintenanceRun createRun() {
        UUID runId = UUID.randomUUID();
        UUID tableId = UUID.randomUUID();
        return new ConnectorMaintenanceRun(tableId, runId, "holder", 1L, "v1");
    }

    private CompactionPlanPage.Cursor createCursor(ConnectorMaintenanceRun run, long ordinal) {
        var identity = new TableIdentity("ICEBERG", UUID.randomUUID().toString(), "/tmp/test", "schema");
        var version = TableVersionToken.of("ICEBERG", "uuid", "v1", "seq1", "schema1", "spec1");
        var budget = new CompactionPlan.Budget(100, 1000000, 100, 1000000000L, 2000000000L, 100, 1000000000L);
        var plan = new CompactionPlan(run, identity, version, "fingerprint", budget);
        return new CompactionPlanPage.Cursor(plan, ordinal, Optional.empty());
    }

    private CompactionPlanPage createPage(ConnectorMaintenanceRun run, long ordinal,
            List<CompactionPlan.Group> groups) {
        var cursor = createCursor(run, ordinal);
        Optional<CompactionPlanPage.Cursor> next = ordinal < 100
                ? Optional.of(createCursor(run, ordinal + 1))
                : Optional.empty();
        return new CompactionPlanPage(cursor, groups, next);
    }
}
