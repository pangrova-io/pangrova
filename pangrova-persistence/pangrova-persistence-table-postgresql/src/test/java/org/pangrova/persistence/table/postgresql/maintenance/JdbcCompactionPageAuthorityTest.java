package org.pangrova.persistence.table.postgresql.maintenance;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("integration")
class JdbcCompactionPageAuthorityTest extends ContainerTestBase {
    private DataSource dataSource;
    private JdbcCompactionPageAuthority authority;

    @BeforeEach
    void setUp() throws Exception {
        dataSource = MigratedPostgres.create();
        authority = new JdbcCompactionPageAuthority(dataSource);
    }

    @Test
    void firstPageCanBePersistedAndReopenedWithoutPrematureSettlement() {
        var page = createPage();
        assertTrue(authority.load(page.cursor()).isEmpty());
        var issued = authority.issue(page);
        assertEquals(page, issued.issued().page());
        assertTrue(issued.settled().isEmpty());
        var reopened = new JdbcCompactionPageAuthority(dataSource);
        assertEquals(issued, reopened.load(page.cursor()).orElseThrow());
        assertEquals(issued, reopened.issue(page));
    }

    @Test
    void noWorkPageSettlementAndExactReplayAreDurable() {
        var page = createPage();
        var issued = authority.issue(page);
        var settled = authority.settleAfterDrains(issued.issued(), List.of());
        assertEquals(Optional.of(List.of()), settled.settled());
        var reopened = new JdbcCompactionPageAuthority(dataSource);
        assertEquals(settled, reopened.load(page.cursor()).orElseThrow());
        assertEquals(settled, reopened.issue(page));
        assertEquals(settled, reopened.settleAfterDrains(issued.issued(), List.of()));
    }

    @Test
    void nonEmptyIssueReusesAttemptIdentityAfterRestart() {
        var cursor = createPage().cursor();
        var scope = new CompactionPlan.Scope("b".repeat(64), "c".repeat(64), OptionalInt.empty());
        var group = new CompactionPlan.Group(0, scope, "d".repeat(64), "inventory-0", 1, 10, 10);
        var page = new CompactionPlanPage(cursor, List.of(group), Optional.empty());
        var issued = authority.issue(page);
        assertEquals(1, issued.issued().attempts().size());
        assertTrue(issued.settled().isEmpty());
        var reopened = new JdbcCompactionPageAuthority(dataSource);
        assertEquals(issued, reopened.load(cursor).orElseThrow());
        assertEquals(issued, reopened.issue(page));
    }

    @Test
    void conflictingPageCannotReplaceOriginalIssuance() {
        var page = createPage();
        var state = authority.issue(page);
        var scope = new CompactionPlan.Scope("b".repeat(64), "c".repeat(64), OptionalInt.empty());
        var group = new CompactionPlan.Group(0, scope, "d".repeat(64), "inventory-0", 1, 10, 10);
        var conflict = new CompactionPlanPage(page.cursor(), List.of(group), Optional.empty());
        assertThrows(TableControlException.class, () -> authority.issue(conflict));
        assertEquals(state, authority.load(page.cursor()).orElseThrow());
    }

    private CompactionPlanPage createPage() {
        var source = TableVersionToken.of("ICEBERG", "uuid", "v1", "seq1", "schema1", "spec1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "holder", 1L, source.token());
        new JdbcTableControlMaintenanceStore(dataSource).createRun(new TableMaintenanceRun(run.runId(), run.tableId(),
                MaintenanceOperation.COMPACT, "MANUAL", MaintenanceRunState.RUNNING, source.token(), "", Map.of(),
                "holder", Instant.now(), null));
        var identity = new TableIdentity("ICEBERG", UUID.randomUUID().toString(), "/tmp/test", "schema");
        var budget = new CompactionPlan.Budget(100, 1000000, 100, 1000000000L, 2000000000L, 100, 1000000000L);
        var plan = new CompactionPlan(run, identity, source, "a".repeat(64), budget);
        return new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan), List.of(), Optional.empty());
    }
}
