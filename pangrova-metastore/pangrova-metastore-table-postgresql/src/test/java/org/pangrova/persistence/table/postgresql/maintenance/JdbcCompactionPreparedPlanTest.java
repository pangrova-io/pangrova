package org.pangrova.persistence.table.postgresql.maintenance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.table.api.exception.TableControlException;

import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JdbcCompactionPreparedPlanTest {
    @Test
    void aNewPageMustMatchTheExactNextCursorOfItsDurableTail() {
        var source = TableVersionToken.of("PAIMON", "uuid", "v1", "seq1", "schema1", "spec1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "holder", 1L, source.token());
        var table = new TableIdentity("PAIMON", UUID.randomUUID().toString(), "/tmp/table", "schema");
        var budget = new CompactionPlan.Budget(2, 128, 8, 1_024L, 256L, 4, 2_048L);
        var plan = new CompactionPlan(run, table, source, "a".repeat(64), budget);
        var first = CompactionPlanPage.Cursor.start(plan);
        var next = new CompactionPlanPage.Cursor(plan, 1, Optional.of("original-next"));
        var scope = new CompactionPlan.Scope("b".repeat(64), "c".repeat(64), OptionalInt.of(0));
        var group = new CompactionPlan.Group(0, scope, "d".repeat(64), "inventory-0", 1, 10, 10);
        var tail = new CompactionPlanPage(first, List.of(group), Optional.of(next));

        assertDoesNotThrow(() -> JdbcCompactionPreparedPlan.requireExtension(first, Optional.empty()));
        assertThrows(TableControlException.class, () -> JdbcCompactionPreparedPlan.requireExtension(
                next, Optional.empty()));
        assertDoesNotThrow(() -> JdbcCompactionPreparedPlan.requireExtension(next, Optional.of(tail)));
        var changed = new CompactionPlanPage.Cursor(plan, 1, Optional.of("different-next"));
        assertThrows(TableControlException.class, () -> JdbcCompactionPreparedPlan.requireExtension(
                changed, Optional.of(tail)));
        var terminal = new CompactionPlanPage(first, List.of(group), Optional.empty());
        assertThrows(TableControlException.class, () -> JdbcCompactionPreparedPlan.requireExtension(
                next, Optional.of(terminal)));

        var window = new HashMap<Long, CompactionPlanPage>();
        JdbcCompactionPreparedPlan.addWindowPage(window, first, 1, 0, tail);
        assertEquals(tail, window.get(0L));
        assertThrows(TableControlException.class,
                () -> JdbcCompactionPreparedPlan.addWindowPage(window, first, 1, 0, tail));
        assertThrows(TableControlException.class,
                () -> JdbcCompactionPreparedPlan.addWindowPage(window, first, 1, 1, tail));
        assertThrows(TableControlException.class,
                () -> JdbcCompactionPreparedPlan.addWindowPage(window, next, 2, 0, tail));
        assertEquals(1, window.size());
    }
}
