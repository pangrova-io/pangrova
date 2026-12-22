package org.pangrova.persistence.table.postgresql.maintenance;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
    void postgresJsonNumberCannotCoerceTheOriginalLeaseEpochWhenDecoded() throws Exception {
        var page = createPage();
        var issued = authority.issue(page);
        try (var connection = dataSource.getConnection(); var query = connection.prepareStatement(
                "SELECT jsonb_set(page_content, '{cursor,plan,run,epoch}', '1.5'::jsonb)::text, "
                        + "page_content#>>'{cursor,plan,run,epoch}', settled_at FROM compaction_pages WHERE run_id=?")) {
            query.setObject(1, page.cursor().plan().run().runId());
            try (var stored = query.executeQuery()) {
                assertTrue(stored.next());
                String fractional = stored.getString(1);
                assertThrows(IllegalArgumentException.class, () ->
                        org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec.fromJson(fractional));
                assertEquals(Long.toString(page.cursor().plan().run().epoch()), stored.getString(2));
                assertEquals(null, stored.getTimestamp(3));
                assertFalse(stored.next());
            }
        }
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

    @Test
    void preparationSealsOnlyAfterItsExactDurablePredecessor() {
        verifyPreparedPrefix(dataSource);
    }

    @Test
    void recoveryRoutingRequiresTheExactIssuedPage() throws SQLException {
        verifyRecoveryRoutingPage(dataSource);
    }

    static void verifyRecoveryRoutingPage(DataSource source) throws SQLException {
        var details = new java.util.HashMap<>(ConnectorMaintenanceRun.admission("tenant", "holder", 1L));
        details.put("compaction_execution", "WORKER");
        details.put("compaction_owner_id", "coordinator");
        details.put("compaction_owner_incarnation", "incarnation");
        details.put("compaction_execution_fence", "1");
        details.put("compaction_deadline_ms", Long.toString(Instant.now().plus(java.time.Duration.ofMinutes(5)).toEpochMilli()));
        var page = createPage(source, details);
        var run = page.cursor().plan().run();
        var authority = new JdbcCompactionPageAuthority(source);
        assertThrows(TableControlException.class, () -> authority.issue(page));
        try (var conn = source.getConnection();
                var lease = conn.prepareStatement("""
                INSERT INTO distributed_lease(lease_key,holder_id,epoch,acquired_at,expires_at,version)
                VALUES(?,'holder',1,clock_timestamp(),clock_timestamp()+interval '5 minutes',1)
                """);
                var anchor = conn.prepareStatement("""
                INSERT INTO execution_anchor(execution_id,owner_id,owner_incarnation,fencing_token,acquired_at,expires_at)
                VALUES(?,'coordinator','incarnation',1,clock_timestamp(),clock_timestamp()+interval '5 minutes')
                """)) {
            lease.setString(1, "table-maintenance:" + run.tableId());
            lease.executeUpdate();
            assertThrows(TableControlException.class, () -> authority.issue(page));
            anchor.setString(1, run.runId().toString());
            anchor.executeUpdate();
        }
        var history = new JdbcTableControlMaintenanceStore(source);
        assertFalse(history.hasWorkerCompactionPage(run.tableId(), "tenant", run.runId()));
        new JdbcCompactionPageAuthority(source).issue(page);
        assertTrue(history.hasWorkerCompactionPage(run.tableId(), "tenant", run.runId()));
        assertFalse(history.hasWorkerCompactionPage(run.tableId(), "different", run.runId()));
        assertFalse(history.hasWorkerCompactionPage(UUID.randomUUID(), "tenant", run.runId()));
    }

    static void verifyPreparedPrefix(DataSource dataSource) {
        var authority = new JdbcCompactionPageAuthority(dataSource);
        var cursor = createPage(dataSource).cursor();
        var plan = cursor.plan();
        var next = new CompactionPlanPage.Cursor(plan, 1, Optional.of("exact-next"));
        var scope = new CompactionPlan.Scope("b".repeat(64), "c".repeat(64), OptionalInt.empty());
        var group0 = new CompactionPlan.Group(0, scope, "d".repeat(64), "inventory-0", 1, 10, 10);
        var group1 = new CompactionPlan.Group(1, scope, "e".repeat(64), "inventory-1", 1, 10, 10);
        var first = new CompactionPlanPage(cursor, List.of(group0), Optional.of(next));
        var last = new CompactionPlanPage(next, List.of(group1), Optional.empty());
        var preparation = authority.planPreparation(plan).orElseThrow();
        assertThrows(TableControlException.class, () -> preparation.append(last));
        preparation.append(first);
        var reopened = new JdbcCompactionPageAuthority(dataSource).planPreparation(plan).orElseThrow();
        assertThrows(TableControlException.class, () -> reopened.append(new CompactionPlanPage(
                new CompactionPlanPage.Cursor(plan, 1, Optional.of("different-next")), List.of(group1),
                Optional.empty())));
        reopened.appendWindow(List.of(first, last));
        assertTrue(reopened.sealed());
        assertEquals(last, reopened.page(next));
        reopened.appendWindow(List.of(first, last));
    }

    @Test
    void preparationMustBelongToTheOriginalTableVersionAndRecordedLease() {
        verifyPreparedRunAdmission(dataSource);
    }

    static void verifyPreparedRunAdmission(DataSource source) {
        var cursor = createPage(source, ConnectorMaintenanceRun.admission("tenant", "holder", 1L)).cursor();
        var original = cursor.plan();
        var run = original.run();
        assertRejectedPreparedRun(source, original, new ConnectorMaintenanceRun(
                UUID.randomUUID(), run.runId(), run.holder(), run.epoch(), run.versionBefore()));
        assertRejectedPreparedRun(source, original, new ConnectorMaintenanceRun(
                run.tableId(), run.runId(), run.holder(), run.epoch() + 1, run.versionBefore()));
        var preparation = new JdbcCompactionPageAuthority(source).planPreparation(original).orElseThrow();
        preparation.append(new CompactionPlanPage(cursor, List.of(), Optional.empty()));
        assertTrue(preparation.sealed());
    }

    private static void assertRejectedPreparedRun(DataSource source, CompactionPlan original,
            ConnectorMaintenanceRun different) {
        var proposed = new CompactionPlan(different, original.table(), original.source(),
                original.fingerprint(), original.budget());
        var candidate = new CompactionPlanPage(CompactionPlanPage.Cursor.start(proposed), List.of(), Optional.empty());
        assertThrows(TableControlException.class, () ->
                new JdbcCompactionPageAuthority(source).planPreparation(proposed).orElseThrow().append(candidate));
    }

    @Test
    void exactRunAdmissionIsRecheckedBeforeIssuanceAndSettlement() throws Exception {
        verifyPageWriteAdmission(dataSource);
    }

    static void verifyPageWriteAdmission(DataSource source) throws SQLException {
        var page = createPage(source, ConnectorMaintenanceRun.admission("tenant", "holder", 1L));
        var plan = page.cursor().plan();
        var run = plan.run();
        var store = new JdbcCompactionPageAuthority(source);
        var different = new ConnectorMaintenanceRun(run.tableId(), run.runId(), run.holder(),
                run.epoch() + 1, run.versionBefore());
        var invalid = new CompactionPlan(different, plan.table(), plan.source(), plan.fingerprint(), plan.budget());
        assertThrows(TableControlException.class, () -> store.issue(
                new CompactionPlanPage(CompactionPlanPage.Cursor.start(invalid), List.of(), Optional.empty())));
        var issued = store.issue(page);
        updateAdmittedEpoch(source, run.runId(), "2");
        assertThrows(TableControlException.class, () -> store.issue(page));
        assertThrows(TableControlException.class, () -> store.settleAfterDrains(issued.issued(), List.of()));
        assertTrue(store.load(page.cursor()).orElseThrow().settled().isEmpty());
        updateAdmittedEpoch(source, run.runId(), "1");
        assertEquals(Optional.of(List.of()), store.settleAfterDrains(issued.issued(), List.of()).settled());
    }

    private static void updateAdmittedEpoch(DataSource source, UUID run, String epoch) throws SQLException {
        try (var connection = source.getConnection();
                var statement = connection.prepareStatement("""
                        UPDATE table_control_maintenance_run
                        SET details=jsonb_set(details,'{lease_epoch}',to_jsonb(?::text)) WHERE run_id=?
                        """)) {
            statement.setString(1, epoch);
            statement.setObject(2, run);
            assertEquals(1, statement.executeUpdate());
        }
    }

    @Test
    void terminalRunRetiresOnlyUnissuedPreparedMetadata() throws Exception {
        verifyPreparedRetirement(dataSource);
    }

    static void verifyPreparedRetirement(DataSource dataSource) throws SQLException {
        var authority = new JdbcCompactionPageAuthority(dataSource);
        var cursor = createPage(dataSource).cursor();
        var plan = cursor.plan();
        var scope = new CompactionPlan.Scope("b".repeat(64), "c".repeat(64), OptionalInt.empty());
        var next = new CompactionPlanPage.Cursor(plan, 1, Optional.of("next"));
        var first = new CompactionPlanPage(cursor, List.of(new CompactionPlan.Group(
                0, scope, "d".repeat(64), "inventory-0", 1, 10, 10)), Optional.of(next));
        var last = new CompactionPlanPage(next, List.of(new CompactionPlan.Group(
                1, scope, "e".repeat(64), "inventory-1", 1, 10, 10)), Optional.empty());
        var preparation = authority.planPreparation(plan).orElseThrow();
        preparation.appendWindow(List.of(first, last));
        assertTrue(preparation.sealed());
        var issued = authority.issue(first);
        assertEquals(first, issued.issued().page());
        var history = new JdbcTableControlMaintenanceStore(dataSource);
        var running = history.findRun(plan.run().runId()).orElseThrow();
        history.applyTerminalTransition(new MaintenanceRunTransition(running,
                running.finished(MaintenanceRunState.FAILED, running.versionBefore(),
                        Map.of("reason", "ordinary pre-stage termination"), Instant.now())));
        assertEquals(issued, new JdbcCompactionPageAuthority(dataSource).load(cursor).orElseThrow());
        try (var conn = dataSource.getConnection(); var query = conn.prepareStatement("""
                SELECT count(*) FROM compaction_prepared_plan_pages WHERE run_id=?
                """)) {
            query.setObject(1, plan.run().runId());
            try (var rows = query.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(0, rows.getLong(1));
            }
        }
    }

    @Test
    void reopensOnePageAndItsOrderedAttemptsWithOneQuery() {
        verifySingleQueryReopen(dataSource);
    }

    static void verifySingleQueryReopen(DataSource source) {
        var store = new JdbcCompactionPageAuthority(source);
        var empty = createPage(source);
        var pending = store.issue(empty);
        requireOneQuery(source, pending);
        var settled = store.settleAfterDrains(pending.issued(), List.of());
        requireOneQuery(source, settled);

        var cursor = createPage(source).cursor();
        var scope = new CompactionPlan.Scope("b".repeat(64), "c".repeat(64), OptionalInt.empty());
        var groups = java.util.stream.IntStream.range(0, 16).mapToObj(index -> new CompactionPlan.Group(index,
                scope, Sha256Digests.sha256Hex("inventory-" + index), "inventory-" + index, 1, 10, 10)).toList();
        var next = new CompactionPlanPage.Cursor(cursor.plan(), groups.size(), Optional.of("next"));
        var page = new CompactionPlanPage(cursor, groups, Optional.of(next));
        var issued = store.issue(page);
        requireOneQuery(source, issued);
        assertEquals(issued, store.issue(page));
    }

    private static void requireOneQuery(DataSource source,
            org.pangrova.table.api.maintenance.CompactionPageAuthority.State expected) {
        var calls = new AtomicInteger();
        var observed = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, args) -> {
                    var result = invoke(source, method, args);
                    if (!(result instanceof Connection connection)) return result;
                    return Proxy.newProxyInstance(Connection.class.getClassLoader(),
                            new Class<?>[] {Connection.class}, (jdbc, operation, values) -> {
                                if ("prepareStatement".equals(operation.getName())) calls.incrementAndGet();
                                return invoke(connection, operation, values);
                            });
                });
        var cursor = expected.issued().page().cursor();
        assertEquals(expected, new JdbcCompactionPageAuthority(observed).load(cursor).orElseThrow());
        assertEquals(1, calls.get());
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] arguments)
            throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private CompactionPlanPage createPage() {
        return createPage(dataSource);
    }

    private static CompactionPlanPage createPage(DataSource dataSource) {
        return createPage(dataSource, Map.of());
    }

    private static CompactionPlanPage createPage(DataSource dataSource, Map<String, String> details) {
        var source = TableVersionToken.of("ICEBERG", "uuid", "v1", "seq1", "schema1", "spec1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "holder", 1L, source.token());
        new JdbcTableControlMaintenanceStore(dataSource).createRun(new TableMaintenanceRun(run.runId(), run.tableId(),
                MaintenanceOperation.COMPACT, "MANUAL", MaintenanceRunState.RUNNING, source.token(), "", details,
                "holder", Instant.now(), null));
        var identity = new TableIdentity("ICEBERG", UUID.randomUUID().toString(), "/tmp/test", "schema");
        var budget = new CompactionPlan.Budget(100, 1000000, 100, 1000000000L, 2000000000L, 100, 1000000000L);
        var plan = new CompactionPlan(run, identity, source, "a".repeat(64), budget);
        return new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan), List.of(), Optional.empty());
    }
}
