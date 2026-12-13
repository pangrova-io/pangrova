package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRetainedReadHolds;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Public SQL, original JDBC Iceberg retention, Native execution and scheduled publication. */
@E2ETest
class IndependentContinuousQueryRetainedFullE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String SOURCE = "spec_catalog.default.cq_original_source";
    private static final String LOGICAL = "spec_catalog.default.cq_original_full";

    @Test
    void scheduledFullRefreshKeepsAndReleasesEachOriginalSnapshot() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog(); // official JDBC catalog with a local warehouse
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (17)", FLIGHT);
                processes.query("CREATE CONTINUOUS QUERY " + LOGICAL
                        + " REFRESH EVERY 'PT20S' AS SELECT id FROM " + SOURCE, FLIGHT);
                var db = processes.metadataDataSource();
                var repository = new JdbcMaterializationRepository(db);
                var object = MaterializationId.parse(ProcessSecurityAuthority.TENANT + "/" + LOGICAL);
                var initial = repository.findPublishedGeneration(object).orElseThrow();
                requireOriginalFull(db, initial);
                assertThat(rows(processes, LOGICAL)).containsExactly(17L);

                processes.command("INSERT INTO " + SOURCE + " VALUES (23)", FLIGHT);
                var observed = new AtomicReference<Generation>();
                await("scheduled original FULL publication after source advance").pollInterval(Duration.ofSeconds(2))
                        .atMost(Duration.ofMinutes(3)).untilAsserted(() -> {
                            var current = repository.findPublishedGeneration(object).orElseThrow();
                            assertThat(current.id()).isNotEqualTo(initial.id());
                            assertThat(current.sourceVector()).isNotEqualTo(initial.sourceVector());
                            assertThat(repository.findAttempt(current.producingAttempt()).orElseThrow().trigger())
                                    .isEqualTo(TriggerKind.SCHEDULED);
                            assertThat(rows(processes, LOGICAL)).containsExactly(17L, 23L);
                            requireOriginalFull(db, current);
                            observed.set(current);
                        });
                processes.query("ALTER DYNAMIC TABLE " + LOGICAL + " SUSPEND", FLIGHT);
                assertThat(ProcessMaterializationOracle.assertPublished(processes, LOGICAL, "FULL",
                        null, 17L, 23L)).isEqualTo(observed.get().id().value());
                await("positive release of both original FULL role owners").pollInterval(Duration.ofSeconds(2))
                        .atMost(Duration.ofMinutes(2)).untilAsserted(() -> {
                            assertThat(released(db, initial.producingAttempt())).isTrue();
                            assertThat(released(db, observed.get().producingAttempt())).isTrue();
                        });
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("CQ diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = RefreshKind.class, names = {"INCREMENTAL_APPEND_ONLY", "INCREMENTAL_PARTITION_REPLACE"})
    void namedIntervalRefreshesThePublishedFullAndKeepsEveryOccurrence(RefreshKind kind) throws Exception {
        String logical = "spec_catalog.default.dt_original_interval";
        try (var processes = new IndependentLocalProcesses()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                String partition = kind == RefreshKind.INCREMENTAL_PARTITION_REPLACE ? " PARTITIONED BY (id)" : "";
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)" + partition, FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (17), (19)", FLIGHT);
                processes.query("CREATE DYNAMIC TABLE " + logical
                        + " REFRESH_MODE = FULL AS SELECT id FROM " + SOURCE, FLIGHT);
                var db = processes.metadataDataSource();
                var repository = new JdbcMaterializationRepository(db);
                var object = MaterializationId.parse(ProcessSecurityAuthority.TENANT + "/" + logical);
                var initial = repository.findPublishedGeneration(object).orElseThrow();
                requireOriginalFull(db, initial);
                processes.query("ALTER DYNAMIC TABLE " + logical + " SET REFRESH_MODE = INCREMENTAL"
                        + " INCREMENTAL_STRATEGY = " + kind.strategyId().value(), FLIGHT);
                var base = repository.findPublishedGeneration(object).orElseThrow();
                assertThat(base.id()).isNotEqualTo(initial.id());
                requireOriginalFull(db, base);
                assertThat(repository.findObject(object).orElseThrow().incrementalStrategy())
                        .contains(kind.strategyId());
                processes.command("INSERT INTO " + SOURCE + " VALUES (17), (23)", FLIGHT);
                processes.query("ALTER DYNAMIC TABLE " + logical + " REFRESH", FLIGHT);
                var result = repository.findPublishedGeneration(object).orElseThrow();
                assertThat(result.refreshKind()).isEqualTo(kind);
                assertThat(result.baseGeneration()).contains(base.id());
                assertThat(rows(processes, logical)).containsExactly(17L, 17L, 19L, 23L);
                requireOriginalInterval(db, result, base);
                assertThat(ProcessMaterializationOracle.assertPublished(processes, logical, kind.name(),
                        base.id().value(), 17L, 17L, 19L, 23L)).isEqualTo(result.id().value());
                await("release of each original interval role owner").atMost(Duration.ofMinutes(2))
                        .untilAsserted(() -> assertThat(released(db, result.producingAttempt())).isTrue());
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Interval diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void requireOriginalInterval(DataSource db, Generation result, Generation base) {
        var retained = new JdbcMaterializationRetainedReadHolds(db).find(result.producingAttempt())
                .orElseThrow().reservation();
        assertThat(retained.scope().roles()).containsExactlyInAnyOrder(
                RetainedReadRole.TARGET, RetainedReadRole.BEFORE, RetainedReadRole.BASE_PHYSICAL);
        var owner = retained.scope().base().orElseThrow();
        assertThat(owner.generation()).isEqualTo(base.id());
        assertThat(owner.producingAttempt()).isEqualTo(base.producingAttempt());
        var before = retained.selection(RetainedReadRole.BEFORE);
        var target = retained.selection(RetainedReadRole.TARGET);
        assertThat(before.source()).isEqualTo(target.source());
        assertThat(before.snapshot().snapshotToken()).isEqualTo(
                base.sourceVector().snapshots().get(before.source()).snapshotToken());
        assertThat(target.snapshot().snapshotToken()).isEqualTo(
                result.sourceVector().snapshots().get(target.source()).snapshotToken())
                .isNotEqualTo(before.snapshot().snapshotToken());
        var physical = retained.selection(RetainedReadRole.BASE_PHYSICAL).source();
        assertThat(physical.catalog()).isEqualTo(base.physicalTable().catalog());
        assertThat(physical.schema()).isEqualTo(base.physicalTable().schema());
        assertThat(physical.table()).isEqualTo(base.physicalTable().table());
    }

    private static void requireOriginalFull(DataSource db, Generation generation) {
        assertThat(generation.refreshKind()).isEqualTo(RefreshKind.FULL);
        assertThat(generation.baseGeneration()).isEmpty();
        var record = new JdbcMaterializationRetainedReadHolds(db).find(generation.producingAttempt()).orElseThrow();
        var retained = record.reservation();
        assertThat(retained.scope().roles()).containsExactly(RetainedReadRole.TARGET);
        var target = retained.selection(RetainedReadRole.TARGET);
        assertThat(generation.sourceVector().snapshots()).containsExactlyEntriesOf(
                java.util.Map.of(target.source(), target.snapshot()));
    }

    private static boolean released(DataSource db, AttemptId attempt) throws Exception {
        try (var c = db.getConnection(); var q = c.prepareStatement(
                """
                SELECT count(*)
                FROM materialization.retained_read_release_completions c
                WHERE c.attempt_id = ? AND NOT EXISTS (
                    SELECT 1 FROM materialization.retained_read_holds h
                    LEFT JOIN materialization.retained_read_releases r
                      ON r.attempt_id = h.attempt_id AND r.role = h.role
                    WHERE h.attempt_id = c.attempt_id AND
                          (r.state IS DISTINCT FROM 'RELEASED' OR r.confirmed_at IS NULL
                           OR r.terminal_event_id IS DISTINCT FROM c.terminal_event_id)
                )
                """)) {
            q.setObject(1, attempt.value());
            try (var rows = q.executeQuery()) {
                return rows.next() && rows.getLong(1) == 1;
            }
        }
    }

    private static List<Long> rows(IndependentLocalProcesses processes, String table) throws Exception {
        try (var c = processes.openJdbc(); var q = c.createStatement();
                var rows = q.executeQuery("SELECT id FROM " + table + " ORDER BY id")) {
            var result = new ArrayList<Long>();
            while (rows.next()) result.add(rows.getLong(1));
            return List.copyOf(result);
        }
    }
}
