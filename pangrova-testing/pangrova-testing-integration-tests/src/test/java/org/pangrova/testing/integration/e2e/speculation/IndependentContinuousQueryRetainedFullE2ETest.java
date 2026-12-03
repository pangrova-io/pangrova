package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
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
                assertThat(rows(processes)).containsExactly(17L);

                processes.command("INSERT INTO " + SOURCE + " VALUES (23)", FLIGHT);
                var observed = new AtomicReference<Generation>();
                await("scheduled original FULL publication after source advance").pollInterval(Duration.ofSeconds(2))
                        .atMost(Duration.ofMinutes(3)).untilAsserted(() -> {
                            var current = repository.findPublishedGeneration(object).orElseThrow();
                            assertThat(current.id()).isNotEqualTo(initial.id());
                            assertThat(current.sourceVector()).isNotEqualTo(initial.sourceVector());
                            assertThat(repository.findAttempt(current.producingAttempt()).orElseThrow().trigger())
                                    .isEqualTo(TriggerKind.SCHEDULED);
                            assertThat(rows(processes)).containsExactly(17L, 23L);
                            requireOriginalFull(db, current);
                            observed.set(current);
                        });
                processes.query("ALTER DYNAMIC TABLE " + LOGICAL + " SUSPEND", FLIGHT);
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
                "SELECT count(*) FROM materialization.retained_read_release_completions WHERE attempt_id=?")) {
            q.setObject(1, attempt.value());
            try (var rows = q.executeQuery()) {
                return rows.next() && rows.getLong(1) == 1;
            }
        }
    }

    private static List<Long> rows(IndependentLocalProcesses processes) throws Exception {
        try (var c = processes.openJdbc(); var q = c.createStatement();
                var rows = q.executeQuery("SELECT id FROM " + LOGICAL + " ORDER BY id")) {
            var result = new ArrayList<Long>();
            while (rows.next()) result.add(rows.getLong(1));
            return List.copyOf(result);
        }
    }
}
