package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.testing.integration.e2e.speculation.ProcessMaterializationOracle.AggregateRow;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.math.BigDecimal;
import java.util.List;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import org.pangrova.common.crypto.Sha256Digests;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;
import static org.pangrova.testing.integration.e2e.speculation.ProcessMaterializationOracle.assertAggregatePublished;
import static org.pangrova.testing.integration.e2e.speculation.ProcessMaterializationOracle.assertPublished;

/** Uses the packaged SQL roles without installing any materialization handlers in the fixture. */
@E2ETest
@Isolated
class IndependentMaterializationProcessesE2ETest extends ContainerTestBase {
    private static final Logger LOG = LoggerFactory.getLogger(IndependentMaterializationProcessesE2ETest.class);
    private static final String SOURCE = "spec_catalog.default.source_rows";
    private static final String DYNAMIC = "spec_catalog.default.retained_rows";
    private static final String VIEW = "spec_catalog.default.dependent_rows";

    @Test
    void originalAppendOnlyRefreshBindsBothSnapshotsAndThePublishedBase() throws Exception {
        appendOnlyFrom(false);
    }

    @Test
    void emptyAppendOnlyDeclarationAdvancesToFirstFullThenRealIncremental() throws Exception {
        appendOnlyFrom(true);
    }

    private void appendOnlyFrom(boolean emptyDeclaration) throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses()) {
            try {
                IndependentMaterializationFixture.start(processes, storage, SOURCE, "id");
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)", GRPC_TLS);
                var append = "INSERT INTO " + SOURCE + " VALUES (2), (2), (7)";
                if (!emptyDeclaration) {
                    processes.command(append, GRPC_TLS);
                    processes.requireMaterializationSources();
                }
                processes.query("CREATE DYNAMIC TABLE " + DYNAMIC
                        + " REFRESH_MODE = INCREMENTAL INCREMENTAL_STRATEGY = APPEND_ONLY AS SELECT id FROM "
                        + SOURCE, GRPC_TLS);
                if (emptyDeclaration) {
                    var empty = assertPublished(processes, DYNAMIC, "FULL", null);
                    var original = processes.materializationRetained(DYNAMIC, empty).selection(1);
                    assertThat(original.snapshot()).isEmpty();
                    assertThat(original.headRevision()).isEqualTo(1L);
                    processes.command(append, GRPC_TLS);
                    processes.requireMaterializationSources();
                    assertThat(processes.publication(DYNAMIC).orElseThrow().active().orElseThrow().id()).isEqualTo(empty);
                    processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
                    var published = processes.publication(DYNAMIC).orElseThrow().active().orElseThrow().id();
                    assertThat(published).isNotEqualTo(empty);
                    var selected = processes.materializationRetained(DYNAMIC, published).selection(1);
                    assertThat(selected.tableUuid()).isEqualTo(original.tableUuid());
                    assertThat(selected.headRevision()).isEqualTo(2L);
                }
                var first = assertPublished(processes, DYNAMIC, "FULL", null, 2L, 2L, 7L);
                var physical = processes.materializationPhysical(DYNAMIC, first).generation();
                var prior = processes.materializationRetained(DYNAMIC, first).selection(1);
                assertThat(prior.snapshot()).isPresent();
                processes.command("INSERT INTO " + SOURCE + " VALUES (7), (11)", GRPC_TLS);
                processes.requireMaterializationSources();
                assertThat(processes.publication(DYNAMIC).orElseThrow().active().orElseThrow().id()).isEqualTo(first);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
                var next = assertPublished(processes, DYNAMIC, "INCREMENTAL_APPEND_ONLY", first, 2L, 2L, 7L, 7L, 11L);
                assertThat(next).isNotEqualTo(first);
                var retained = processes.materializationRetained(DYNAMIC, next);
                var before = retained.selection(2);
                var target = retained.selection(1);
                assertThat(before.tableUuid()).isEqualTo(prior.tableUuid()).isEqualTo(target.tableUuid());
                assertThat(before.snapshot()).isEqualTo(prior.snapshot()).isNotEqualTo(target.snapshot());
                assertThat(before.headSha256()).isEqualTo(prior.headSha256());
                assertThat(before.proofSha256()).isEqualTo(prior.proofSha256());
                assertThat(before.metadata()).isEqualTo(prior.metadata());
                assertThat(target.headRevision()).isEqualTo(Math.incrementExact(prior.headRevision()));
                assertThat(retained.selection(3).tableUuid()).isEqualTo(physical.tableUuid());
                assertThat(retained.selection(3).snapshot()).contains(physical.nativeSnapshot());

                var unchanged = processes.executeSql("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
                assertThat(unchanged.exitCode()).isNotZero();
                assertThat(unchanged.errors() + unchanged.output()).contains(
                        org.pangrova.common.enums.PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE.getCode());
                assertThat(processes.publication(DYNAMIC).orElseThrow().active().orElseThrow().id()).isEqualTo(next);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Append-only materialization diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void incrementalRefreshAfterRestartPreservesTheDependentHeadUntilPublication() throws Exception {
        try (var storage=new IndependentStageStorage();var processes = new IndependentLocalProcesses()) {
            try {
                IndependentMaterializationFixture.start(processes, storage, SOURCE, "id");
                verifyRefresh(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Materialization diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void keyedViewAndSnapshotCdcUseTheSameOriginalSourceAndSurviveCoordinatorRestart() throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses()) {
            try {
                IndependentMaterializationFixture.start(processes, storage, SOURCE, "id", "region", "amount");
                processes.command("CREATE TABLE " + SOURCE
                        + " (id BIGINT, region VARCHAR, amount BIGINT, PRIMARY KEY (id) NOT ENFORCED)", GRPC_TLS);
                var aggregate = " AS SELECT region, SUM(amount) AS total FROM " + SOURCE + " GROUP BY region";
                processes.query("CREATE DYNAMIC TABLE " + DYNAMIC + " REFRESH_MODE = CDC" + aggregate, GRPC_TLS);
                processes.query("CREATE MATERIALIZED VIEW " + VIEW
                        + " REFRESH_MODE = INCREMENTAL INCREMENTAL_STRATEGY = AFFECTED_KEY" + aggregate, GRPC_TLS);
                var emptyCdc = assertAggregatePublished(processes, DYNAMIC, "FULL", null, List.of());
                var emptyKeyed = assertAggregatePublished(processes, VIEW, "FULL", null, List.of());
                assertThat(processes.materializationRetained(DYNAMIC, emptyCdc).selection(1).snapshot()).isEmpty();
                assertThat(processes.materializationRetained(VIEW, emptyKeyed).selection(1).snapshot()).isEmpty();
                assertThat(processes.executeSql("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS).exitCode()).isNotZero();
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 'eu', 10), (2, 'us', 7)", GRPC_TLS);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
                processes.query("REFRESH MATERIALIZED VIEW " + VIEW, GRPC_TLS);
                var initial = List.of(new AggregateRow("eu", 10), new AggregateRow("us", 7));
                var cdcBase = processes.materializationPhysical(DYNAMIC,
                        assertAggregatePublished(processes, DYNAMIC, "FULL", null, initial));
                var keyedBase = processes.materializationPhysical(VIEW,
                        assertAggregatePublished(processes, VIEW, "FULL", null, initial));
                // One existing group changes, one is untouched and a nullable group appears.
                processes.command("INSERT INTO " + SOURCE + " VALUES (3, 'eu', 4), (4, NULL, 9)", GRPC_TLS);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
                var changed = List.of(new AggregateRow("eu", 14), new AggregateRow("us", 7), new AggregateRow(null, 9));
                var cdc = assertAggregatePublished(processes, DYNAMIC, "INCREMENTAL_CDC", cdcBase, changed);
                assertThat(assertAggregatePublished(processes, VIEW, "FULL", null, initial))
                        .isEqualTo(keyedBase.generation().generation());
                processes.query("REFRESH MATERIALIZED VIEW " + VIEW, GRPC_TLS);
                var keyed = assertAggregatePublished(processes, VIEW, "INCREMENTAL_AFFECTED_KEY", keyedBase, changed);
                // No new source head. Neither a full replacement nor a replay of the last interval is authorized.
                var refused = processes.executeSql("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
                assertThat(refused.exitCode()).isNotZero();
                assertThat(refused.errors() + refused.output()).contains(
                        org.pangrova.common.enums.PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE.getCode());
                processes.restartQueryCoordinator();
                assertThat(assertAggregatePublished(processes, DYNAMIC, "INCREMENTAL_CDC", cdcBase, changed))
                        .isEqualTo(cdc);
                assertThat(assertAggregatePublished(processes, VIEW, "INCREMENTAL_AFFECTED_KEY", keyedBase, changed))
                        .isEqualTo(keyed);
                // A second refresh must start from the first interval's TARGET, not the bootstrap.
                var cdcPrior = processes.materializationPhysical(DYNAMIC, cdc);
                processes.command("INSERT INTO " + SOURCE + " VALUES (5, 'us', 2)", GRPC_TLS);
                processes.requireMaterializationSources();
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
                assertThat(assertAggregatePublished(processes, DYNAMIC, "INCREMENTAL_CDC", cdcPrior,
                        List.of(new AggregateRow("eu", 14), new AggregateRow("us", 9), new AggregateRow(null, 9))))
                        .isNotEqualTo(cdc);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Keyed materialization diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void scheduledDownstreamRefreshReadsOnlyThePublishedUpstreamAfterRestart() throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses()) {
            try {
                processes.enableScheduledMaterializations();
                IndependentMaterializationFixture.start(processes, storage, SOURCE, "id");
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)", GRPC_TLS);
                processes.query("CREATE MATERIALIZED VIEW " + VIEW + " AS SELECT id FROM " + SOURCE, GRPC_TLS);
                var emptyUpstream = assertPublished(processes, VIEW, "FULL", null);
                // The private upstream has a real positive snapshot and no data files. The origin now has one
                // row, so neither bypassing that upstream nor reusing the origin's declaration can succeed.
                processes.command("INSERT INTO " + SOURCE + " VALUES (1)", GRPC_TLS);
                processes.query("CREATE DYNAMIC TABLE " + DYNAMIC
                        + " REFRESH_MODE = SNAPSHOT AS SELECT id FROM " + VIEW, GRPC_TLS);
                var emptyDownstream = assertPublished(processes, DYNAMIC, "FULL", null);
                processes.query("REFRESH MATERIALIZED VIEW " + VIEW, GRPC_TLS);
                var first = assertPublished(processes, VIEW, "FULL", null, 1L);
                assertThat(first).isNotEqualTo(emptyUpstream);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
                var original = assertPublished(processes, DYNAMIC, "FULL", null, 1L);
                assertThat(original).isNotEqualTo(emptyDownstream);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SET TARGET_LAG = 'PT10S'", GRPC_TLS);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SUSPEND", GRPC_TLS);
                processes.command("INSERT INTO " + SOURCE + " VALUES (2)", GRPC_TLS);
                processes.query("REFRESH MATERIALIZED VIEW " + VIEW, GRPC_TLS);
                var upstream = assertPublished(processes, VIEW, "FULL", null, 1L, 2L);
                assertThat(upstream).isNotEqualTo(first);
                // Reading through to the physical origin instead of the upstream pin would leak row 3.
                processes.command("INSERT INTO " + SOURCE + " VALUES (3)", GRPC_TLS);
                processes.restartQueryCoordinator();
                assertThat(assertPublished(processes, DYNAMIC, "FULL", null, 1L)).isEqualTo(original);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " RESUME", GRPC_TLS);
                Awaitility.await("scheduled downstream publication").atMost(Duration.ofSeconds(75))
                        .untilAsserted(() -> assertScheduledPublication(processes, original));
                assertThat(assertPublished(processes, DYNAMIC, "FULL", null, 1L, 2L)).isNotEqualTo(original);
                assertThat(assertPublished(processes, VIEW, "FULL", null, 1L, 2L)).isEqualTo(upstream);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Scheduled dependency diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void scheduledSnapshotCdcReusesThePublishedEndpointsAfterRestart() throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses()) {
            try {
                processes.enableScheduledMaterializations();
                IndependentMaterializationFixture.start(processes, storage, SOURCE, "id", "region", "amount");
                processes.command("CREATE TABLE " + SOURCE
                        + " (id BIGINT, region VARCHAR, amount BIGINT, PRIMARY KEY (id) NOT ENFORCED)", GRPC_TLS);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 'eu', 10), (2, 'us', 7)", GRPC_TLS);
                processes.query("CREATE DYNAMIC TABLE " + DYNAMIC + " REFRESH_MODE = CDC"
                        + " AS SELECT region, SUM(amount) AS total FROM " + SOURCE + " GROUP BY region", GRPC_TLS);
                var initial = List.of(new AggregateRow("eu", 10), new AggregateRow("us", 7));
                var original = assertAggregatePublished(processes, DYNAMIC, "FULL", null, initial);
                var base = processes.materializationPhysical(DYNAMIC, original);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SET TARGET_LAG = 'PT10S'", GRPC_TLS);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SUSPEND", GRPC_TLS);
                processes.command("INSERT INTO " + SOURCE + " VALUES (3, 'eu', 4), (4, NULL, 9)", GRPC_TLS);
                processes.restartQueryCoordinator();
                assertThat(assertAggregatePublished(processes, DYNAMIC, "FULL", null, initial)).isEqualTo(original);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " RESUME", GRPC_TLS);
                Awaitility.await("scheduled CDC publishes its original interval").atMost(Duration.ofSeconds(75))
                        .untilAsserted(() -> assertScheduledPublication(processes, original));
                var generation = assertAggregatePublished(processes, DYNAMIC, "INCREMENTAL_CDC", base,
                        List.of(new AggregateRow("eu", 14), new AggregateRow("us", 7), new AggregateRow(null, 9)));
                assertThat(generation).isNotEqualTo(original);
                assertThat(processes.materializationPhysical(DYNAMIC, generation).trigger()).isEqualTo("SCHEDULED");
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Scheduled CDC diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void scheduledRefreshAfterRestartPublishesTheFirstCommitOverAnEmptyGeneration() throws Exception {
        try (var storage=new IndependentStageStorage();var processes = new IndependentLocalProcesses()) {
            try {
                processes.enableScheduledMaterializations();
                IndependentMaterializationFixture.start(processes, storage, SOURCE, "id");
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)", GRPC_TLS);
                processes.query("CREATE DYNAMIC TABLE " + DYNAMIC
                        + " REFRESH_MODE = SNAPSHOT AS SELECT id FROM " + SOURCE, GRPC_TLS);
                var initial = assertPublished(processes, DYNAMIC, "FULL", null);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SET TARGET_LAG = 'PT10S'", GRPC_TLS);
                // No INSERT yet. This occurrence must use a leased empty-declaration proof,
                // never the foreground CREATE grant or an inferred empty data scan.
                Awaitility.await("scheduled refresh over an unchanged empty Iceberg declaration")
                        .atMost(Duration.ofSeconds(75)).untilAsserted(() -> assertScheduledPublication(processes, initial));
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SUSPEND", GRPC_TLS);
                var empty = assertPublished(processes, DYNAMIC, "FULL", null);
                assertThat(empty).isNotEqualTo(initial);
                assertThat(processes.materializationPhysical(DYNAMIC, empty).trigger()).isEqualTo("SCHEDULED");
                processes.command("INSERT INTO " + SOURCE + " VALUES (42), (42), (57)", GRPC_TLS);
                processes.restartQueryCoordinator();
                assertScheduledHistory(processes, initial);
                assertThat(assertPublished(processes, DYNAMIC, "FULL", null)).isEqualTo(empty);
                assertThat(processes.query("SHOW DYNAMIC TABLES", GRPC_TLS).output())
                        .contains(DYNAMIC, "SUSPENDED", "PT10S", empty.toString());
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " RESUME", GRPC_TLS);
                Awaitility.await("leader settles the durable scheduled refresh").atMost(Duration.ofSeconds(75))
                        .untilAsserted(() -> assertScheduledPublication(processes, empty));
                assertThat(assertPublished(processes, DYNAMIC, "FULL", null, 42L, 42L, 57L)).isNotEqualTo(empty);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Scheduled materialization diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void fullRefreshPreservesDecimalValuesAndPhysicalScaleAcrossGenerations() throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses()) {
            try {
                String suffix = Long.toHexString(System.nanoTime());
                String source = "spec_catalog.default.mv_amounts_" + suffix;
                String logical = "spec_catalog.default.mv_exact_" + suffix;
                IndependentMaterializationFixture.start(processes, storage, source, "id", "amount");
                processes.command("CREATE TABLE " + source + " (id BIGINT, amount DECIMAL(30,8))", GRPC_TLS);
                processes.command("INSERT INTO " + source + " VALUES (1, 12345678901234567890.12345678)", GRPC_TLS);
                processes.query("CREATE MATERIALIZED VIEW " + logical + " AS SELECT id, amount FROM " + source,
                        GRPC_TLS);
                try {
                    var original = new BigDecimal("12345678901234567890.12345678");
                    var originalRow = new ProcessMaterializationOracle.DecimalRow(1, original);
                    var first = ProcessMaterializationOracle.assertDecimalPublished(
                            processes, logical, "FULL", null, 30, 8, List.of(originalRow));
                    assertDecimalAmounts(processes, "SELECT amount FROM " + logical, original);
                    var firstPhysical = processes.materializationPhysical(logical, first);

                    processes.command("INSERT INTO " + source + " VALUES (2, -0.00000001), (3, NULL)", GRPC_TLS);
                    processes.query("REFRESH MATERIALIZED VIEW " + logical, GRPC_TLS);
                    var expected = List.of(originalRow,
                            new ProcessMaterializationOracle.DecimalRow(2, new BigDecimal("-0.00000001")),
                            new ProcessMaterializationOracle.DecimalRow(3, null));
                    var second = ProcessMaterializationOracle.assertDecimalPublished(
                            processes, logical, "FULL", null, 30, 8, expected);
                    assertThat(second).isNotEqualTo(first);
                    assertDecimalAmounts(processes, "SELECT amount FROM " + logical + " ORDER BY id",
                            original, new BigDecimal("-0.00000001"), null);
                    var secondPhysical = processes.materializationPhysical(logical, second);

                    // The original scenario checks both physical schemas only
                    // after publication has advanced, including the superseded generation.
                    ProcessMaterializationOracle.assertRetainedDecimalSchema(processes, firstPhysical, 30, 8);
                    ProcessMaterializationOracle.assertRetainedDecimalSchema(processes, secondPhysical, 30, 8);
                    processes.restartQueryCoordinator();
                    assertThat(ProcessMaterializationOracle.assertDecimalPublished(
                            processes, logical, "FULL", null, 30, 8, expected)).isEqualTo(second);
                } finally {
                    processes.query("DROP MATERIALIZED VIEW " + logical, GRPC_TLS);
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Decimal materialization diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void assertDecimalAmounts(IndependentLocalProcesses processes, String sql,
            BigDecimal... expected) throws java.sql.SQLException {
        var actual = new java.util.ArrayList<BigDecimal>();
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery(sql)) {
            while (rows.next()) {
                actual.add(rows.getBigDecimal("amount"));
            }
        }
        assertThat(actual).containsExactly(expected);
        for (var amount : actual) {
            if (amount != null) {
                assertThat(amount.scale()).isEqualTo(8);
            }
        }
    }

    private static void assertScheduledHistory(IndependentLocalProcesses processes, UUID retired) throws Exception {
        try (var connection = processes.openJdbc(); var statement = connection.createStatement()) {
            try (var rows = statement.executeQuery("SHOW MATERIALIZATION REFRESH HISTORY FOR " + DYNAMIC)) {
                boolean published = false;
                while (rows.next()) {
                    assertThat(rows.getString("object")).isEqualTo(DYNAMIC);
                    published |= "SCHEDULED".equals(rows.getString("trigger"))
                            && "PUBLISHED".equals(rows.getString("state"));
                }
                assertThat(published).isTrue();
            }
            try (var rows = statement.executeQuery("SHOW MATERIALIZATION GC HISTORY FOR " + DYNAMIC)) {
                int found = 0;
                while (rows.next()) {
                    assertThat(rows.getString("object")).isEqualTo(DYNAMIC);
                    if (retired.toString().equals(rows.getString("generation"))) {
                        assertThat(rows.getString("decision")).isEqualTo("DEFER");
                        assertThat(rows.getString("state")).isEqualTo("PENDING");
                        assertThat(rows.getString("evidence")).isNotBlank();
                        found++;
                    }
                }
                assertThat(found).isOne();
            }
        }
    }

    private static void assertScheduledPublication(IndependentLocalProcesses processes,UUID empty)throws Exception {
        var logical=processes.publication(DYNAMIC).orElseThrow();
        var capture=logical.active().orElseThrow();
        assertThat(capture.id()).isNotEqualTo(empty);
        var physical=processes.materializationPhysical(DYNAMIC,capture.id());
        var original=physical.wire();
        assertThat(original.getAttempt().getState()).isEqualTo("PUBLISHED");
        assertThat(physical.trigger()).isEqualTo("SCHEDULED");
        assertThat(original.hasSchedule()).isTrue();
        var schedule=original.getSchedule();
        assertThat(schedule.getPhase()).isEqualTo("ACTIVE");
        assertThat(schedule.hasLeaseExecutionId()).isFalse();
        assertThat(schedule.hasLastSuccess()).isTrue();
        assertThat(schedule.hasNextDue()).isTrue();
        assertThat(schedule.hasLastTerminalExecutionId()).isTrue();
        String execution=schedule.getLastTerminalExecutionId();
        // The occurrence digest determines a version-8 execution UUID. The hash
        // of that exact execution ID must also be the published generation.
        assertThat(UUID.fromString(execution).version()).isEqualTo(8);
        assertThat(UUID.fromString(execution).variant()).isEqualTo(2);
        var digest=ByteBuffer.wrap(Sha256Digests.sha256().digest(execution.getBytes(StandardCharsets.UTF_8)));
        assertThat(new UUID(digest.getLong(),digest.getLong())).isEqualTo(capture.id());
        assertThat(schedule.getConsecutiveFailures()).isZero();
        assertThat(schedule.hasTargetLagMs()).isTrue();
        assertThat(schedule.getTargetLagMs()).isEqualTo(10_000L);
        var published=capture.publishedAt();
        var due=instant(schedule.getNextDue());
        assertThat(instant(schedule.getLastSuccess())).isEqualTo(published);
        assertThat(instant(original.getAttempt().getUpdatedAt())).isEqualTo(published);
        assertThat(due).isEqualTo(published.plusSeconds(10));
        LOG.info("event=scheduled_materialization_verified queryId={} published={} due={}",execution,published,due);
    }

    private static Instant instant(org.pangrova.protocol.meta.v1.AnchorInstant value){
        return Instant.ofEpochSecond(value.getEpochSecond(),value.getNano());
    }

    private static void verifyRefresh(IndependentLocalProcesses processes) throws Exception {
        processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)", GRPC_TLS);
        processes.command("INSERT INTO " + SOURCE + " VALUES (2), (2), (7)", GRPC_TLS);
        processes.query("CREATE DYNAMIC TABLE " + DYNAMIC
                + " REFRESH_MODE = AUTO AS SELECT id FROM " + SOURCE, GRPC_TLS);
        var original = assertPublished(processes, DYNAMIC, "FULL", null, 2L, 2L, 7L);
        processes.query("CREATE MATERIALIZED VIEW " + VIEW + " AS SELECT id FROM " + DYNAMIC, GRPC_TLS);
        var dependent = assertPublished(processes, VIEW, "FULL", null, 2L, 2L, 7L);

        processes.restartQueryCoordinator();
        try (var connection = processes.openJdbc();
                var statement = connection.createStatement();
                var result = statement.executeQuery("SHOW MATERIALIZATION DEPENDENCIES FOR " + VIEW)) {
            assertThat(result.next()).isTrue();
            assertThat(result.getString("downstream")).isEqualTo(VIEW);
            assertThat(result.getLong("downstream_definition_revision")).isPositive();
            assertThat(result.getString("upstream")).isEqualTo(DYNAMIC);
            assertThat(result.getString("kind")).isEqualTo("DIRECT");
            assertThat(result.next()).isFalse();
        }
        processes.command("INSERT INTO " + SOURCE + " VALUES (7), (11)", GRPC_TLS);
        processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
        assertThat(assertPublished(processes, DYNAMIC, "INCREMENTAL_APPEND_ONLY", original,
                2L, 2L, 7L, 7L, 11L)).isNotEqualTo(original);
        assertThat(assertPublished(processes, VIEW, "FULL", null, 2L, 2L, 7L)).isEqualTo(dependent);
        processes.query("REFRESH MATERIALIZED VIEW " + VIEW, GRPC_TLS);
        assertThat(assertPublished(processes, VIEW, "FULL", null, 2L, 2L, 7L, 7L, 11L)).isNotEqualTo(dependent);
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }
}
