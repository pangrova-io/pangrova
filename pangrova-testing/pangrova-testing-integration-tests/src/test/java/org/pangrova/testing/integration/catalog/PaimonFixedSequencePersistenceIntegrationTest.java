package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.paimon.PaimonFixedSequenceFixture;
import org.pangrova.persistence.table.postgresql.maintenance.CompactionPlanPageCodec;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Real, independent ordinary SDK processes and JDBC page persistence. This explicitly
 * does NOT exercise the retained production Worker/drain/publication authority.
 */
@Isolated
class PaimonFixedSequencePersistenceIntegrationTest {
    @TempDir Path directory;

    @Test
    @Timeout(180)
    void sameScopeGroupsRecoverActualReceiptsWithoutRestaging() throws Exception {
        exercise(MigratedPostgres.create(), directory);
    }

    static void exercise(DataSource db, Path directory) throws Exception {
        PaimonFixedSequenceFixture.create(directory);
        var plan = prepare(db, directory);
        var cursor = CompactionPlanPage.Cursor.start(plan);
        var store = new JdbcCompactionPageAuthority(db);
        var prepared = store.planPreparation(plan).orElseThrow();
        do {
            var page = prepared.page(cursor);
            var issued = store.issue(page).issued();
            var receipts = new ArrayList<CompactionStage.Receipt>();
            for (var attempt : issued.attempts()) {
                receipts.add(runStage(directory, page, attempt));
            }
            try (var verifier = PaimonFixedSequenceFixture.open(directory)) {
                verifier.verify(new PaimonFixedSequenceFixture.SdkPage(page, issued.attempts(), receipts));
            }
            // Every test-owned ordinary process has exited; this tests the JDBC
            // bytes and lifecycle only, never grants a retained Worker drain.
            var settled = store.settleAfterDrains(issued, receipts);
            store = new JdbcCompactionPageAuthority(db);
            var recovered = store.load(cursor).orElseThrow();
            assertThat(recovered).isEqualTo(settled);
            assertThat(store.issue(page)).isEqualTo(recovered);
            assertThat(store.settleAfterDrains(recovered.issued(), recovered.settled().orElseThrow()))
                    .isEqualTo(recovered);
            try (var verifier = PaimonFixedSequenceFixture.open(directory)) {
                verifier.verify(new PaimonFixedSequenceFixture.SdkPage(page, recovered.issued().attempts(),
                        recovered.settled().orElseThrow()));
            }
            if (page.next().isEmpty()) break;
            cursor = page.next().orElseThrow();
        } while (true);
        var states = new JdbcCompactionPageAuthority(db).loadWindow(CompactionPlanPage.Cursor.start(plan), 2);
        assertThat(states).hasSize(2);
        assertThat(states.stream().flatMap(s -> s.issued().attempts().stream())
                .map(CompactionStage.Attempt::attemptId).toList()).hasSize(4).doesNotHaveDuplicates();
        var pages = states.stream().map(state -> new PaimonFixedSequenceFixture.SdkPage(state.issued().page(),
                state.issued().attempts(), state.settled().orElseThrow())).toList();
        try (var reopened = PaimonFixedSequenceFixture.open(directory)) {
            reopened.commitAndCheck(pages);
        }
    }

    private static CompactionPlan prepare(DataSource db, Path directory) throws Exception {
        var budget = new CompactionPlan.Budget(2, 64 * 1024, 2, 16_000_000,
                1_000_000_000L, 2, 16_000_000);
        try (var planner = PaimonFixedSequenceFixture.open(directory)) {
            var source = planner.source();
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "fixture", 1, source.token());
            new JdbcTableControlMaintenanceStore(db).createRun(new TableMaintenanceRun(run.runId(), run.tableId(),
                    MaintenanceOperation.COMPACT, "MANUAL", MaintenanceRunState.RUNNING, source.token(), "",
                    Map.of(), "fixture", Instant.now(), null));
            var plan = planner.plan(run, budget);
            var preparation = new JdbcCompactionPageAuthority(db).planPreparation(plan).orElseThrow();
            var cursor = CompactionPlanPage.Cursor.start(plan);
            int pages = 0;
            for (;;) {
                var page = planner.page(cursor);
                assertThat(page.groups()).hasSize(2);
                assertThat(page.groups().get(0).scope()).isEqualTo(page.groups().get(1).scope());
                assertThat(page.groups()).allSatisfy(group -> assertThat(group.inputFiles()).isEqualTo(2));
                preparation.append(page);
                pages++;
                if (page.next().isEmpty()) break;
                cursor = page.next().orElseThrow();
            }
            assertThat(pages).isEqualTo(2);
            assertThat(preparation.sealed()).isTrue();
            return plan;
        }
    }

    private static CompactionStage.Receipt runStage(Path directory, CompactionPlanPage page,
            CompactionStage.Attempt attempt) throws Exception {
        long ordinal = attempt.group().ordinal();
        Path input = directory.resolve("page-" + ordinal + ".json");
        Path output = directory.resolve("receipt-" + ordinal + ".properties");
        Path args = directory.resolve("worker-" + ordinal + ".args");
        Path log = directory.resolve("worker-" + ordinal + ".log");
        Files.writeString(input, CompactionPlanPageCodec.toJson(page));
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Files.writeString(args, "-Xmx512m\n--add-opens=java.base/java.nio=ALL-UNNAMED\n-cp\n" + quote(cp)
                + "\n" + WorkerProcess.class.getName() + "\n" + quote(directory.toString()) + "\n"
                + quote(input.toString()) + "\n" + quote(output.toString()) + "\n" + ordinal + "\n"
                + attempt.attemptId() + "\n");
        var worker = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "@" + args).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertThat(worker.waitFor(60, TimeUnit.SECONDS)).as("ordinary SDK process terminated").isTrue();
            assertThat(worker.exitValue()).as(Files.readString(log)).isZero();
            var result = new Properties();
            try (var in = Files.newInputStream(output)) {
                result.load(in);
            }
            assertThat(result.getProperty("attempt")).isEqualTo(attempt.attemptId().toString());
            // Recovery below uses only the persisted page/receipts, not this temporary handoff.
            Files.delete(output);
            return CompactionPlanPageCodec.reconstructReceipt(attempt, result.getProperty("hash"),
                    result.getProperty("wire"), Integer.parseInt(result.getProperty("files")),
                    Long.parseLong(result.getProperty("bytes")));
        } finally {
            if (worker.isAlive()) {
                worker.destroyForcibly();
                assertThat(worker.waitFor(10, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static String quote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    /** Independent ordinary SDK test process, no persistence credentials or production Worker admission. */
    public static final class WorkerProcess {
        public static void main(String[] args) throws Exception {
            var directory = Path.of(args[0]);
            var page = CompactionPlanPageCodec.fromJson(Files.readString(Path.of(args[1])));
            long ordinal = Long.parseLong(args[3]);
            var group = page.groups().stream().filter(value -> value.ordinal() == ordinal).findFirst().orElseThrow();
            var attempt = CompactionPlanPageCodec.reconstructAttempt(page.cursor().plan(), group,
                    UUID.fromString(args[4]));
            CompactionStage.Receipt receipt;
            try (var worker = PaimonFixedSequenceFixture.open(directory)) {
                assertThat(worker.page(page.cursor())).isEqualTo(page);
                receipt = worker.stage(attempt);
            }
            var result = new Properties();
            result.setProperty("attempt", attempt.attemptId().toString());
            result.setProperty("hash", receipt.outputInventorySha256());
            result.setProperty("wire", receipt.receiptReference());
            result.setProperty("files", Integer.toString(receipt.outputFiles()));
            result.setProperty("bytes", Long.toString(receipt.outputBytes()));
            try (var out = Files.newOutputStream(Path.of(args[2]), java.nio.file.StandardOpenOption.CREATE_NEW)) {
                result.store(out, "ordinary SDK test stage result");
            }
        }
    }
}
