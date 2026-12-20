package org.pangrova.testing.integration.e2e.speculation;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.awaitility.Awaitility;
import org.pangrova.client.http.enums.QueryProfileSource;
import org.pangrova.client.jdbc.PangrovaStatement;
import org.pangrova.common.client.enums.ResultProtocol;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Managed SQL table in a shared filesystem catalog with JDBC schema evolution and an SDK retraction. */
final class IndependentPaimonEvolution {
    private static final Logger LOG = LoggerFactory.getLogger(IndependentPaimonEvolution.class);
    private static final String TABLE = "spec_catalog.default.evolved";
    private static final Identifier ID = Identifier.create("default", "evolved");
    private static final List<Value> INITIAL = List.of(
            new Value(1, 10, null), new Value(2, 20, null), new Value(3, 30, null));
    private static final List<Value> UPDATED = List.of(
            new Value(1, 11, 101L), new Value(3, 30, null), new Value(4, 40, 104L));

    private final java.util.Set<String> participating = new java.util.HashSet<>();

    private IndependentPaimonEvolution() {}

    private record Value(long id, long payload, Long score) {}
    private record Change(String kind, Value value) {}

    static void exercise(IndependentLocalProcesses processes) throws Exception {
        var experiment = new IndependentPaimonEvolution();
        experiment.verifyEvolution(processes);
        assertThat(experiment.participating).containsExactlyInAnyOrder("local-worker-1", "local-worker-2");
    }

    private void verifyEvolution(IndependentLocalProcesses processes) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        var warehouse = processes.warehouse().toString();
        processes.command("CREATE CATALOG spec_catalog WITH ('connector'='paimon', 'warehouse'='"
                + warehouse.replace("'", "''") + "')", ResultProtocol.GRPC_TLS);
        processes.command("CREATE SCHEMA IF NOT EXISTS spec_catalog.default", ResultProtocol.GRPC_TLS);
        processes.startSecondWorker();
        var path = new org.apache.paimon.fs.Path(warehouse);
        Snapshot original;
        Snapshot mixed;
        Snapshot compacted;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                var sdk = new FileSystemCatalog(new LocalFileIO(), path)) {
            sql.execute("CREATE TABLE " + TABLE + " (id BIGINT, payload BIGINT, PRIMARY KEY (id) NOT ENFORCED)"
                    + " WITH ('bucket'='1','file.format'='parquet','changelog-producer'='full-compaction')");
            sql.execute("INSERT INTO " + TABLE + " VALUES (1,10),(2,20)");
            sql.execute("INSERT INTO " + TABLE + " VALUES (3,30)");
            original = compact(processes, sql, sdk, 0);
            verifyRows(processes, sql, sdk, original, INITIAL, false);

            // The SQL declaration must evolve in place without rewriting the original snapshot.
            var prior = reopen(sdk);
            sql.execute("ALTER TABLE " + TABLE + " ADD COLUMN score BIGINT");
            var evolved = reopen(sdk);
            assertThat(evolved.uuid()).isEqualTo(prior.uuid());
            assertThat(evolved.latestSnapshot().orElseThrow().uuid()).isEqualTo(original.uuid());
            assertThat(evolved.schema().id()).isEqualTo(prior.schema().id() + 1);
            var fields = evolved.schema().fields();
            assertThat(fields).hasSize(3).startsWith(prior.schema().fields().get(0), prior.schema().fields().get(1));
            assertThat(fields.get(2).name()).isEqualTo("score");
            assertThat(fields.get(2).type()).isEqualTo(DataTypes.BIGINT());
            sql.execute("INSERT INTO " + TABLE + " VALUES (1,11,101),(4,40,104)");
            var appended = reopen(sdk).latestSnapshot().orElseThrow();
            assertThat(appended.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            assertThat(appended.schemaId()).isOne();
            assertThat(appended.totalRecordCount()).isEqualTo(5L);
            verifyRows(processes, sql, sdk, appended, List.of(
                    UPDATED.get(0), INITIAL.get(1), UPDATED.get(1), UPDATED.get(2)), false);

            // The SQL survivor rewrite would replace the old run. A real SDK tombstone keeps it
            // in the input to FULL_COMPACTION so its before image must reach the changelog.
            appendRetraction(processes, sdk);
            mixed = reopen(sdk).latestSnapshot().orElseThrow();
            assertThat(mixed.id()).isEqualTo(appended.id() + 1);
            assertThat(mixed.totalRecordCount()).isEqualTo(6L);
            assertThat(mixed.schemaId()).isOne();
            assertThat(mixed.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            verifyRows(processes, sql, sdk, mixed, UPDATED, false);
            compacted = compact(processes, sql, sdk, 1);
        }

        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                var sdk = new FileSystemCatalog(new LocalFileIO(), path)) {
            verifyRows(processes, sql, sdk, compacted, UPDATED, false);
            verifyRows(processes, sql, sdk, original, INITIAL, true);
            verifyRows(processes, sql, sdk, mixed, UPDATED, true);
            var table = reopen(sdk);
            assertThat(table.latestSnapshot().orElseThrow().uuid()).isEqualTo(compacted.uuid());
            assertThat(compacted.changelogRecordCount()).isEqualTo(4L);
            assertThat(read(table, compacted, ScanMode.CHANGELOG)).containsExactlyInAnyOrder(
                    new Change("UPDATE_BEFORE", INITIAL.get(0)), new Change("UPDATE_AFTER", UPDATED.get(0)),
                    new Change("DELETE", INITIAL.get(1)), new Change("INSERT", UPDATED.get(2)));
            var schemas = new ArrayList<Long>();
            try (var rows = sql.executeQuery("SELECT schema_id FROM " + TABLE + "$schemas")) {
                while (rows.next()) schemas.add(rows.getLong(1));
            }
            assertThat(schemas).containsExactlyInAnyOrder(0L, 1L);

            sql.execute("DELETE FROM " + TABLE + " WHERE id=4");
            var overwritten = reopen(sdk).latestSnapshot().orElseThrow();
            assertThat(overwritten.id()).isEqualTo(compacted.id() + 1);
            assertThat(overwritten.schemaId()).isOne();
            assertThat(overwritten.commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
            assertThat(overwritten.totalRecordCount()).isEqualTo(2L);
            assertThat(overwritten.deltaRecordCount()).isEqualTo(-1L);
            assertThat(overwritten.changelogManifestList()).isNull();
            verifyRows(processes, sql, sdk, overwritten, List.of(UPDATED.get(0), UPDATED.get(1)), false);
            verifyRows(processes, sql, sdk, compacted, UPDATED, true);
        }
    }

    private static void appendRetraction(IndependentLocalProcesses processes, FileSystemCatalog sdk) throws Exception {
        var builder = reopen(sdk).newBatchWriteBuilder();
        var spill = processes.warehouse().resolveSibling("sdk-retraction");
        try (var io = new IOManagerImpl(spill.toString());
                var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(io);
            writer.write(GenericRow.ofKind(RowKind.DELETE, 2L, 20L, null));
            commit.commit(writer.prepareCommit());
        }
    }

    private static FileStoreTable reopen(FileSystemCatalog sdk) throws Exception {
        sdk.invalidateTable(ID);
        return (FileStoreTable) sdk.getTable(ID);
    }

    private static Snapshot compact(IndependentLocalProcesses processes, Statement sql, FileSystemCatalog sdk,
            long schema) throws Exception {
        var before = reopen(sdk).latestSnapshot().orElseThrow();
        String input = analyze(sql, schema == 0 ? null : -1L);
        UUID run;
        Snapshot after;
        try (var rows = sql.executeQuery("COMPACT " + TABLE)) {
            assertThat(rows.next()).isTrue();
            run = UUID.fromString(rows.getString("maintenance_run_id"));
            assertThat(rows.getString("compaction_observation")).isEqualTo("COMMITTED");
            after = reopen(sdk).latestSnapshot().orElseThrow();
            assertThat(after.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
            assertThat(after.id()).isEqualTo(rows.getLong("committed_snapshot_id")).isGreaterThan(before.id());
            assertThat(after.uuid()).isEqualTo(rows.getString("committed_snapshot_uuid"));
            assertThat(after.commitUser()).isEqualTo(rows.getString("commit_user")).endsWith("_compact_" + run);
            assertThat(after.properties()).containsEntry("pangrova.compaction.source-uuid", before.uuid());
            assertThat(after.schemaId()).isEqualTo(schema);
            assertThat(rows.next()).isFalse();
        }
        String output = analyze(sql, 3L);
        assertThat(output).isNotBlank().isNotEqualTo(input);
        try (var db = processes.metadataDataSource().getConnection(); var query = db.prepareStatement("""
                SELECT version_before, version_after, actor, state FROM table_control_maintenance_run
                WHERE run_id=? AND operation='COMPACT' AND mode='MANUAL' AND finished_at IS NOT NULL
                """)) {
            query.setObject(1, run);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString("state")).isEqualTo("SUCCEEDED");
                assertThat(row.getString("actor")).isEqualTo(ProcessSecurityAuthority.USER);
                assertThat(row.getString("version_before")).isEqualTo(input);
                assertThat(row.getString("version_after")).isEqualTo(output);
                assertThat(row.next()).isFalse();
            }
        }
        LOG.info("Paimon filesystem COMPACT run={} parent={} snapshot={} uuid={} schema={}",
                run, before.id(), after.id(), after.uuid(), schema);
        return after;
    }

    private static String analyze(Statement sql, Long expected) throws Exception {
        try (var rows = sql.executeQuery("ANALYZE TABLE " + TABLE)) {
            assertThat(rows.next()).isTrue();
            if (expected != null) {
                assertThat(rows.getLong("row_count")).isEqualTo(expected.longValue());
                assertThat(rows.wasNull()).isFalse();
            }
            assertThat(rows.getLong("data_size")).isPositive();
            String token = rows.getString("version_token");
            assertThat(token).isNotBlank();
            assertThat(rows.next()).isFalse();
            return token;
        }
    }

    private void verifyRows(IndependentLocalProcesses processes, Statement sql, FileSystemCatalog sdk,
            Snapshot snapshot, List<Value> expected, boolean historical) throws Exception {
        var table = reopen(sdk);
        assertThat(table.snapshot(snapshot.id()).uuid()).isEqualTo(snapshot.uuid());
        var schema = table.schemaManager().schema(snapshot.schemaId());
        var view = table.copy(java.util.Map.of("scan.snapshot-id", Long.toString(snapshot.id())));
        assertThat(view.schema().id()).isEqualTo(schema.id());
        var oracle = read(view, snapshot, ScanMode.ALL).stream().map(Change::value).toList();
        assertThat(oracle).containsExactlyInAnyOrderElementsOf(expected);
        var actual = new ArrayList<Value>();
        String version = historical ? " FOR VERSION AS OF " + snapshot.id() : "";
        try (var rows = sql.executeQuery("SELECT * FROM " + TABLE + version + " ORDER BY id")) {
            assertThat(rows.getMetaData().getColumnCount()).isEqualTo(schema.fields().size());
            while (rows.next()) {
                Long score = null;
                if (schema.id() > 0) {
                    long value = rows.getLong("score");
                    if (!rows.wasNull()) score = value;
                }
                actual.add(new Value(rows.getLong("id"), rows.getLong("payload"), score));
            }
        }
        assertThat(actual).containsExactlyElementsOf(expected);
        String id = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
        Awaitility.await().atMost(Duration.ofSeconds(30))
                .until(() -> Boolean.TRUE.equals(processes.status(id).drained()));
        try (var http = processes.coordinatorClientBuilder().build()) {
            var profile = http.queryDiagnostics().profile(id, QueryProfileSource.CURRENT_COORDINATOR);
            assertThat(profile.success()).isTrue();
            var workers = profile.taskAttempts().stream().map(task -> (String) task.get("workerId"))
                    .distinct().toList();
            // One bucket must stay together. A scan and its gather may share one
            // process, so verify both physical workers across the complete history.
            assertThat(workers).isNotEmpty().isSubsetOf("local-worker-1", "local-worker-2");
            participating.addAll(workers);
            LOG.info("Paimon filesystem read query={} snapshot={} workers={}", id, snapshot.id(), workers);
        }
    }

    private static List<Change> read(FileStoreTable table, Snapshot snapshot, ScanMode mode) throws Exception {
        var rows = new ArrayList<Change>();
        var schemas = new java.util.HashSet<Long>();
        var reader = table.newReadBuilder().newRead();
        for (var split : table.newSnapshotReader().withSnapshot(snapshot).withMode(mode).read().dataSplits()) {
            assertThat(split.snapshotId()).isEqualTo(snapshot.id());
            split.dataFiles().forEach(file -> schemas.add(file.schemaId()));
            try (var input = reader.createReader(split).toCloseableIterator()) {
                while (input.hasNext()) {
                    var row = input.next();
                    Long score = row.getFieldCount() == 2 || row.isNullAt(2) ? null : row.getLong(2);
                    rows.add(new Change(row.getRowKind().name(), new Value(row.getLong(0), row.getLong(1), score)));
                }
            }
        }
        if (mode == ScanMode.ALL && snapshot.schemaId() == 1
                && snapshot.commitKind() == Snapshot.CommitKind.APPEND) {
            assertThat(schemas).containsExactlyInAnyOrder(0L, 1L);
        }
        return rows;
    }
}
