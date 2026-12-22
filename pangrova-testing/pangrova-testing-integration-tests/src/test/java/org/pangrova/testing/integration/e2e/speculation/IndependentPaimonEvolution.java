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

    private static final List<Value> RENAMED = List.of(
            new Value(1, 12, 201L), UPDATED.get(1), UPDATED.get(2));

    private final java.util.Set<String> participating = new java.util.HashSet<>();

    private IndependentPaimonEvolution() {}

    private record Value(long id, long payload, Long score) {}
    private record Change(String kind, Value value) {}
    private record Member(String name, long schema, long rows, long bytes) {}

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
            verifyInventory(sql, table, mixed);
            var score = table.schema().fields().get(2);
            sql.execute("ALTER TABLE " + TABLE + " RENAME COLUMN score TO rating");
            var renamed = reopen(sdk);
            assertThat(renamed.uuid()).isEqualTo(table.uuid());
            assertThat(renamed.schema().id()).isEqualTo(2L);
            assertThat(renamed.schema().fields().get(2).name()).isEqualTo("rating");
            assertThat(renamed.schema().fields().get(2).id()).isEqualTo(score.id());
            assertThat(renamed.latestSnapshot().orElseThrow().uuid()).isEqualTo(compacted.uuid());
            sql.execute("INSERT INTO " + TABLE + " VALUES (1,12,201)");
            var combined = reopen(sdk).latestSnapshot().orElseThrow();
            assertThat(combined.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            assertThat(combined.schemaId()).isEqualTo(2L);
            verifyRows(processes, sql, sdk, combined, RENAMED, false);
            var third = compact(processes, sql, sdk, 2);
            verifyRows(processes, sql, sdk, third, RENAMED, false);
            verifyRows(processes, sql, sdk, compacted, UPDATED, true);
            verifyRows(processes, sql, sdk, original, INITIAL, true);
            assertThat(third.changelogRecordCount()).isEqualTo(2L);
            var latest = reopen(sdk);
            assertThat(read(latest, third, ScanMode.CHANGELOG)).containsExactlyInAnyOrder(
                    new Change("UPDATE_BEFORE", UPDATED.get(0)), new Change("UPDATE_AFTER", RENAMED.get(0)));
            verifyInventory(sql, latest, combined);
            verifyInventory(sql, latest, third);
            var schemas = new ArrayList<Long>();
            try (var rows = sql.executeQuery("SELECT schema_id FROM " + TABLE + "$schemas")) {
                while (rows.next()) schemas.add(rows.getLong(1));
            }
            assertThat(schemas).containsExactlyInAnyOrder(0L, 1L, 2L);

            sql.execute("DELETE FROM " + TABLE + " WHERE id=4");
            var overwritten = reopen(sdk).latestSnapshot().orElseThrow();
            assertThat(overwritten.id()).isEqualTo(third.id() + 1);
            assertThat(overwritten.schemaId()).isEqualTo(2L);
            assertThat(overwritten.commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
            assertThat(overwritten.totalRecordCount()).isEqualTo(2L);
            assertThat(overwritten.deltaRecordCount()).isEqualTo(-1L);
            assertThat(overwritten.changelogManifestList()).isNull();
            verifyRows(processes, sql, sdk, overwritten, RENAMED.subList(0, 2), false);
            verifyRows(processes, sql, sdk, third, RENAMED, true);
            verifyRows(processes, sql, sdk, compacted, UPDATED, true);
        }
    }

    private static List<Member> members(FileStoreTable table, Snapshot snapshot) throws Exception {
        var result = new ArrayList<Member>();
        for (var split : table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL).read().dataSplits()) {
            assertThat(split.snapshotId()).isEqualTo(snapshot.id());
            for (var file : split.dataFiles()) {
                result.add(new Member(file.fileName(), file.schemaId(), file.rowCount(), file.fileSize()));
            }
        }
        return List.copyOf(result);
    }

    private static void verifyInventory(Statement sql, FileStoreTable table, Snapshot snapshot) throws Exception {
        var expected = members(table, snapshot);
        String version = " FOR VERSION AS OF " + snapshot.id();
        var actual = new ArrayList<Member>();
        try (var rows = sql.executeQuery("SELECT file_path, schema_id, record_count, file_size_in_bytes FROM "
                + TABLE + "$files" + version)) {
            while (rows.next()) {
                var uri = java.net.URI.create(rows.getString(1));
                long schema = rows.getLong(2);
                assertThat(rows.wasNull()).isFalse();
                actual.add(new Member(java.nio.file.Path.of(uri.getPath()).getFileName().toString(),
                        schema, rows.getLong(3), rows.getLong(4)));
            }
        }
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        try (var rows = sql.executeQuery("SELECT record_count, file_count, file_size_in_bytes FROM "
                + TABLE + "$partitions" + version)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(expected.stream().mapToLong(Member::rows).sum());
            assertThat(rows.getLong(2)).isEqualTo(expected.size());
            assertThat(rows.getLong(3)).isEqualTo(expected.stream().mapToLong(Member::bytes).sum());
            assertThat(rows.next()).isFalse();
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
        String input = analyze(sql, schema == 0 ? null : -1L, members(reopen(sdk), before));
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
        String output = analyze(sql, 3L, members(reopen(sdk), after));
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

    private static String analyze(Statement sql, Long expected, List<Member> files) throws Exception {
        try (var rows = sql.executeQuery("ANALYZE TABLE " + TABLE)) {
            assertThat(rows.next()).isTrue();
            if (expected != null) {
                assertThat(rows.getLong("row_count")).isEqualTo(expected.longValue());
                assertThat(rows.wasNull()).isFalse();
            }
            assertThat(rows.getLong("data_size")).isPositive()
                    .isEqualTo(files.stream().mapToLong(Member::bytes).sum());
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
                    long value = rows.getLong(schema.id() == 1 ? "score" : "rating");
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
        if (mode == ScanMode.ALL && snapshot.schemaId() > 0
                && snapshot.commitKind() == Snapshot.CommitKind.APPEND) {
            assertThat(schemas).containsExactlyInAnyOrder(snapshot.schemaId() - 1, snapshot.schemaId());
        }
        return rows;
    }
}
