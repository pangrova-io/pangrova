package org.pangrova.connector.paimon.write;

import org.pangrova.connector.paimon.PaimonMetadata;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.testfixtures.tableformat.PaimonCommitFixture;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.types.value.TypedRow;
import org.pangrova.batch.api.page.Page;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.index.CommitListener;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for architecture-remediation #61: {@code finishDistributedWrite}
 * must report the real added/removed data files to the registered
 * {@link CommitListener}, otherwise Paimon index maintenance is silently broken.
 */
class PaimonCommitListenerNotificationTest {

    @TempDir
    static Path warehouse;

    private static Catalog catalog;
    private static PaimonMetadata metadata;
    private static PaimonPageSinkProvider pageSinkProvider;

    private static final String CATALOG_NAME = "paimon_listener_test";
    private static final String DATABASE = "listener_db";

    private static final ConnectorTransactionHandle TX = ConnectorTransactionHandle.empty();

    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override
        public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return java.util.Optional.empty();
        }

        @Override public String getUser() { return "test"; }
        @Override public Optional<String> getCatalog() { return Optional.of(CATALOG_NAME); }
        @Override public Optional<String> getSchema() { return Optional.empty(); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "test-tenant"); }
    };

    private static final List<ConnectorTableMetadata.Column> APPEND_COLUMNS = List.of(
            new ConnectorTableMetadata.Column("seq", PangrovaType.BIGINT, OptionalInt.of(0)),
            new ConnectorTableMetadata.Column("message", PangrovaType.VARCHAR, OptionalInt.of(1)));

    private static final List<ConnectorTableMetadata.Column> PK_COLUMNS = List.of(
            new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT, OptionalInt.of(0)),
            new ConnectorTableMetadata.Column("name", PangrovaType.VARCHAR, OptionalInt.of(1)));

    /** Collects every CommitEvent the connector emits. */
    private static final class RecordingCommitListener implements CommitListener {
        final List<CommitEvent> events = new CopyOnWriteArrayList<>();
        @Override public void onCommit(CommitEvent event) { events.add(event); }
    }

    @BeforeAll
    static void setUp() throws Exception {
        Options options = new Options();
        options.setString("warehouse", warehouse.toString());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        catalog.createDatabase(DATABASE, false);
        metadata = new PaimonMetadata(catalog, CATALOG_NAME, new org.pangrova.connector.paimon.PaimonSplitRegistry());
        pageSinkProvider = new PaimonPageSinkProvider(catalog, warehouse.resolve("io").toString());
    }

    @Test
    void appendWrite_reportsNonEmptyAddedFilesToListener() {
        RecordingCommitListener listener = new RecordingCommitListener();
        metadata.registerCommitListener(listener);

        ConnectorOutputTableHandle outputHandle = createAppendOnlyTable("append_listener");
        writeRows(outputHandle, buildAppendRows(0, 4));

        assertThat(listener.events).hasSize(1);
        CommitEvent event = listener.events.get(0);
        assertThat(event.eventType()).isEqualTo(CommitEventType.APPEND);
        assertThat(event.schemaName()).isEqualTo(DATABASE);
        assertThat(event.tableName()).isEqualTo("append_listener");
        // The core assertion: the listener must receive the real added file paths,
        // not the always-empty list the buggy implementation passed.
        assertThat(event.addedFiles()).isNotEmpty();
        assertThat(event.addedFiles()).allSatisfy(f -> assertThat(f).isNotBlank());
        assertThat(event.snapshotId()).isNotBlank();
    }

    @Test
    void primaryKeyUpsert_reportsAddedFilesAcrossCommits() {
        RecordingCommitListener listener = new RecordingCommitListener();
        metadata.registerCommitListener(listener);

        ConnectorOutputTableHandle outputHandle = createPrimaryKeyTable("pk_listener");
        writeRows(outputHandle, buildPkRows(0, 3));

        ConnectorOutputTableHandle insertHandle = metadata.beginInsert(SESSION, loadTableHandle("pk_listener"));
        writeRows(insertHandle, buildPkRows(0, 2));

        assertThat(listener.events).hasSize(2);
        assertThat(listener.events).allSatisfy(e ->
                assertThat(e.addedFiles()).isNotEmpty());
    }

    @Test
    void appendWithCompactionReportsNetPublishedFilesAcrossCommitCohort() throws Exception {
        String name = "append_compact_listener";
        Identifier identifier = Identifier.create(DATABASE, name);
        catalog.createTable(identifier, Schema.newBuilder()
                .column("seq", DataTypes.BIGINT()).column("message", DataTypes.STRING())
                .option("bucket", "1").option("bucket-key", "seq")
                .option("file.format", "parquet").option("compaction.min.file-num", "2")
                .build(), false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        for (long value = 1; value <= 5; value++) {
            appendSeed(table, value);
        }
        long base = table.snapshotManager().latestSnapshotId();
        RecordingCommitListener listener = new RecordingCommitListener();
        metadata.registerCommitListener(listener);
        var handle = (PaimonOutputTableHandle) metadata.beginInsert(SESSION, loadTableHandle(name));
        var staged = handle.stagedFileNames();
        FileStoreTable allocated = table.copy(Map.of(CoreOptions.DATA_FILE_PREFIX.key(), staged.dataPrefix(),
                CoreOptions.CHANGELOG_FILE_PREFIX.key(), staged.changelogPrefix()));
        byte[] fragment;
        List<String> expectedAdded;
        List<String> expectedRemoved;
        try (var writer = allocated.newWrite("compacting-worker")) {
            writer.write(GenericRow.of(6L, BinaryString.fromString("row-6")));
            writer.compact(BinaryRow.EMPTY_ROW, 0, true);
            var messages = writer.prepareCommit();
            assertThat(messages).hasSize(1);
            var message = (CommitMessageImpl) messages.get(0);
            assertThat(message.newFilesIncrement().newFiles()).hasSize(1);
            assertThat(message.compactIncrement().compactBefore()).hasSize(6);
            assertThat(message.compactIncrement().compactAfter()).hasSize(1);
            String intermediate = message.newFilesIncrement().newFiles().get(0).fileName();
            expectedAdded = message.compactIncrement().compactAfter().stream()
                    .map(DataFileMeta::fileName).toList();
            expectedRemoved = message.compactIncrement().compactBefore().stream()
                    .map(DataFileMeta::fileName).filter(file -> !file.equals(intermediate)).toList();
            assertThat(expectedRemoved).hasSize(5);
            fragment = PaimonSdkWriteFragment.encode(allocated, handle, CommitEventType.APPEND, messages);
        }
        var fragments = List.of(fragment);
        var context = PaimonCommitFixture.context(metadata, SESSION, handle, fragments);
        metadata.finishDistributedWrite(SESSION, handle, fragments, context);
        var snapshots = table.snapshotManager();
        snapshots.invalidateCache();
        long published = snapshots.latestSnapshotId();
        assertThat(published).isEqualTo(base + 2);
        Snapshot appended = snapshots.snapshot(base + 1);
        Snapshot compacted = snapshots.snapshot(published);
        assertThat(appended.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
        assertThat(compacted.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(appended.commitUser()).isEqualTo(compacted.commitUser());
        assertThat(appended.commitIdentifier()).isEqualTo(compacted.commitIdentifier());
        assertThat(snapshotRows(table, base)).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L);
        assertThat(snapshotRows(table, published)).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L);

        appendSeed(table, 7L);
        snapshots.invalidateCache();
        long later = snapshots.latestSnapshotId();
        metadata.finishDistributedWrite(SESSION, handle, fragments, context);
        snapshots.invalidateCache();
        assertThat(snapshots.latestSnapshotId()).isEqualTo(later);
        assertThat(snapshotRows(table, later)).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L, 7L);
        assertThat(listener.events).hasSize(2).allSatisfy(event -> {
            assertThat(event.eventType()).isEqualTo(CommitEventType.APPEND);
            assertThat(event.snapshotId()).isEqualTo(Long.toString(published));
            assertThat(event.addedFiles()).containsExactlyElementsOf(expectedAdded);
            assertThat(event.removedFiles()).containsExactlyInAnyOrderElementsOf(expectedRemoved);
        });
    }

    private static void appendSeed(FileStoreTable table, long value) throws Exception {
        var writeOnly = table.copy(Map.of(CoreOptions.WRITE_ONLY.key(), "true"));
        String user = "seed-" + value;
        try (var writer = writeOnly.newWrite(user); var commit = writeOnly.newCommit(user)) {
            writer.write(GenericRow.of(value, BinaryString.fromString("row-" + value)));
            commit.filterAndCommit(Map.of(0L, writer.prepareCommit()));
        }
    }

    private static List<Long> snapshotRows(FileStoreTable table, long snapshotId) throws Exception {
        var read = table.copy(Map.of(CoreOptions.SCAN_SNAPSHOT_ID.key(), Long.toString(snapshotId)))
                .newReadBuilder();
        var rows = new ArrayList<Long>();
        try (var reader = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                rows.add(reader.next().getLong(0));
            }
        }
        return rows;
    }

    // -- helpers --

    private ConnectorOutputTableHandle createAppendOnlyTable(String tableName) {
        SchemaTableName schemaTable = new SchemaTableName(DATABASE, tableName);
        ConnectorTableMetadata tableMeta = new ConnectorTableMetadata(
                schemaTable, List.of("seq", "message"), APPEND_COLUMNS, Map.of());
        return metadata.createTable(SESSION, tableMeta);
    }

    private ConnectorOutputTableHandle createPrimaryKeyTable(String tableName) {
        SchemaTableName schemaTable = new SchemaTableName(DATABASE, tableName);
        ConnectorTableMetadata tableMeta = new ConnectorTableMetadata(
                schemaTable, List.of("id", "name"), PK_COLUMNS,
                Map.of("primary-key", "id", "bucket", "1"));
        return metadata.createTable(SESSION, tableMeta);
    }

    private ConnectorTableHandle loadTableHandle(String tableName) {
        return metadata.getTableHandle(SESSION, new SchemaTableName(DATABASE, tableName));
    }

    private void writeRows(ConnectorOutputTableHandle outputHandle, List<TypedRow> rows) {
        ConnectorPageSink sink = pageSinkProvider.createPageSink(TX, SESSION, outputHandle);
        List<String> columns = rows.isEmpty() ? List.of() : List.copyOf(rows.get(0).columnNames());
        sink.appendPage(new Page(columns, rows));
        byte[] commitMetadata = sink.finishWithMetadata();
        PaimonCommitFixture.finish(metadata, SESSION, outputHandle, List.of(commitMetadata));
        sink.close();
    }

    private List<TypedRow> buildAppendRows(int startInclusive, int endExclusive) {
        List<TypedRow> rows = new ArrayList<>();
        for (int i = startInclusive; i < endExclusive; i++) {
            rows.add(TypedRow.builder()
                    .putLong("seq", i)
                    .putString("message", "msg_" + i)
                    .build());
        }
        return rows;
    }

    private List<TypedRow> buildPkRows(int startInclusive, int endExclusive) {
        List<TypedRow> rows = new ArrayList<>();
        for (int i = startInclusive; i < endExclusive; i++) {
            rows.add(TypedRow.builder()
                    .putLong("id", i)
                    .putString("name", "row_" + i)
                    .build());
        }
        return rows;
    }
}
