package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonFilesSystemTableSplit;
import org.pangrova.connector.paimon.handle.PaimonFilesTableHandle;
import org.pangrova.protocol.source.DataSplitProtoCodec;

import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonPartitionDeletionIndexTest {
    @TempDir Path directory;

    @Test
    void bindsOneOriginalSdkIndexAndReopensItOnlyUnderTheSelectedCatalogAndQuery() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
                var registry = new PaimonSplitRegistry()) {
            var name = Identifier.create("db", "events");
            catalog.createDatabase("db", false);
            catalog.createTable(name, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.STRING()).primaryKey("id")
                    .option("bucket", "1").option("file.format", "parquet")
                    .option("deletion-vectors.enabled", "true").option("deletion-vectors.merge-on-read", "true")
                    .option("changelog-producer", "lookup").option("compaction.min.file-num", "2")
                    .option("target-file-size", "16 kb").build(), false);
            var source = (FileStoreTable) catalog.getTable(name);
            write(source, IntStream.rangeClosed(1, 1000).mapToObj(i -> GenericRow.of(i, value(i)))
                    .toArray(GenericRow[]::new));
            write(source, GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, BinaryString.fromString("aa")));
            write(source, GenericRow.ofKind(RowKind.DELETE, 2, value(2)),
                    GenericRow.ofKind(RowKind.UPDATE_AFTER, 3, BinaryString.fromString("c")));
            var original = source.latestSnapshot().orElseThrow();
            assertThat(original.indexManifest()).isNotNull();

            var metadata = new PaimonMetadata(catalog, "paimon", registry);
            var session = new Session();
            var selector = metadata.getTableHandle(session, new SchemaTableName("db", "events$partitions"));
            assertThatThrownBy(() -> metadata.bindRead(session, selector)).isInstanceOf(IllegalStateException.class);
            metadata.beginQuery(session);
            var selected = metadata.bindRead(session, selector);
            var input = ((PaimonPartitionReadBinder.Handle) selected.handle()).input().orElseThrow();
            var handle = (PaimonFilesTableHandle) input.handle();
            var indices = handle.manifests().stream().filter(m -> m.context().hasPartitionIndex()).toList();
            assertThat(indices).hasSize(1);
            var index = indices.get(0);
            var proof = index.context().getPartitionIndex();
            var path = source.store().indexManifestFileFactory().create().indexManifestFilePath(original.indexManifest());
            assertThat(proof.getManifest()).isEqualTo(PaimonFilesReadBinder.pin(source, path));
            assertThat(proof.getSnapshotSchemaId()).isEqualTo(original.schemaId());
            assertThat(proof.getEntryCount()).isPositive();
            assertThat(proof.getRangeCount()).isPositive();
            assertThat(index.context().getFilesCount()).isZero();
            assertThatThrownBy(() -> new PaimonFilesTableHandle(handle.baseTable(), handle.manifests(),
                    handle.sourceIdentity(), handle.tableUuid(), handle.snapshotId(), handle.snapshot()))
                    .isInstanceOf(IllegalArgumentException.class);
            var manager = new PaimonSplitManager("paimon", catalog, registry);
            var limited = new SplitPlanningBudget(System.nanoTime() + 30_000_000_000L, 128,
                    FileGranularity.WHOLE_OBJECT, new SplitPlanningBudget.EncodedMetadataBudget(1));
            assertThatThrownBy(() -> manager.getBoundSplits(null, session, metadata, input, DynamicFilter.ALL,
                    Constraint.EMPTY, limited)).isInstanceOf(ConnectorException.class).hasMessageContaining("budget");
            assertThat(limited.encodedMetadata().remainingBytes()).isOne();
            assertThatThrownBy(() -> manager.getSplits(null, session, handle, DynamicFilter.ALL, Constraint.EMPTY))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("bound split planning");
            var planned = manager.getBoundSplits(null, session, metadata, input, DynamicFilter.ALL,
                    Constraint.EMPTY, SplitPlanningBudget.standard());
            var wire = planned.getNextBatch(128).stream().map(PaimonFilesSystemTableSplit.class::cast)
                    .map(split -> DataSplitProtoCodec.fileDetail(split.toDataSplit()).getSystemTable())
                    .filter(detail -> detail.getPaimonFiles().hasPartitionIndex()).toList();
            assertThat(wire).singleElement().satisfies(detail -> {
                assertThat(detail.getSnapshotId()).isEqualTo(original.id());
                assertThat(detail.getObjectSha256()).isEqualTo(proof.getManifest().getSha256());
                assertThat(detail.getPaimonFiles().getPartitionIndex()).isEqualTo(proof);
            });
            write(source, GenericRow.ofKind(RowKind.UPDATE_AFTER, 4, BinaryString.fromString("next")));
            metadata.validateReadBinding(session, selected);
            assertThatThrownBy(() -> metadata.validateReadBinding(new Session(), selected))
                    .isInstanceOf(IllegalStateException.class);
            source.fileIO().delete(path, false);
            assertThatThrownBy(() -> metadata.validateReadBinding(session, selected))
                    .isInstanceOf(UncheckedIOException.class);
        }
    }

    private static BinaryString value(int index) {
        return BinaryString.fromString("base-" + index + "-" + UUID.nameUUIDFromBytes(
                (index + "x").getBytes(StandardCharsets.UTF_8)));
    }

    private void write(FileStoreTable source, GenericRow... rows) throws Exception {
        var builder = source.newBatchWriteBuilder();
        try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(io);
            for (var row : rows) writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    private static final class Session implements ConnectorSession, ConnectorQueryAuthority {
        @Override public String queryId() { return "dv-partitions"; }
        @Override public boolean isClosed() { return false; }
        @Override public void requireDrained() { throw new AssertionError("Unexpected cleanup"); }
        @Override public ConnectorQueryOperation enterOperation() { return () -> {}; }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("paimon"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
    }
}
