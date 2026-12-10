package org.pangrova.connector.iceberg;

import org.pangrova.connector.api.enums.AffectedKeyScalarType;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor;
import org.pangrova.connector.iceberg.write.IcebergDeleteWriter;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual SDK position deletes, identifier-row comparison and physical compaction. */
class IcebergAffectedKeyProofTest {

    private static final SourceRef SOURCE = new SourceRef("iceberg", "lake", "db", "events");
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "events");
    private static final Schema SCHEMA = new Schema(List.of(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "group_key", Types.StringType.get()),
            Types.NestedField.required(3, "amount", Types.LongType.get())), Set.of(1));

    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "fixture"; }
        @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "fixture"); }
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
    };

    @TempDir Path warehouse;

    @Test
    void exactRetainedLogicalChangesNotPhysicalFileRewrite() throws Exception {
        var catalog = CatalogUtil.buildIcebergCatalog("lake", Map.of("type", "hadoop", "warehouse",
                warehouse.toString()), new org.apache.hadoop.conf.Configuration());
        try {
            ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TABLE, SCHEMA, PartitionSpec.unpartitioned(),
                    Map.of("format-version", "2"));
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            var metadata = new IcebergMetadata(catalog, "lake");

            var a = write(table, 1L, "x", 4L);
            var b = write(table, 2L, null, 8L);
            table.newAppend().appendFile(a).appendFile(b).commit();
            var initial = pin(provider, metadata, table);
            var numeric = provider.describe(SOURCE, "fixture", Long.toString(table.currentSnapshot().snapshotId()),
                    "policy");
            assertThat(numeric.snapshotToken()).isEqualTo(Long.toString(table.currentSnapshot().snapshotId()));
            assertThatThrownBy(() -> provider.compareAffectedKeys(
                    provider.pin(SOURCE, "fixture", numeric, "legacy"), initial, List.of("group_key")))
                    .hasMessageContaining("exact physical snapshot token");
            assertThat(provider.capabilities(SOURCE).supports(ChangeSetMode.AFFECTED_KEY)).isFalse();
            assertThat(provider.capabilities(SOURCE).supports(ChangeSetMode.CDC)).isFalse();

            table.refresh();
            var updated = write(table, 1L, "y", 5L);
            table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                    table, a.path().toString(), List.of(0L))).addRows(updated).commit();
            var moved = pin(provider, metadata, table);
            var retainedInitial = provider.resolveExactSnapshot(initial);
            assertThat(retainedInitial.snapshotId()).isPresent();
            assertThat(retainedInitial.snapshotId().orElseThrow()).isNotEqualTo(table.currentSnapshot().snapshotId());
            assertThat(initial.snapshot().snapshotToken()).endsWith(retainedInitial.sourceIdentity());
            var movement = provider.compareAffectedKeys(initial, moved, List.of("group_key"));
            assertThat(keys(movement)).containsExactly("x", "y");
            assertThat(provider.compareAffectedKeys(initial, moved, List.of("group_key"))).isEqualTo(movement);
            assertThat(movement.fingerprint()).matches("[0-9a-f]{64}");
            assertThat(provider.compareAffectedKeys(initial, moved, List.of("id")).fingerprint())
                    .isNotEqualTo(movement.fingerprint());
            var changedFiles = provider.compareSnapshotCdc(initial, moved, List.of("group_key"));
            assertThat(changedFiles.membership()).isEqualTo(movement.membership());
            assertThat(changedFiles.beforeFilesRead()).isEqualTo(1);
            assertThat(changedFiles.afterFilesRead()).isEqualTo(2);
            var cdcPlan = provider.snapshotCdcChangeSet(initial, moved, List.of("group_key"));
            assertThat(cdcPlan.mode()).isEqualTo(ChangeSetMode.CDC);
            assertThat(cdcPlan.planFingerprint()).isNotEqualTo(movement.fingerprint());
            assertThat(provider.verify(initial, moved, cdcPlan).complete()).isTrue();

            table.refresh();
            table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                    table, b.path().toString(), List.of(0L))).commit();
            var deleted = pin(provider, metadata, table);
            assertThat(keys(provider.compareAffectedKeys(moved, deleted, List.of("group_key"))))
                    .containsExactly((String) null);
            var removed = provider.compareSnapshotCdc(moved, deleted, List.of("group_key"));
            assertThat(removed.membership().keys().stream().map(key -> key.values().get(0).canonical()))
                    .containsExactly((String) null);
            assertThat(removed.beforeFilesRead()).isEqualTo(1);
            assertThat(removed.afterFilesRead()).isEqualTo(1);

            table.refresh();
            long beforeCompact = table.currentSnapshot().snapshotId();
            IcebergCompactionExecutor.compact(table);
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isNotEqualTo(beforeCompact);
            var compacted = pin(provider, metadata, table);
            assertThat(keys(provider.compareAffectedKeys(deleted, compacted, List.of("group_key")))).isEmpty();
            assertThat(provider.compareSnapshotCdc(deleted, compacted, List.of("group_key")).membership().keys())
                    .isEmpty();

            table.refresh();
            table.newAppend().appendFile(write(table, 2L, null, 9L)).commit();
            var reinserted = pin(provider, metadata, table);
            assertThat(keys(provider.compareAffectedKeys(compacted, reinserted, List.of("group_key"))))
                    .containsExactly((String) null);
            var added = provider.compareSnapshotCdc(compacted, reinserted, List.of("group_key"));
            assertThat(added.membership().keys().stream().map(key -> key.values().get(0).canonical()))
                    .containsExactly((String) null);
            assertThat(added.beforeFilesRead()).isZero();
            assertThat(added.afterFilesRead()).isEqualTo(1);
            assertThat(keys(provider.compareAffectedKeys(initial, reinserted, List.of("group_key"))))
                    .containsExactly(null, "x", "y");
            assertThatThrownBy(() -> provider.compareAffectedKeys(reinserted, initial, List.of("group_key")))
                    .hasMessageContaining("ancestry");
            provider.unpin(initial);
            assertThatThrownBy(() -> provider.resolveExactSnapshot(initial)).hasMessageContaining("pin");
            assertThatThrownBy(() -> provider.compareAffectedKeys(initial, reinserted, List.of("group_key")))
                    .hasMessageContaining("pin");
        } finally {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    @Test
    void duplicateIdentifierAndExpiredAncestryDoNotProveChanges() throws Exception {
        var catalog = CatalogUtil.buildIcebergCatalog("lake", Map.of("type", "hadoop", "warehouse",
                warehouse.toString()), new org.apache.hadoop.conf.Configuration());
        try {
            ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TABLE, SCHEMA, PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            var metadata = new IcebergMetadata(catalog, "lake");
            table.newAppend().appendFile(write(table, 1L, "x", 4L)).commit();
            var initial = pin(provider, metadata, table);
            table.refresh();
            var duplicate = write(table, 1L, "different", 9L);
            table.newAppend().appendFile(duplicate).commit();
            long intermediate = table.currentSnapshot().snapshotId();
            var duplicatePin = pin(provider, metadata, table);
            assertThatThrownBy(() -> provider.compareAffectedKeys(initial, duplicatePin, List.of("group_key")))
                    .hasMessageContaining("not unique");
            provider.unpin(duplicatePin);
            table.refresh();
            table.newDelete().deleteFile(duplicate).commit();
            var target = pin(provider, metadata, table);
            assertThat(keys(provider.compareAffectedKeys(initial, target, List.of("group_key")))).isEmpty();
            table.refresh();
            table.expireSnapshots().expireSnapshotId(intermediate).cleanExpiredFiles(false).commit();
            table.refresh();
            assertThat(table.snapshot(intermediate)).isNull();
            assertThatThrownBy(() -> provider.compareAffectedKeys(initial, target, List.of("group_key")))
                    .hasMessageContaining("ancestry");
        } finally {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    private static List<String> keys(IcebergAffectedKeyProof.Evidence proof) {
        assertThat(proof.fields()).containsExactly(new AffectedKeyMembership.Field(2, "group_key", AffectedKeyScalarType.STRING));
        return proof.keys().stream().map(key -> key.values().get(0).canonical()).toList();
    }

    private static PinnedSource pin(IcebergMaterializationSourceProvider provider, IcebergMetadata metadata,
            Table table) {
        table.refresh();
        var handle = (IcebergTableHandle) metadata.getPhysicalTableHandle(SESSION, new SchemaTableName("db", "events"));
        var selected = IcebergReadBinder.bindData(table, handle, null);
        var observed = provider.describeExactSelected(SOURCE, "fixture", selected, "policy");
        assertThat(observed.snapshotToken()).startsWith("iceberg-affected-key-v1:");
        return provider.pin(SOURCE, "fixture", observed, UUID.randomUUID().toString());
    }

    private static DataFile write(Table table, long id, String group, long amount) throws IOException {
        var record = GenericRecord.create(table.schema());
        record.setField("id", id);
        record.setField("group_key", group);
        record.setField("amount", amount);
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).build();
        try (writer) {
            writer.write(record);
        }
        return writer.toDataFile();
    }
}
