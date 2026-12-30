package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.schema.ColumnAlteration;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;

import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Independent SDK declaration and stale-binding contracts. Publication is outside this test. */
class LanceEmptyDefinitionAuthorityTest {
    @TempDir Path warehouse;

    @Test
    void emptyReadAndWriteMustUseExactCurrentDefinition() throws Exception {
        verify(warehouse);
    }

    @Test
    void explicitEventDefinitionIsMetadataButNotAnOrdinaryDataSnapshot() throws Exception {
        verifyEventDeclaration(warehouse);
    }

    static void verifyEventDeclaration(Path warehouse) throws Exception {
        String catalog = "event_definition";
        var store = new LanceCatalogStore(declarations(catalog));
        var session = LanceSplitManagerTest.session("tenant-a");
        var metadata = new LanceMetadata(catalog, warehouse.toString(), () -> store, Optional.empty());
        var splits = new LanceSplitManager(Optional.empty(), () -> store, catalog, warehouse.toString());
        var table = new SchemaTableName("db", "events");
        store.createSchema(catalog, "tenant-a", table.schema());
        var columns = org.pangrova.connector.api.metadata.RealtimeCdcEventSchema.columns().stream()
                .map(column -> new LanceColumn(column.name(), column.type(),
                        org.pangrova.types.mapping.PangrovaTypeConverter.toType(column.type()).getTypeSignature()))
                .toList();
        var names = columns.stream().map(LanceColumn::name).toList();
        var properties = Map.of(org.pangrova.common.enums.CdcTargetKind.PROPERTY,
                org.pangrova.common.enums.CdcTargetKind.EVENT_TABLE.name());
        // This is the durable, metadata-only original v0 definition, not a fabricated Native publication.
        byte[] fence = org.pangrova.common.crypto.Sha256Digests.sha256().digest(
                String.join(",", names).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var original = new LanceTableHandle(catalog, "tenant-a", table, "event-table-id",
                warehouse.resolve("events.lance").toString(), columns, properties, fence, 0, 1, 0);
        store.create(original);
        var handle = metadata.getTableHandle(session, table);
        assertThat(metadata.getTableMetadata(session, handle).columns()).containsExactlyElementsOf(names);
        assertThat(metadata.getColumnHandles(session, handle).keySet()).containsExactlyInAnyOrderElementsOf(names);
        assertThat(metadata.realtimeEventBaseVersion(session, handle)).isZero();
        assertThat(metadata.retainedRealtimeHistoryBase(session, handle)).isEmpty();
        assertThatThrownBy(() -> metadata.bindRead(session, handle))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("retained shard selection");
        assertThatThrownBy(() -> metadata.getTableStatistics(session, handle))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("retained shard selection");
        assertThatThrownBy(() -> splits.getSplits(ConnectorTransactionHandle.empty(), session, handle,
                DynamicFilter.ALL, Constraint.EMPTY))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("retained shard selection");
    }

    static void verify(Path warehouse) throws Exception {
        String catalog = "empty_definition";
        var store = new LanceCatalogStore(declarations(catalog));
        var session = LanceSplitManagerTest.session("tenant-a");
        var metadata = new LanceMetadata(catalog, warehouse.toString(), () -> store, Optional.empty());
        var splits = new LanceSplitManager(Optional.empty(), () -> store, catalog, warehouse.toString());
        var table = new SchemaTableName("db", "records");
        store.createSchema(catalog, "tenant-a", table.schema());

        var originalSchema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        String sdkUri = warehouse.resolve("sdk-oracle.lance").toString();
        try (var allocator = new RootAllocator();
                var sdk = Dataset.create(allocator, sdkUri, originalSchema,
                        new WriteParams.Builder().withEnableStableRowIds(true).build())) {
            var original = definition(catalog, warehouse, table, sdk.getSchema(), 1);
            store.create(original);
            var selected = metadata.bindRead(session, original);
            assertThat(selected.declaration().metadata().columns()).containsExactly("id");
            metadata.validateReadBinding(session, selected);
            metadata.validateReadBinding(session, legacyIdentity(selected, original));
            metadata.beginInsert(session, original);

            var forged = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(),
                    original.tableId(), original.datasetUri(), original.columns(), Map.of("changed", "true"),
                    original.schemaFence(), 0, original.revision(), 0);
            assertThatThrownBy(() -> metadata.bindRead(session, forged)).hasMessageContaining("exact durable evidence");
            assertThatThrownBy(() -> metadata.beginInsert(session, forged)).hasMessageContaining("exact durable evidence");
            var wrongColumn = new LanceColumn("other", original.columns().get(0).type(),
                    original.columns().get(0).signature());
            var wrongSchema = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(),
                    original.tableId(), original.datasetUri(), List.of(wrongColumn), original.properties(),
                    original.schemaFence(), 0, original.revision(), 0);
            assertThatThrownBy(() -> metadata.getTableMetadata(session, wrongSchema))
                    .hasMessageContaining("exact durable evidence");
            var nonempty = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(),
                    original.tableId(), original.datasetUri(), original.columns(), original.properties(),
                    original.schemaFence(), 0, original.revision(), 1);
            assertThatThrownBy(() -> metadata.getTableStatistics(session, nonempty))
                    .hasMessageContaining("exact durable evidence");

            sdk.addColumns(List.of(Field.nullable("payload", new ArrowType.Utf8())));
            var added = definition(catalog, warehouse, table, sdk.getSchema(), 2);
            store.replaceUnpublishedDefinition(original, added);
            requireStale(metadata, splits, session, selected);
            var latest = metadata.bindRead(session, added);
            assertThat(latest.declaration().metadata().columns()).containsExactly("id", "payload");
            assertThat(latest.sourceIdentity()).isNotEqualTo(selected.sourceIdentity());
            assertThat(latest.statisticsVersion()).isNotEqualTo(selected.statisticsVersion());
            // A compatibility identity does not permit replacing the bound revision evidence.
            var wrongVersion = new ConnectorReadSelection(latest.handle(), latest.declaration(), latest.statistics(),
                    latest.state(), latest.snapshotId(), added.tableId() + ":0", latest.schemaIdentity(),
                    selected.statisticsVersion(), Optional.empty());
            assertThatThrownBy(() -> metadata.validateReadBinding(session, wrongVersion))
                    .hasMessageContaining("declaration differs");

            sdk.alterColumns(List.of(new ColumnAlteration.Builder("id").rename("key").build()));
            var renamed = definition(catalog, warehouse, table, sdk.getSchema(), 3);
            store.replaceUnpublishedDefinition(added, renamed);
            requireStale(metadata, splits, session, latest);
            var renamedSelection = metadata.bindRead(session, renamed);
            assertThat(renamedSelection.declaration().metadata().columns()).containsExactly("key", "payload");
            sdk.dropColumns(List.of("payload"));
            var dropped = definition(catalog, warehouse, table, sdk.getSchema(), 4);
            store.replaceUnpublishedDefinition(renamed, dropped);
            requireStale(metadata, splits, session, renamedSelection);
            try (var historical = Dataset.open(allocator, sdkUri, new ReadOptions.Builder().setVersion(1).build())) {
                assertThat(historical.getSchema().getFields()).extracting(Field::getName).containsExactly("id");
                assertThat(historical.countRows()).isZero();
            }
            var current = metadata.bindRead(session, dropped);
            assertThat(current.declaration().metadata().columns()).containsExactly("key");
            assertThat(current.statistics().rowCount()).isZero();
            metadata.validateReadBinding(session, current);
            metadata.validateReadBinding(session, legacyIdentity(current, dropped));
            var split = splits.getSplits(ConnectorTransactionHandle.empty(), session, current.handle(),
                    DynamicFilter.ALL, Constraint.EMPTY);
            try {
                assertThat(split.isFinished()).isTrue();
                assertThat(split.getNextBatch(1)).isEmpty();
            } finally {
                split.close();
            }
        }
    }

    private static ConnectorReadSelection legacyIdentity(ConnectorReadSelection selected, LanceTableHandle table) {
        return new ConnectorReadSelection(selected.handle(), selected.declaration(), selected.statistics(),
                selected.state(), selected.snapshotId(), table.tableId() + ":0", selected.schemaIdentity(),
                selected.statisticsVersion(), Optional.empty());
    }

    private static void requireStale(LanceMetadata metadata, LanceSplitManager splits,
            org.pangrova.connector.api.session.ConnectorSession session, ConnectorReadSelection selected) {
        assertThatThrownBy(() -> metadata.validateReadBinding(session, selected)).hasMessageContaining("exact durable evidence");
        assertThatThrownBy(() -> metadata.getTableMetadata(session, selected.handle())).hasMessageContaining("exact durable evidence");
        assertThatThrownBy(() -> metadata.getTableStatistics(session, selected.handle())).hasMessageContaining("exact durable evidence");
        assertThatThrownBy(() -> metadata.getTableIdentity(session, selected.handle())).hasMessageContaining("exact durable evidence");
        assertThatThrownBy(() -> metadata.observeVersion(session, selected.handle())).hasMessageContaining("exact durable evidence");
        assertThatThrownBy(() -> metadata.beginInsert(session, selected.handle())).hasMessageContaining("exact durable evidence");
        assertThatThrownBy(() -> metadata.renameColumn(session, selected.handle(), "id", "other"))
                .hasMessageContaining("exact durable evidence");
        assertThatThrownBy(() -> splits.getSplits(ConnectorTransactionHandle.empty(), session, selected.handle(),
                DynamicFilter.ALL, Constraint.EMPTY)).hasMessageContaining("exact durable evidence");
    }

    private static LanceTableHandle definition(String catalog, Path warehouse, SchemaTableName table,
            Schema sdkSchema, long revision) throws Exception {
        var ipc = sdkSchema.serializeAsMessage();
        var actual = LanceFixtureSchema.metadata(table, ipc);
        // Only an opaque catalog CAS token in this no-Native-publication test.
        // The separate FFI integration validates the actual production schema digest.
        var catalogTestToken = MessageDigest.getInstance("SHA-256").digest(ipc);
        return new LanceTableHandle(catalog, "tenant-a", table, "table-id", warehouse.resolve("managed.lance").toString(),
                actual.typedColumns().stream().map(LanceColumn::from).toList(), Map.of(), catalogTestToken,
                0, revision, 0);
    }

    /** Single-test input for connector codecs. Only empty definitions may change, with exact predecessor bytes. */
    static ManagedSourceCatalog declarations(String catalog) {
        var deployment = new SourceCatalogDeployment(catalog, UUID.randomUUID().toString(), 1);
        var schemas = new java.util.HashSet<List<String>>();
        var definitions = new java.util.HashMap<SourceTableKey, SourceTableState>();
        return (ManagedSourceCatalog) java.lang.reflect.Proxy.newProxyInstance(
                ManagedSourceCatalog.class.getClassLoader(), new Class<?>[]{ManagedSourceCatalog.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "deployment" -> deployment;
                    case "createSchema" -> {
                        if (!schemas.add(List.of((String) args[0], (String) args[1]))) {
                            throw new AssertionError("Duplicate schema declaration");
                        }
                        yield null;
                    }
                    case "createSchemaIfAbsent" -> schemas.add(List.of((String) args[0], (String) args[1]));
                    case "schemaExists" -> schemas.contains(List.of((String) args[0], (String) args[1]));
                    case "load" -> Optional.ofNullable(definitions.get((SourceTableKey) args[0]));
                    case "create" -> {
                        var row = (SourceTableState) args[0];
                        if (!schemas.contains(List.of(row.key().tenant(), row.key().table().schema()))
                                || row.revision() != 1 || row.version() != 0 || row.rows() != 0
                                || definitions.putIfAbsent(row.key(), row) != null) {
                            throw new AssertionError("Invalid initial definition");
                        }
                        yield null;
                    }
                    case "replaceUnpublishedDefinition" -> {
                        var previous = (SourceTableState) args[0];
                        var current = definitions.get(previous.key());
                        var next = (SourceTableState) args[1];
                        if (current == null || !current.key().equals(next.key())
                                || !current.tableId().equals(next.tableId())
                                || !current.datasetUri().equals(next.datasetUri())
                                || current.generation() != next.generation() || current.revision() != previous.revision()
                                || !current.tableId().equals(previous.tableId())
                                || !current.datasetUri().equals(previous.datasetUri())
                                || current.generation() != previous.generation()
                                || previous.version() != 0 || previous.rows() != 0
                                || !java.util.Arrays.equals(current.schemaSha256(), previous.schemaSha256())
                                || !java.util.Arrays.equals(current.payload(), previous.payload())
                                || current.revision() + 1 != next.revision() || next.version() != 0 || next.rows() != 0) {
                            throw new IllegalStateException("Changed definition");
                        }
                        definitions.put(next.key(), next);
                        yield null;
                    }
                    default -> throw new AssertionError("Unexpected connector authority operation " + method);
                });
    }
}
