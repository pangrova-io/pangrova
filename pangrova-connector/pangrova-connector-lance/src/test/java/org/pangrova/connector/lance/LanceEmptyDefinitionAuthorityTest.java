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
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual SDK schema oracle and real catalog CAS; no Native publication is simulated. */
class LanceEmptyDefinitionAuthorityTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void emptyReadAndWriteMustUseExactCurrentDefinition() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    @Test
    void explicitEventDefinitionIsMetadataButNotAnOrdinaryDataSnapshot() throws Exception {
        verifyEventDeclaration(MigratedPostgres.create(), warehouse);
    }

    static void verifyEventDeclaration(DataSource source, Path warehouse) throws Exception {
        String catalog = "event_definition";
        var store = new LanceCatalogStore(authority(source, warehouse, catalog));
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

    static void verify(DataSource source, Path warehouse) throws Exception {
        String catalog = "empty_definition";
        var store = new LanceCatalogStore(authority(source, warehouse, catalog));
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

    private static JdbcManagedSourceCatalog authority(DataSource source, Path warehouse, String catalog) throws Exception {
        var deployment = new SourceCatalogDeployment(catalog, UUID.randomUUID().toString(), 1);
        try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                VALUES (?,'CONNECTOR','lance','ACTIVE',?::jsonb,?,1)
                """)) {
            statement.setString(1, catalog);
            statement.setString(2, LanceOutputHandleCodec.MAPPER.writeValueAsString(Map.of("warehouse", warehouse.toString())));
            statement.setString(3, deployment.incarnation());
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
        return new JdbcManagedSourceCatalog(source, deployment, ignored -> { throw new AssertionError(); },
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal, Set<String> names) {
                        throw new AssertionError();
                    }
                    @Override public void requireCurrent(Connection connection, String principal, List<ModelSnapshot> expected) {
                        throw new AssertionError();
                    }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
    }
}
