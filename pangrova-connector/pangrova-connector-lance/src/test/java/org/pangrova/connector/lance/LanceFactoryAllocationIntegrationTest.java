package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import java.nio.file.Path;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real durable catalog evidence for allocation; no Native dataset publication is claimed. */
class LanceFactoryAllocationIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void emptyTableAllocationsKeepSqlInsertAndOverwriteSeparateFromPhysicalCreate() throws Exception {
        String name = "allocation_" + UUID.randomUUID();
        var fixture = new LanceManagedSourceFixture(name, warehouse);
        var sdk = new LanceNativeSdkFixture(fixture, warehouse);
        var input = LancePgSdkTestInputs.stream(warehouse, "empty-allocation", 1);
        var allocated = sdk.allocate(input, warehouse.resolve("empty.lance").toString(), "empty-allocation",
                LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 0, LancePgSdkTestInputs.SCHEMA);
        var table = allocated.output().table();
        var store = fixture.store();
        var connector = new LanceConnectorFactory().create(name, Map.of("warehouse", warehouse.toString()), new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() { return Optional.empty(); }
            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() { return Optional.of(fixture.authority()); }
        });
        var session = LanceSplitManagerTest.session("tenant-a");
        var metadata = connector.getMetadata(session);
        var actual = metadata.getTableHandle(session, table.table());
        assertThat(actual).isNotNull();
        var anotherView = connector.getMetadata(session);
        assertThat(anotherView).isNotSameAs(metadata);
        assertThat(anotherView.getTableHandle(session, table.table())).isEqualTo(actual);
        assertThat(((LanceTableHandle) actual).tableId()).isEqualTo(table.tableId());
        var insert = (LanceOutputHandle) metadata.beginInsert(session, actual);
        var overwrite = (LanceOutputHandle) metadata.beginOverwrite(session, actual);
        assertThat(insert.allocation().operation()).isEqualTo(NativeWriteOperation.CREATE);
        assertThat(insert.writeMode()).isEqualTo("INSERT");
        assertThat(overwrite.allocation().operation()).isEqualTo(NativeWriteOperation.CREATE);
        assertThat(overwrite.writeMode()).isEqualTo("OVERWRITE");
        assertThat(overwrite.allocation().writeId()).isNotEqualTo(insert.allocation().writeId());
        assertThat(metadata.getTableMetadata(session, actual).typedColumns().get(0).type()).isEqualTo(PangrovaType.INTEGER);
        assertThatThrownBy(() -> metadata.beginInsert(LanceSplitManagerTest.session("tenant-b"), actual))
                .isInstanceOf(SecurityException.class);
        store.drop(table);
        assertThatThrownBy(() -> metadata.getTableMetadata(session, actual))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("incarnation");
    }
    @Test
    void emptyDefinitionChangesKeepParameterizedTypesPropertiesAndRejectUnretainedReaders() {
        String name = "evolution_" + UUID.randomUUID();
        var fixture = new LanceManagedSourceFixture(name, warehouse);
        var metadata = new LanceMetadata(name, warehouse.toString(), fixture::store, Optional.of(schemaPort()));
        var session = LanceSplitManagerTest.session("tenant-a");
        var tableName = new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "items");
        metadata.createSchema(session, "db", Map.of());
        var original = (LanceOutputHandle) metadata.createTable(session,
                new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata(tableName, List.of("id"),
                        List.of(new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column(
                                "id", PangrovaType.INTEGER)), Map.of()));
        assertThat(metadata.getTableMetadata(session, original.table()).columns()).containsExactly("id");
        var initialSelection = metadata.bindRead(session, original.table());
        var decimal = new org.pangrova.types.primitive.DecimalType(31, 9);
        var declaration = new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column(
                "price", PangrovaType.DECIMAL, java.util.OptionalInt.empty(), decimal);
        metadata.addColumn(session, original.table(), declaration, Map.of(), null);
        var added = metadata.getTableHandle(session, tableName);
        assertThat(metadata.getTableMetadata(session, added).typedColumns().get(1).parameterizedType())
                .isEqualTo(decimal);
        // Earlier replaced, unpublished definitions have no durable historical declaration.
        // Only the exact definition preceding first publication remains a valid EMPTY snapshot.
        assertThatThrownBy(() -> metadata.getTableMetadata(session, original.table()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact durable evidence");
        assertThatThrownBy(() -> metadata.validateReadBinding(session, initialSelection))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact durable evidence");
        assertThatThrownBy(() -> metadata.beginInsert(session, original.table()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("stale");
        assertThatThrownBy(() -> metadata.dropColumn(session, original.table(), "id"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact durable evidence");
        metadata.renameColumn(session, added, "price", "amount");
        var renamed = metadata.getTableHandle(session, tableName);
        assertThat(metadata.getTableMetadata(session, renamed).columns()).containsExactly("id", "amount");
        metadata.dropColumn(session, renamed, "amount");
        var remaining = metadata.getTableHandle(session, tableName);
        assertThat(metadata.getTableMetadata(session, remaining).columns()).containsExactly("id");
        var array = new org.pangrova.types.ArrayType(org.pangrova.types.primitive.BigIntType.INSTANCE);
        metadata.addColumn(session, remaining,
                new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column(
                        "tags", PangrovaType.ARRAY, java.util.OptionalInt.empty(), array),
                Map.of("pangrova.array.element.tags", "BIGINT"), null);
        var withArray = metadata.getTableHandle(session, tableName);
        metadata.renameColumn(session, withArray, "tags", "labels");
        var labels = metadata.getTableHandle(session, tableName);
        assertThat(metadata.getTableMetadata(session, labels).properties())
                .containsEntry("pangrova.array.element.labels", "BIGINT").doesNotContainKey("pangrova.array.element.tags");
        metadata.dropColumn(session, labels, "labels");
        var finalDefinition = metadata.getTableHandle(session, tableName);
        assertThat(metadata.getTableMetadata(session, finalDefinition).properties())
                .doesNotContainKey("pangrova.array.element.labels");
        assertThatThrownBy(() -> metadata.dropColumn(session, finalDefinition, "id"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("non-final");
        assertThatThrownBy(() -> metadata.addColumn(session, finalDefinition, "with_default", PangrovaType.INTEGER, 1))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> metadata.renameColumn(session, finalDefinition, "id", "_pangrova_logical_row_id"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** Test-only schema observations; no Native publication or physical schema qualification claimed. */
    private static NativeDatasetControlPlane schemaPort() {
        return new NativeDatasetControlPlane() {
            @Override public byte[] schemaFingerprint(org.pangrova.connector.api.session.ConnectorSession session,
                    List<org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column> columns) {
                return org.pangrova.common.crypto.Sha256Digests.sha256().digest(
                        columns.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }

            @Override public org.pangrova.connector.api.metadata.NativeDatasetScanPage scanPartitions(
                    org.pangrova.connector.api.session.ConnectorSession session,
                    org.pangrova.connector.api.metadata.AcceptedSourceSnapshot snapshot,
                    java.util.OptionalLong afterPartitionId, int pageSize,
                org.pangrova.connector.api.metadata.SplitPlanningBudget budget) { throw new AssertionError(); }

            @Override public void cleanupSourceObjects(org.pangrova.connector.api.session.ConnectorSession session,
                    org.pangrova.connector.api.metadata.SourcePublicationReservation reservation) {
                throw new AssertionError();
            }

            @Override public org.pangrova.connector.api.metadata.NativeWritePreparation prepareWrite(
                    org.pangrova.connector.api.session.ConnectorSession session,
                    org.pangrova.connector.api.metadata.ConnectorOutputTableHandle output, List<byte[]> fragments,
                    org.pangrova.connector.api.commit.DistributedWriteCommitContext context,
                    org.pangrova.connector.api.metadata.SourcePublicationReservation reservation) {
                throw new AssertionError();
            }
        };
    }
}
