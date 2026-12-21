package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.DeleteMutationMode;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceTableHandleTest {
    @Test
    void onlyPublishedRemoteTablesCanRequireStableDeletion() {
        var id = LanceColumn.from(new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column(
                "id", PangrovaType.BIGINT));
        var name = new SchemaTableName("db", "items");
        var original = new LanceTableHandle("catalog", "tenant", name, "table-id", "s3://bucket/items",
                List.of(id), Map.of(), new byte[32], 1, 2, 5);
        var empty = new LanceTableHandle("catalog", "tenant", name, "table-id", "s3://bucket/items",
                List.of(id), Map.of(), new byte[32], 0, 1, 0);
        var local = new LanceTableHandle("catalog", "tenant", name, "table-id", "file:///warehouse/items",
                List.of(id), Map.of(), new byte[32], 1, 2, 5);
        assertThat(original.plannedDeleteMode()).isEqualTo(DeleteMutationMode.STABLE_ROWS);
        assertThat(empty.plannedDeleteMode()).isEqualTo(DeleteMutationMode.COPY_ON_WRITE);
        assertThat(local.plannedDeleteMode()).isEqualTo(DeleteMutationMode.COPY_ON_WRITE);
    }

    @Test
    void ordinaryOssDeletionRequiresStableSelectionWithoutGrantingTakeOrIndexAccess() {
        var id = LanceColumn.from(new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column(
                "id", PangrovaType.BIGINT));
        var table = new LanceTableHandle("catalog", "tenant", new SchemaTableName("db", "items"), "table-id",
                "oss://bucket/items", List.of(id), Map.of(), new byte[32], 1, 2, 5);

        assertThat(table.requiresStableRowIdentity()).isTrue();
        assertThat(table.plannedDeleteMode()).isEqualTo(DeleteMutationMode.STABLE_ROWS);
        assertThat(table.supportsStableRowTake()).isFalse();
        var draft = new LanceTableHandle("catalog", "tenant", table.table(), "table-id",
                table.datasetUri(), table.columns(), Map.of(), new byte[32], 0, 1, 0);
        assertThat(draft.plannedDeleteMode()).isEqualTo(DeleteMutationMode.COPY_ON_WRITE);
        var session = LanceSplitManagerTest.session("tenant");
        var metadata = new LanceMetadata("catalog", "oss://bucket", () -> {
            throw new AssertionError("Unexpected access to S3 index authority");
        }, java.util.Optional.empty());
        assertThatThrownBy(() -> metadata.invalidatedBtree(session, table, 1, "by_id"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("S3 snapshot");
        assertThatThrownBy(() -> metadata.scalarIndexTable(session, table.table(), 1))
                .isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class)
                .hasMessageContaining("Native dataset control port");
        assertThatThrownBy(() -> metadata.officialIndexField(session, table, 1, "id"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("S3 snapshot");
    }

    @Test
    void capabilitiesAdvertiseWriteAndDeleteSupport() {
        assertThat(LanceTableHandle.CAPABILITIES.supportsWrite()).isTrue();
        assertThat(LanceTableHandle.CAPABILITIES.supportsDelete()).isTrue();
        assertThat(LanceTableHandle.CAPABILITIES.supportsSnapshotIsolation()).isTrue();
        assertThat(LanceTableHandle.CAPABILITIES.supportsAbort()).isTrue();
    }

    @Test
    void acceptsTheConnectorsCanonicalStringVersionAndRejectsOtherTokens() {
        var column = LanceColumn.from(new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column(
                "id", PangrovaType.BIGINT));
        var current = new LanceTableHandle(
                "catalog", "tenant", new SchemaTableName("db", "items"), "table-id",
                "file:///warehouse/items", List.of(column), Map.of(), new byte[32], 1, 1, 1);

        var selected = (LanceTableHandle) current.withTimeTravelSnapshot("7");

        assertThat(selected.version()).isEqualTo(7);
        for (String token : List.of("opaque", "0", "-1", "07")) {
            assertThatThrownBy(() -> current.withTimeTravelSnapshot(token))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
