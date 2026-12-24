package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.ConnectorIndexCapabilities;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

/** Selected-source fixture for PG coverage lifecycle tests; not a real storage connector. */
final class NativeIndexCoverageReadMetadata implements ConnectorMetadata {
    private final QualifiedTableName name;
    private final SnapshotAwareMetadata snapshots;
    private final boolean selectedInventoryAvailable;

    NativeIndexCoverageReadMetadata(QualifiedTableName name, SnapshotAwareMetadata snapshots) {
        this(name, snapshots, true);
    }

    NativeIndexCoverageReadMetadata(QualifiedTableName name, SnapshotAwareMetadata snapshots,
            boolean selectedInventoryAvailable) {
        this.name = name;
        this.snapshots = snapshots;
        this.selectedInventoryAvailable = selectedInventoryAvailable;
    }

    static String ownerIdentity() {
        return org.pangrova.common.crypto.Sha256Digests.sha256Hex("native-coverage-test-items-owner");
    }

    @Override
    public Optional<ConnectorIndexCapabilities> getScopedIndexSupport(ConnectorSession session) {
        return Optional.of(new ConnectorIndexCapabilities() {
            @Override
            public Optional<SnapshotAwareMetadata> getSnapshotAwareMetadata(String schema, String table) {
                return Optional.of(snapshots);
            }

            @Override
            public Optional<List<SnapshotDataFile>> selectedScalarFiles(ConnectorReadSelection source) {
                if (!selectedInventoryAvailable) return Optional.empty();
                validateSelectedSourceOwner(source);
                return Optional.of(snapshots.listFilesAtSnapshot(((Handle) source.handle()).snapshot()));
            }

            @Override
            public Optional<PhysicalSourceOwner> validateSelectedSourceOwner(ConnectorReadSelection source) {
                assertThat(source.handle()).isInstanceOf(Handle.class);
                assertThat(source.sourceIdentity()).isEqualTo(((Handle) source.handle()).snapshot());
                return Optional.of(new PhysicalSourceOwner(ownerIdentity()));
            }
        });
    }

    @Override
    public Optional<SnapshotAwareMetadata> getSnapshotAwareMetadata(String schema, String table) {
        return Optional.of(snapshots);
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session) {
        return List.of();
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
        return List.of();
    }

    @Override
    public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
        throw new UnsupportedOperationException("createSchema not supported");
    }

    @Override
    public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
        throw new SchemaNotFoundException(schemaName);
    }

    @Override
    public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName table) {
        return new Handle("");
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
        return new ConnectorTableMetadata(new SchemaTableName(name.schema(), name.table()),
                List.of("embedding"), columns(), Map.of());
    }

    @Override
    public ConnectorReadSelection bindRead(ConnectorSession session, ConnectorTableHandle table) {
        String snapshot = ((Handle) table).snapshot().isBlank()
                ? snapshots.currentSnapshotId().orElseThrow() : ((Handle) table).snapshot();
        var declaration = new ConnectorTableReadMetadata(getTableMetadata(session, table),
                TableDeclarationEvidence.EXACT);
        return new ConnectorReadSelection(new Handle(snapshot), declaration,
                TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(Long.parseLong(snapshot)),
                snapshot, Optional.of(new ConnectorReadSchemaIdentity(
                        new TableIdentity("fixture", "items-owner", "/fixture/items", "schema-v1"),
                        "fixture.field-ids", columns(), FieldIdStability.NON_REUSABLE_NAMESPACE)),
                Optional.empty(), Optional.of(new PhysicalSourceOwner(ownerIdentity())));
    }

    @Override
    public void validateReadBinding(ConnectorSession session, ConnectorReadSelection selected) {
        assertThat(selected).isEqualTo(bindRead(session, selected.handle()));
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
        return Map.of();
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
        return TableStatistics.UNKNOWN;
    }

    static List<ConnectorTableMetadata.Column> columns() {
        return List.of(new ConnectorTableMetadata.Column("embedding", PangrovaType.VECTOR, OptionalInt.of(1),
                new VectorType(4, VectorElementType.FLOAT)));
    }

    record Handle(String snapshot) implements ConnectorTableHandle {
        @Override public ConnectorTableHandle withTimeTravelSnapshot(String token) { return new Handle(token); }
    }
}
