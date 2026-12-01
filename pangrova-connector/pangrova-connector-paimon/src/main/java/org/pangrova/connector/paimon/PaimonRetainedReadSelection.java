package org.pangrova.connector.paimon;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

/** Selected schema from the reconciled retained SDK input, not a live catalog lookup. */
final class PaimonRetainedReadSelection {
    private PaimonRetainedReadSelection() {}

    static ConnectorReadSelection from(PaimonRetainedPublication publication, FileStoreTable table, int files) {
        var root = publication.root();
        var schema = table.schema();
        if (!root.scope().tableRoot().equals(table.location().toString()) || root.schemaId() != schema.id()
                || !root.schemaFingerprint().equals(PaimonTableIdentity.schemaFingerprint(schema))) {
            throw new IllegalStateException("Retained Paimon selected schema differs from the accepted publication");
        }
        // The immutable closure already verified the exact schema object, including its options.
        // A caller's same-field schema or the SDK's synthesized UUID cannot replace that evidence.
        var options = schema.options();
        var fields = PaimonTypeMapper.toPangrovaColumns(schema.logicalRowType(), options);
        var declaration = new ConnectorTableReadMetadata(new ConnectorTableMetadata(
                new SchemaTableName(root.schema(), root.table()),
                fields.stream().map(ConnectorTableMetadata.Column::name).toList(), fields, options),
                TableDeclarationEvidence.EXACT);
        var identity = new TableIdentity("PAIMON", root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint());
        var handle = new Handle(identity, publication.reference().readIdentity(), publication.snapshot(),
                schema.partitionKeys());
        var schemaIdentity = new ConnectorReadSchemaIdentity(identity, "paimon.branch-fields.v1:" + root.branch(),
                fields, FieldIdStability.SELECTED_SOURCE);
        return new ConnectorReadSelection(handle, declaration, new TableStatistics(-1, -1, files, Map.of()),
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(publication.snapshot()), handle.readIdentity(),
                Optional.of(schemaIdentity), Optional.empty());
    }

    /** No mutable catalog operation or ordinary SDK dispatch capability is attached to this handle. */
    private record Handle(TableIdentity identity, String readIdentity, long snapshot,
            List<String> partitionKeys) implements ConnectorTableHandle {
        private Handle {
            partitionKeys = List.copyOf(partitionKeys);
        }

        @Override public Optional<TableIdentity> tableIdentity() { return Optional.of(identity); }

        @Override
        public ConnectorTableHandle withTimeTravelSnapshot(String snapshotToken) {
            if (!Long.toString(snapshot).equals(snapshotToken)) {
                throw new IllegalArgumentException("Retained Paimon read selector is immutable");
            }
            return this;
        }

        @Override public String toString() { return "PaimonRetainedSelection[snapshot=" + snapshot + "]"; }
    }
}
