package org.pangrova.connector.paimon;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.schema.TableSchema;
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

    static ConnectorReadSelection from(PaimonRetainedPublication publication, FileStoreTable table,
            TableStatistics statistics) {
        if (!publication.root().scope().tableRoot().equals(table.location().toString())) {
            throw new IllegalStateException("Retained Paimon selected table differs from the accepted publication");
        }
        return fromSchema(publication, table.schema(), statistics);
    }

    static ConnectorReadSelection fromMetadata(PaimonRetainedPublication publication, TableSchema schema) {
        return fromSchema(publication, schema, TableStatistics.UNKNOWN);
    }

    static ConnectorReadSelection forMutation(PaimonRetainedPublication publication, TableSchema schema) {
        var read = fromMetadata(publication,schema);
        var original = (Handle) read.handle();
        return read.withHandle(new Handle(original.identity(),original.readIdentity(),original.snapshot(),
                original.partitionKeys(),schema.primaryKeys()));
    }

    private static ConnectorReadSelection fromSchema(PaimonRetainedPublication publication, TableSchema schema,
            TableStatistics statistics) {
        return fromDeclaration(publication.root(), schema, statistics, ReadSnapshotState.SNAPSHOT,
                OptionalLong.of(publication.snapshot()), publication.reference().readIdentity());
    }

    static ConnectorReadSelection afterAddition(org.pangrova.protocol.catalog.PaimonServingCatalog.Selected view,
            TableStatistics statistics) {
        var publication = view.publication();
        return fromDeclaration(view.targetRoot(), PaimonPublishedAddition.declared(view), statistics,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(publication.snapshot()),
                publication.reference().readIdentity());
    }

    static ConnectorReadSelection fromInitial(org.pangrova.protocol.catalog.PaimonServingCatalog.Initial initial,
            TableSchema schema) {
        var root = initial.root();
        String identity = org.pangrova.connector.api.metadata.EmptyPaimonReadProof.sourceIdentity(
                root.tableUuid(), initial.revision(), root.schemaFingerprint());
        return fromDeclaration(root, schema, new TableStatistics(0, 0, 0, Map.of()),
                ReadSnapshotState.EMPTY, OptionalLong.empty(), identity);
    }

    private static ConnectorReadSelection fromDeclaration(PaimonRetainedPublication.Root root, TableSchema schema,
            TableStatistics statistics, ReadSnapshotState state, OptionalLong snapshot, String selectedIdentity) {
        var columns = declaration(root, schema);
        var fields = columns.typedColumns();
        var declaration = new ConnectorTableReadMetadata(columns, TableDeclarationEvidence.EXACT);
        var identity = tableIdentity(root);
        var handle = new Handle(identity, selectedIdentity, snapshot, schema.partitionKeys(),List.of());
        var schemaIdentity = new ConnectorReadSchemaIdentity(identity, "paimon.branch-fields.v1:" + root.branch(),
                fields, FieldIdStability.SELECTED_SOURCE);
        return new ConnectorReadSelection(handle, declaration, statistics, state, snapshot, handle.readIdentity(),
                Optional.of(schemaIdentity), Optional.empty(),
                snapshot.isPresent() ? Optional.of(PaimonRetainedPhysicalOwners.owner(root)) : Optional.empty());
    }

    static ConnectorTableMetadata declaration(PaimonRetainedPublication.Root root, TableSchema schema) {
        if (root.schemaId() != schema.id()
                || !root.schemaFingerprint().equals(PaimonTableIdentity.schemaFingerprint(schema))) {
            throw new IllegalStateException("Retained Paimon selected schema differs from the accepted publication");
        }
        // The caller has established exact accepted schema membership (or the owned SDK closure).
        // The SDK's synthesized UUID or a caller's same-field declaration cannot substitute for it.
        // FileStoreTable synthesizes its path when the SDK opens a seed. Make the
        // retained declaration identical before and after opening, using only the accepted root.
        var options = new java.util.HashMap<>(schema.options());
        String observedPath = options.putIfAbsent("path", root.scope().tableRoot());
        if (observedPath != null && !observedPath.equals(root.scope().tableRoot())) {
            throw new IllegalStateException("Retained Paimon SDK options changed the accepted physical root");
        }
        var fields = PaimonTypeMapper.toPangrovaColumns(schema.logicalRowType(), options);
        return new ConnectorTableMetadata(new SchemaTableName(root.schema(), root.table()),
                fields.stream().map(ConnectorTableMetadata.Column::name).toList(), fields, options);
    }

    static TableIdentity tableIdentity(PaimonRetainedPublication.Root root) {
        return new TableIdentity("PAIMON", root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint());
    }

    /** No mutable catalog operation or ordinary SDK dispatch capability is attached to this handle. */
    private record Handle(TableIdentity identity, String readIdentity, OptionalLong snapshot,
            List<String> partitionKeys, List<String> mutationKeyColumns) implements ConnectorTableHandle {
        private Handle {
            partitionKeys = List.copyOf(partitionKeys);
            mutationKeyColumns = List.copyOf(mutationKeyColumns);
        }

        @Override public org.pangrova.connector.api.enums.DeleteMutationMode plannedDeleteMode() {
            return mutationKeyColumns.isEmpty() ? org.pangrova.connector.api.enums.DeleteMutationMode.COPY_ON_WRITE
                    : org.pangrova.connector.api.enums.DeleteMutationMode.MATCHED_ROWS;
        }

        @Override public org.pangrova.connector.api.enums.MergeMutationMode mergeMutationMode() {
            return mutationKeyColumns.isEmpty() ? org.pangrova.connector.api.enums.MergeMutationMode.COPY_ON_WRITE
                    : org.pangrova.connector.api.enums.MergeMutationMode.ORDERED_ACTIONS;
        }

        @Override public Optional<TableIdentity> tableIdentity() { return Optional.of(identity); }

        @Override
        public ConnectorTableHandle withTimeTravelSnapshot(String snapshotToken) {
            if (!mutationKeyColumns.isEmpty() || snapshot.isEmpty() || !Long.toString(snapshot.getAsLong()).equals(snapshotToken)) {
                throw new IllegalArgumentException("Retained Paimon read selector is immutable");
            }
            return this;
        }

        @Override public String toString() {
            return snapshot.isPresent() ? "PaimonRetainedSelection[snapshot=" + snapshot.getAsLong() + "]"
                    : "PaimonRetainedSelection[empty]";
        }
    }
}
