package org.pangrova.connector.paimon;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.apache.paimon.table.system.PartitionsTable;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.ConnectorDerivedQuery;
import org.pangrova.connector.api.metadata.table.ConnectorDerivedTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonFilesTableHandle;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonServingCatalog.Selected;

/** The public partition relation and its private input share one immutable accepted publication. */
final class PaimonAcceptedManifestReads {
    private PaimonAcceptedManifestReads() {}

    interface Relation extends ConnectorTableHandle {
        Input source();
        @Override default Optional<TableIdentity> tableIdentity() {
            return Optional.of(PaimonRetainedReadSelection.tableIdentity(source().boundary().publication().root()));
        }
    }

    record Input(SourceTableKey table, Selected boundary, MetadataTableKind kind, long version) implements Relation {
        @Override public Input source() { return this; }
        @Override public String toString() { return "PaimonManifest[" + kind + ",version=" + version + "]"; }

        @Override public Input withTimeTravelSnapshot(String token) {
            long target = Long.parseLong(token);
            if (target <= 0 || target > boundary.publication().snapshot() || !Long.toString(target).equals(token)) {
                throw new IllegalArgumentException("Invalid Paimon metadata snapshot");
            }
            return new Input(table, boundary, kind, target);
        }
    }

    private record Partitions(Input source, Optional<ConnectorReadSelection> selected)
            implements Relation, ConnectorDerivedTableHandle {
        @Override public ConnectorDerivedQuery derivedQuery() {
            return PaimonPartitionReadBinder.query(selected.orElseThrow());
        }
        @Override public Partitions withTimeTravelSnapshot(String token) {
            return new Partitions(source.withTimeTravelSnapshot(token), Optional.empty());
        }
    }

    static Relation discover(PaimonServingCatalog host, ConnectorSession session, String catalog,
            SourceTableKey table, Selected selected, MetadataTableKind kind) {
        var input = qualify(host, catalog, table, selected, kind);
        return kind == MetadataTableKind.PARTITIONS ? new Partitions(input, Optional.empty()) : input;
    }

    private static Input qualify(PaimonServingCatalog host, String catalog, SourceTableKey table,
            Selected selected, MetadataTableKind kind) {
        var publication = selected.publication();
        var root = publication.root();
        if (!table.tenant().equals(root.tenant()) || !catalog.equals(root.deployment().catalog())
                || !table.table().schema().equals(root.schema()) || !table.table().table().equals(root.table())
                || !root.deployment().equals(selected.declaration().deployment()) || !"main".equals(root.branch())
                || !root.schemaFingerprint().equals(selected.seed().fingerprint())) {
            throw new SecurityException("Paimon manifest selection is outside its original root");
        }
        if (!host.supportsManifestMetadata(selected, kind)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "The original Paimon catalog has not qualified Native " + kind.suffix() + " metadata");
        }
        return new Input(table, selected, kind, publication.snapshot());
    }

    static ConnectorReadSelection bind(PaimonServingCatalog host, ConnectorSession session, String catalog,
            String tenant, Relation handle) {
        var requested = handle.source();
        var table = requested.table();
        if (!table.tenant().equals(tenant)) throw new SecurityException("Paimon metadata tenant changed");
        var selected = host.select(session, table, OptionalLong.of(requested.version())).orElseThrow();
        var observed = requested.boundary();
        if ((!selected.publication().root().equals(observed.publication().root())
                && !observed.publication().root().followsOriginal(selected.publication().root()))
                || !selected.declaration().equals(observed.declaration())
                || selected.publication().snapshot() != requested.version()
                || (requested.version() == observed.publication().snapshot()
                    && !selected.equals(observed.physical()))) {
            throw new IllegalStateException("Paimon metadata changed since discovery");
        }
        var input = qualify(host, catalog, table, selected, requested.kind());
        var name = new SchemaTableName(table.table().schema(), table.table().table() + "$" + requested.kind().suffix());
        var identity = selected.publication().reference().readIdentity();
        var files = selection(input, name,
                PaimonFilesTableHandle.projection(input.kind() == MetadataTableKind.PARTITIONS),
                identity);
        if (!(handle instanceof Partitions partitions)) return files;
        if (partitions.selected().isPresent() && !partitions.selected().orElseThrow().equals(files)) {
            throw new IllegalStateException("Paimon partition input differs from its retained publication");
        }
        return selection(new Partitions(input, Optional.of(files)), name,
                PaimonTypeMapper.toPangrovaColumns(PartitionsTable.TABLE_TYPE),
                PaimonPartitionReadBinder.identity(files));
    }

    private static ConnectorReadSelection selection(Relation handle, SchemaTableName name,
            List<ConnectorTableMetadata.Column> columns, String identity) {
        var table = new ConnectorTableMetadata(name, columns.stream().map(ConnectorTableMetadata.Column::name).toList(),
                columns, Map.of());
        return new ConnectorReadSelection(handle, new ConnectorTableReadMetadata(table, TableDeclarationEvidence.EXACT),
                TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(handle.source().version()),
                identity, Optional.empty(), Optional.empty(), Optional.empty());
    }
}
