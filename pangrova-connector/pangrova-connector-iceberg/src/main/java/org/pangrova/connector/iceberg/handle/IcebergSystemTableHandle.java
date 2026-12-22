package org.pangrova.connector.iceberg.handle;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

import org.pangrova.connector.iceberg.enums.IcebergSystemTableKind;
import org.pangrova.types.MapType;
import org.pangrova.types.mapping.PangrovaTypeConverter;
import org.pangrova.types.primitive.VarcharType;
import org.pangrova.types.primitive.temporal.TimestampType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;

/** Immutable, read-only reference to one Iceberg metadata-table version. */
public record IcebergSystemTableHandle(
        IcebergTableHandle baseTable,
        IcebergSystemTableKind kind,
        String tableUuid,
        String metadataLocation,
        long metadataLength,
        Optional<String> acceptedMembership) implements ConnectorTableHandle {


    public IcebergSystemTableHandle {
        Objects.requireNonNull(baseTable, "baseTable");
        Objects.requireNonNull(kind, "kind");
        acceptedMembership.ifPresent(digest ->
                org.pangrova.common.crypto.Sha256Digests.requireSha256(digest, "Iceberg metadata membership"));
        if (tableUuid == null || tableUuid.isBlank()) {
            throw new IllegalArgumentException("Iceberg metadata base UUID is required");
        }
        if (metadataLocation == null || metadataLocation.isBlank()) {
            throw new IllegalArgumentException("metadataLocation must be nonblank");
        }
        if (metadataLength <= 0) {
            throw new IllegalArgumentException("metadataLength must be positive");
        }
    }

    public String tableName() {
        return baseTable.tableName() + "$" + kind.suffix();
    }

    public String sourceIdentity() {
        return acceptedMembership.map(digest -> "iceberg-json:" + digest + ":" + kind.suffix())
                .orElse(metadataLocation);
    }

    /** Exact public metadata schema, shared by catalog validation and split read. */
    public List<ConnectorTableMetadata.Column> typedColumns() {
        return switch (kind) {
            case SNAPSHOTS -> List.of(
                    new ConnectorTableMetadata.Column("committed_at", PangrovaType.TIMESTAMP_TZ,
                            OptionalInt.of(1), TimestampType.WITH_TIMEZONE),
                    column("snapshot_id", PangrovaType.BIGINT, 2),
                    column("parent_id", PangrovaType.BIGINT, 3),
                    column("operation", PangrovaType.VARCHAR, 4),
                    column("manifest_list", PangrovaType.VARCHAR, 5),
                    new ConnectorTableMetadata.Column("summary", PangrovaType.MAP, OptionalInt.of(6),
                            new MapType(VarcharType.UNBOUNDED, VarcharType.UNBOUNDED)));
            case REFS -> List.of(
                    column("name", PangrovaType.VARCHAR, 1),
                    column("type", PangrovaType.VARCHAR, 2),
                    column("snapshot_id", PangrovaType.BIGINT, 3),
                    column("max_reference_age_in_ms", PangrovaType.BIGINT, 4),
                    column("min_snapshots_to_keep", PangrovaType.INTEGER, 5),
                    column("max_snapshot_age_in_ms", PangrovaType.BIGINT, 6));
            case HISTORY -> List.of(
                    new ConnectorTableMetadata.Column("made_current_at", PangrovaType.TIMESTAMP_TZ,
                            OptionalInt.of(1), TimestampType.WITH_TIMEZONE),
                    column("snapshot_id", PangrovaType.BIGINT, 2),
                    column("parent_id", PangrovaType.BIGINT, 3),
                    column("is_current_ancestor", PangrovaType.BOOLEAN, 4));
        };
    }

    private static ConnectorTableMetadata.Column column(String name, PangrovaType type, int fieldId) {
        return new ConnectorTableMetadata.Column(name, type, OptionalInt.of(fieldId),
                PangrovaTypeConverter.toType(type));
    }
}
