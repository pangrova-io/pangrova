package org.pangrova.connector.iceberg.handle;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.IcebergReadableMetricField;

import java.util.List;
import java.util.Objects;

import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;

/** A read-only Iceberg $files selection pinned to one manifest object graph. */
public record IcebergFileTableHandle(
        IcebergManifestTableHandle manifestSelection,
        List<ManifestObject> manifests,
        List<ConnectorTableMetadata.Column> typedColumns,
        boolean entries,
        List<IcebergReadableMetricField> metricFields) implements ConnectorTableHandle {

    public IcebergFileTableHandle(IcebergManifestTableHandle manifestSelection,
            List<ManifestObject> manifests, List<ConnectorTableMetadata.Column> typedColumns) {
        this(manifestSelection, manifests, typedColumns, false, List.of());
    }

    public IcebergFileTableHandle(IcebergManifestTableHandle manifestSelection,
            List<ManifestObject> manifests, List<ConnectorTableMetadata.Column> typedColumns, boolean entries) {
        this(manifestSelection, manifests, typedColumns, entries, List.of());
    }

    /** One child manifest verified independently before the Native scan. */
    public record ManifestObject(String uri, long length, String sha256, int specId, int content) {
        public ManifestObject {
            if (uri == null || uri.isBlank() || length <= 0 || sha256 == null
                    || !Sha256Digests.isSha256Hex(sha256) || specId < 0
                    || (content != 0 && content != 1)) {
                throw new IllegalArgumentException("Invalid pinned Iceberg child manifest");
            }
        }
    }

    public IcebergFileTableHandle {
        Objects.requireNonNull(manifestSelection, "manifestSelection");
        manifests = List.copyOf(Objects.requireNonNull(manifests, "manifests"));
        typedColumns = List.copyOf(Objects.requireNonNull(typedColumns, "typedColumns"));
        metricFields = List.copyOf(metricFields);
        if (typedColumns.isEmpty() || (manifestSelection.empty() && !manifests.isEmpty())) {
            throw new IllegalArgumentException("Invalid Iceberg files selection");
        }
    }

    /** Checks whether the projected SDK metrics have a supported SQL bound representation. */
    public void validateReadableMetricsProjection(List<String> columns) {
        if (columns.stream().noneMatch("readable_metrics"::equalsIgnoreCase)) {
            return;
        }
        metricFields.stream().filter(field -> field.getIcebergType().startsWith("geometry")
                        || field.getIcebergType().startsWith("geography"))
                .findFirst().ifPresent(field -> {
                    throw new UnsupportedOperationException(
                            "Iceberg readable_metrics cannot project GeospatialBound for column " + field.getName());
                });
    }

    public IcebergTableHandle baseTable() {
        return manifestSelection.baseTable();
    }

    public String tableName() {
        return baseTable().tableName() + (entries ? "$entries" : "$files");
    }
}
