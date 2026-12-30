package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.enums.IndexFileCoverage;
import org.pangrova.coordinator.enums.IndexSourceFreshness;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.types.value.TypedRow;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Validate the exact selected declaration and preserve the SQL result layout. */
public final class ManagedIndexDeclarations {
    private ManagedIndexDeclarations() {}

    public record Shape(IndexType type, List<String> columns, Map<String, String> properties) {
        public Shape {
            columns = List.copyOf(columns);
            properties = Map.copyOf(properties);
        }
    }

    /** Resolve SQL column names and bind their canonical schema fingerprint. */
    public static Shape create(CreateIndexStatement statement, QualifiedTableName table,
            ConnectorTableMetadata metadata) {
        if (statement.properties().containsKey("storage")) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "Format publication requires a native storage authority");
        }
        var type = IndexDdlExecutor.parseIndexType(statement.indexType());
        var columns = IndexDdlValidation.validateColumns(table, statement.columnNames(), type, metadata);
        IndexDdlValidation.validateMultiColumnConstraints(type, columns);
        var properties = new LinkedHashMap<>(IndexBuildProperties.canonicalize(type, statement.properties()));
        properties.put(IndexDescriptor.SOURCE_SCHEMA_FINGERPRINT_PROPERTY,
                IndexSchemaFingerprint.of(columns, metadata.typedColumns()));
        return new Shape(type, columns, properties);
    }

    /** Reject a rebuild that would silently follow changed source columns. */
    public static void requireRebuild(IndexDescriptor descriptor, QualifiedTableName table,
            ConnectorTableMetadata metadata) {
        var columns = IndexDdlValidation.validateExistingColumns(table, descriptor.columnNames(),
                descriptor.indexType(), metadata);
        if (!IndexSchemaFingerprint.of(columns, metadata.typedColumns()).equals(descriptor.sourceSchemaFingerprint())) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "Index source declaration changed before rebuild");
        }
    }

    public static List<TypedRow> createResult(UUID id, IndexState state) {
        return IndexDdlExecutor.buildCreateResult(id.toString(), state);
    }

    /** Report only the published transcript. An artifact count is not proof of current file coverage. */
    public static TypedRow showPublication(IndexDescriptor descriptor,
            IndexGenerationManifest publication,
            String currentSnapshot) {
        if (descriptor.state() != IndexState.READY || !publication.indexId().equals(descriptor.indexId())
                || publication.generation() != descriptor.generation()
                || !publication.sourceSnapshot().equals(descriptor.lastIndexedSnapshotId())) {
            throw new IllegalArgumentException("Publication changed during index status observation");
        }
        var freshness = currentSnapshot.equals(publication.sourceSnapshot())
                ? IndexSourceFreshness.UNKNOWN
                : IndexSourceFreshness.SOURCE_CHANGED;
        var status = new IndexStatusReader.Status(currentSnapshot, publication.generation(),
                publication.sourceSnapshot(), publication.publishedAt().toString(), freshness,
                IndexFileCoverage.UNKNOWN, publication.objectCount(),
                null, null, null);
        return status.appendTo(IndexDdlExecutor.descriptorRow(descriptor));
    }

    public static TypedRow show(IndexDescriptor descriptor, boolean status) {
        if (!status) return IndexDdlExecutor.descriptorToRow(descriptor);
        return IndexStatusReader.Status.restricted().appendTo(IndexDdlExecutor.descriptorRow(descriptor));
    }
}
