package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.indexing.api.descriptor.IndexTypeCompatibility;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.index.NativeIndexCapability;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.indexing.api.enums.IndexType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;

/**
 * Validates preconditions for index DDL operations: table existence,
 * column compatibility, multi-column constraints, and native capability overlap.
 */
final class IndexDdlValidation {

    private static final Logger LOG = LoggerFactory.getLogger(IndexDdlValidation.class);

    private IndexDdlValidation() {}

    record Source(ConnectorTableMetadata table, RetainedCatalogDeployment deployment) {}

    static Source resolveTable(QualifiedTableName ref, CatalogRegistry catalogs, ConnectorSession session) {
        return resolve(ref, catalogs, session, OptionalLong.empty());
    }

    static Source resolveScalarTable(QualifiedTableName ref, CatalogRegistry catalogs,
            ConnectorSession session, long version) {
        return resolve(ref, catalogs, session, OptionalLong.of(version));
    }

    private static Source resolve(QualifiedTableName ref, CatalogRegistry catalogs,
            ConnectorSession session, OptionalLong scalarVersion) {
        if (!ref.catalog().equals(session.getCatalog().orElse(null))
                || !ref.schema().equals(session.getSchema().orElse(null))) {
            throw new org.pangrova.security.api.exception.AccessDeniedException("Index source outside connector scope");
        }
        var deployment = RetainedCatalogDeployment.open(catalogs, ref.catalog(),
                session.getProperties().get("tenant_id"));
        var metadata = deployment.queryCatalog(session).metadata();
        var name = new SchemaTableName(ref.schema(), ref.table());
        ConnectorTableHandle table;
        if (scalarVersion.isPresent()) {
            if (!(metadata instanceof org.pangrova.connector.api.metadata.ScalarIndexPublicationMetadata scalar)) {
                throw new UnsupportedOperationException("Catalog cannot publish a format B-tree");
            }
            table = scalar.scalarIndexTable(session, name, scalarVersion.getAsLong());
            if (table == null) throw new IllegalArgumentException("Missing scalar index table");
        } else {
            table = metadata.getTableHandle(session, name);
            if (table == null) {
                throw new PangrovaException(PangrovaErrorCode.METADATA_TABLE_NOT_FOUND, "Table not found: " + ref);
            }
        }
        var result = metadata.getTableMetadata(session, table);
        deployment.verifyCurrent();
        return new Source(result, deployment);
    }

    static List<String> validateColumns(QualifiedTableName ref, List<String> columns,
                                        IndexType indexType, ConnectorTableMetadata tableMeta) {
        return validateColumns(ref, columns, indexType, tableMeta, false);
    }

    static List<String> validateExistingColumns(QualifiedTableName ref, List<String> columns,
                                                IndexType indexType, ConnectorTableMetadata tableMeta) {
        return validateColumns(ref, columns, indexType, tableMeta, true);
    }

    private static List<String> validateColumns(QualifiedTableName ref, List<String> columns,
                                                IndexType indexType, ConnectorTableMetadata tableMeta,
                                                boolean alreadyResolved) {
        List<String> resolvedColumns = new ArrayList<>(columns.size());
        for (String col : columns) {
            ConnectorTableMetadata.Column matched;
            try {
                matched = alreadyResolved
                        ? org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint.resolveExactColumn(
                                col, tableMeta.typedColumns())
                        : org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint.resolveColumn(
                                col, tableMeta.typedColumns());
            } catch (IllegalArgumentException failure) {
                throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                        failure.getMessage() + " in table " + ref, failure);
            }
            if (resolvedColumns.contains(matched.name())) {
                throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                        "Duplicate indexed column '" + matched.name() + "' in table " + ref);
            }

            if (!IndexTypeCompatibility.isCompatible(indexType, matched.type().name())) {
                throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                        "Column '" + col + "' type " + matched.type().name()
                                + " is not compatible with index type " + indexType);
            }
            resolvedColumns.add(matched.name());
        }
        return List.copyOf(resolvedColumns);
    }

    static void validateMultiColumnConstraints(IndexType indexType, List<String> columns) {
        if (IndexTypeCompatibility.SINGLE_COLUMN_ONLY.contains(indexType) && columns.size() > 1) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "Index type " + indexType + " supports single column only, got " + columns.size());
        }
        if (indexType == IndexType.R_TREE && columns.size() != 2) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "R_TREE index requires exactly two coordinate columns, got " + columns.size());
        }
    }

    static void checkNativeCapabilityOverlap(
            String catalogName, List<String> columns, IndexType indexType,
            boolean force, ConnectorAccessorResolver accessorResolver) {
        List<NativeIndexCapability> capabilities =
                accessorResolver.resolveNativeCapabilities(catalogName);
        for (NativeIndexCapability cap : capabilities) {
            boolean overlaps = columns.stream().allMatch(cap::coversColumn)
                    && nativeTypeOverlaps(cap.indexType(), indexType);
            if (overlaps) {
                handleNativeOverlap(catalogName, columns, indexType, cap, force);
            }
        }
    }

    private static void handleNativeOverlap(String catalogName, List<String> columns,
                                            IndexType indexType, NativeIndexCapability cap,
                                            boolean force) {
        if (force) {
            LOG.warn("action=native_capability_overlap_forced catalog={} columns={} "
                            + "nativeType={} indexType={} description={}",
                    catalogName, columns, cap.indexType(), indexType, cap.description());
        } else {
            throw new PangrovaException(
                    PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "Index type " + indexType + " on columns " + columns
                            + " overlaps with native " + cap.indexType()
                            + " capability (" + cap.description()
                            + "). Use FORCE to override.");
        }
    }

    private static boolean nativeTypeOverlaps(
            org.pangrova.connector.api.enums.NativeIndexType nativeType, IndexType indexType) {
        return switch (nativeType) {
            case MIN_MAX -> indexType == IndexType.BTREE || indexType == IndexType.SPARSE;
            case BLOOM_FILTER -> indexType == IndexType.BLOOM_FILTER;
            case BITMAP -> indexType == IndexType.BITMAP;
            case BSI -> indexType == IndexType.BTREE;
        };
    }
}
