package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.util.Map;
import java.util.UUID;

/** Decodes a managed table declaration from authenticated bytes without opening a live catalog. */
@Experimental
public interface ManagedIcebergDeclaration {
    /**
     * The caller verifies the current tenant, deployment, table head, ACL revision and exact object receipt.
     * Fields are the complete signed top-level ID/name roster, including denied or masked columns.
     * The result describes one physical source for policy application and conveys no authority to scan it.
     */
    ConnectorReadSelection bind(SchemaTableName table, UUID tableUuid, String tableRoot, long snapshotId,
            Map<Integer, String> fields, MetadataObject metadata);
}
