package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;

/** Decodes a managed table declaration from authenticated bytes without opening a live catalog. */
@Experimental
public interface ManagedIcebergDeclaration {
    /** A write parent has no snapshot until the first native append. It conveys no scan permission. */
    record Publication(java.util.OptionalLong snapshot, long sequence, Map<Integer, String> fields,
                       Map<String, String> properties) {
        public Publication {
            fields = Map.copyOf(fields);
            properties = Map.copyOf(properties);
            if (fields.isEmpty() || (snapshot.isPresent()
                    ? snapshot.getAsLong() <= 0 || sequence <= 0 : sequence != 0)) {
                throw new IllegalArgumentException("Invalid Iceberg write parent");
            }
        }
    }

    /** Authenticate an empty CREATE or its next direct APPEND from exact, bounded SDK metadata bytes. */
    Publication publication(UUID tableUuid, String tableRoot, MetadataObject metadata,
                            java.util.Optional<MetadataObject> previous);

    /**
     * The caller verifies the current tenant, deployment, table head, ACL revision and exact object receipt.
     * Fields are the complete signed top-level ID/name roster, including denied or masked columns.
     * The result describes one physical source for policy application and conveys no authority to scan it.
     */
    ConnectorReadSelection bind(SchemaTableName table, UUID tableUuid, String tableRoot, long snapshotId,
            Map<Integer, String> fields, MetadataObject metadata);

    /** Sequence of this exact official snapshot for the original, mutually authenticated Writer. */
    long snapshotSequence(ConnectorReadSelection selected);

    /**
     * Plan one whole, undeleted data file from the signed roster of this same managed declaration.
     * The caller authenticates the complete roster and its roles before transferring the three exact
     * metadata bodies. The Worker must enforce the exact data receipt before reading any rows.
     */
    ConnectorSplit planSingleFile(SourceCatalogDeclaration catalog, SelectedTableRead selected,
            MetadataObject metadata, MetadataObject manifestList, MetadataObject manifest,
            MetadataReceipt data) throws IOException;
}
