package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Decodes a managed table declaration from authenticated bytes without opening a live catalog. */
@Experimental
public interface ManagedIcebergDeclaration {
    /** SDK output only. No namespace, catalog entry or provider object has been created. */
    record RefreshDraft(UUID tableUuid, String tableRoot, String metadataUri, byte[] bytes) {
        private static final int MAX_DRAFT_BYTES = 1024 * 1024;

        public RefreshDraft {
            if (tableUuid.equals(new UUID(0, 0)) || bytes.length == 0 || bytes.length > MAX_DRAFT_BYTES) {
                throw new IllegalArgumentException("Invalid private Iceberg draft");
            }
            org.pangrova.common.file.StorageObjectScope.object("s3", tableRoot + "/metadata", metadataUri);
            bytes = bytes.clone();
        }

        @Override public byte[] bytes() { return bytes.clone(); }
    }

    /**
     * Prepare an empty v2 table from the selected source and ordered, authorized projection.
     * The caller owns warehouse allocation, original object custody and MetaServer publication.
     */
    RefreshDraft prepareRefresh(ConnectorReadSelection source, MetadataObject original,
            List<String> projection, String targetRoot);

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

    /** Decode only the complete native top-level roster of this exact committed snapshot; no scan authority. */
    Map<Integer, String> exactSnapshotFields(UUID tableUuid, String tableRoot, long snapshotId,
            MetadataObject original);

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

    /** An independently verified original CREATE has schema but no snapshot or files. */
    default ConnectorReadSelection bindEmptyDeclaration(SchemaTableName table, UUID uuid, String tableRoot,
            Map<Integer,String> fields, MetadataObject metadata) {
        throw new UnsupportedOperationException("Original empty Iceberg declaration reader is unavailable");
    }

    /** Immutable commit markers from a retained managed snapshot, independent of a catalog lookup. */
    record RetainedWrite(String executionId, String fingerprint, long baseSnapshot, long sequence) {
        public RetainedWrite {
            if (executionId == null || executionId.isBlank()
                    || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(fingerprint)
                    || baseSnapshot < -1 || sequence <= 0) {
                throw new IllegalArgumentException("Incomplete managed Iceberg parent");
            }
        }
    }

    /** Resolve a compaction parent only from the exact SDK version and its original tenant write. */
    RetainedWrite retainedWrite(UUID uuid, String root, long snapshot, Map<Integer, String> fields,
            MetadataObject metadata, String tenant, String versionBefore);

    /** Sequence of this exact official snapshot for the original, mutually authenticated Writer. */
    long snapshotSequence(ConnectorReadSelection selected);

    /**
     * Plan one whole, undeleted data file from the signed roster of this same managed declaration.
     * The caller authenticates the complete roster and its roles before transferring the three exact
     * metadata bodies. The Worker must enforce the exact data receipt before reading any rows.
     */
    /** Look up only SDK-requested members in an independently selected original native archive. */
    interface NativeReadMembers {
        long memberCount();
        MetadataReceipt member(String exactUri) throws IOException;
        MetadataObject metadata(MetadataReceipt receipt, long remainingBytes) throws IOException;
    }

    /** Complete bounded native snapshot closure. The caller still owns all authorization and retention. */
    default List<ConnectorSplit> planNativeSnapshotFiles(SourceCatalogDeclaration catalog,
            SelectedTableRead selected, MetadataObject primary, NativeReadMembers original) throws IOException {
        throw new UnsupportedOperationException("Original native Iceberg membership planning is not installed");
    }

    /** Worker verifies one proposed physical data leaf is live in the same original SDK snapshot. */
    default Map<Integer, String> verifyNativeReadMember(UUID tableUuid, String tableRoot, long snapshotId,
            MetadataObject primary, NativeReadMembers original, MetadataReceipt proposed) throws IOException {
        throw new UnsupportedOperationException("Original native Iceberg member verification is not installed");
    }

    /** A complete private refresh must prove the entire live SDK data roster. */
    default Map<Integer,String> verifyNativeReadRoster(UUID uuid,String tableRoot,long snapshotId,
            MetadataObject primary,NativeReadMembers original,List<MetadataReceipt> proposed)throws IOException{
        throw new UnsupportedOperationException("Original Native complete data roster verifier is not installed");
    }

    ConnectorSplit planSingleFile(SourceCatalogDeclaration catalog, SelectedTableRead selected,
            MetadataObject metadata, MetadataObject manifestList, MetadataObject manifest,
            MetadataReceipt data) throws IOException;
}
