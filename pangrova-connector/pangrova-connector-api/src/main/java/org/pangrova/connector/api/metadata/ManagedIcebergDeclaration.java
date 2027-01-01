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

    /** One derived target output column of a grouped refresh: exact SQL name and type. */
    record OutputColumn(String name, org.pangrova.types.enums.PangrovaType type) {
        public OutputColumn {
            if (name == null || name.isBlank() || name.indexOf(0) >= 0 || type == null) {
                throw new IllegalArgumentException("Invalid grouped materialization target column");
            }
        }
    }

    /** Prepare the typed empty target schema of a grouped definition, never a source copy. */
    default RefreshDraft prepareGroupedRefresh(ConnectorReadSelection source, MetadataObject original,
            List<OutputColumn> output, String targetRoot) {
        throw new UnsupportedOperationException("Grouped managed Iceberg target schema is not installed");
    }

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

    /** Resolve an ancestor of this exact head. Its SDK sequence is a selector, never a file grant. */
    long ancestorSequence(UUID tableUuid, String tableRoot, long headSnapshot, long ancestor, MetadataObject original);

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

        /** Bounded exact live data/delete member bytes; never a provider list or grant. */
        default byte[] data(MetadataReceipt receipt, long maxBytes) throws IOException {
            throw new UnsupportedOperationException("Native Iceberg data member reads are not installed");
        }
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

    /** Private materialization role only: exact whole original SDK files including identity partitions. */
    default List<ConnectorSplit> planNativeMaterializationSnapshotFiles(SourceCatalogDeclaration catalog,SelectedTableRead selected,
            MetadataObject primary,NativeReadMembers original)throws IOException{
        throw new UnsupportedOperationException("Original partition-aware materialization planning is not installed");
    }

    /** Actual SDK metadata/manifest partition values for each exact live original file.
     * No provider permission or current catalog lookup is conferred by this evidence. */
    default Map<MetadataReceipt,Map<String,String>> nativeMaterializationPartitions(UUID uuid,String root,long snapshot,
            MetadataObject primary,NativeReadMembers original)throws IOException{
        throw new UnsupportedOperationException("Original materialization partition evidence is not installed");
    }

    /** A complete private refresh must prove the entire live SDK data roster. */
    default Map<Integer,String> verifyNativeReadRoster(UUID uuid,String tableRoot,long snapshotId,
            MetadataObject primary,NativeReadMembers original,List<MetadataReceipt> proposed)throws IOException{
        throw new UnsupportedOperationException("Original Native complete data roster verifier is not installed");
    }

    /** Two independently retained original SDK publications, never a current catalog lookup. */
    record IntervalEndpoint(long snapshot,MetadataObject primary,NativeReadMembers original){
        public IntervalEndpoint {if(snapshot<=0||primary==null||original==null)throw new IllegalArgumentException("Missing original interval endpoint");}
    }

    /** Exact delta and replacement roster; these receipts are evidence, not Worker grants. */
    record MaterializationInterval(org.pangrova.connector.api.enums.ChangeSetMode mode,long before,long target,
            List<MetadataReceipt> beforeFiles,List<MetadataReceipt> targetFiles,List<MetadataReceipt> added,
            List<MetadataReceipt> removed,List<org.pangrova.connector.api.materialization.PartitionChange> changedPartitions,
            List<MetadataReceipt> replacementFiles,String fingerprint){
        public MaterializationInterval {
            beforeFiles=List.copyOf(beforeFiles);targetFiles=List.copyOf(targetFiles);added=List.copyOf(added);removed=List.copyOf(removed);
            changedPartitions=List.copyOf(changedPartitions);replacementFiles=List.copyOf(replacementFiles);
            if(before<=0||target<=0||before==target||!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(fingerprint))throw new IllegalArgumentException("Invalid exact interval evidence");
        }
    }

    default MaterializationInterval planMaterializationInterval(UUID tableUuid,String tableRoot,
            org.pangrova.connector.api.materialization.SourceRef source,IntervalEndpoint before,IntervalEndpoint target,
            org.pangrova.connector.api.enums.ChangeSetMode mode)throws IOException{
        throw new UnsupportedOperationException("Original native Iceberg interval planning is not installed");
    }

    /** Verify the first direct append and its exact closure. Grouped modes also require unique source identities. */
    void requireFirstSnapshot(UUID tableUuid, String tableRoot, IntervalEndpoint target,
            org.pangrova.connector.api.enums.ChangeSetMode mode, List<String> groupingColumns) throws IOException;

    /** Exact connector-proven grouping membership over the same two retained archives as the file delta. */
    default org.pangrova.connector.api.materialization.AffectedKeyMembership planMaterializationGroupedMembership(
            UUID tableUuid,String tableRoot,org.pangrova.connector.api.materialization.SourceRef source,
            IntervalEndpoint before,IntervalEndpoint target,
            org.pangrova.connector.api.enums.ChangeSetMode mode,List<String> groupingColumns)throws IOException{
        throw new UnsupportedOperationException("Exact grouped native Iceberg interval membership is not installed");
    }

    /** Original clustering declaration only: no provider I/O or catalog mutation is implied. */
    record ClusteringOrderDraft(String metadataUri, byte[] bytes, UUID tableUuid, long snapshot) {
        public ClusteringOrderDraft {
            if (metadataUri == null || metadataUri.isBlank() || bytes.length == 0 || bytes.length > 1024 * 1024
                    || tableUuid.equals(new UUID(0,0)) || snapshot <= 0) {
                throw new IllegalArgumentException("Incomplete original clustering declaration candidate");
            }
            bytes = bytes.clone();
        }
        @Override public byte[] bytes() { return bytes.clone(); }
    }

    default ClusteringOrderDraft prepareClusteringOrder(UUID tableUuid, String root, MetadataObject original,
            List<String> columns, org.pangrova.connector.api.enums.ClusteringMode mode, UUID operation) {
        throw new UnsupportedOperationException("Original managed clustering declaration is not installed");
    }

    default void verifyClusteringOrder(UUID tableUuid, String root, MetadataObject original, MetadataObject candidate,
            List<String> columns, org.pangrova.connector.api.enums.ClusteringMode mode, UUID operation) {
        throw new UnsupportedOperationException("Original managed clustering declaration verifier is not installed");
    }

    /** Original native clustering coverage from the authenticated whole metadata closure, not a data read. */
    default org.pangrova.connector.api.clustering.ClusteringMaintenance.Status clusteringStatus(UUID tableUuid,
            String root, long snapshot, MetadataObject original, NativeReadMembers members) throws IOException {
        throw new UnsupportedOperationException("Original managed clustering status is not installed");
    }

    ConnectorSplit planSingleFile(SourceCatalogDeclaration catalog, SelectedTableRead selected,
            MetadataObject metadata, MetadataObject manifestList, MetadataObject manifest,
            MetadataReceipt data) throws IOException;
}
