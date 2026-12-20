package org.pangrova.connector.paimon.handle;

import org.pangrova.common.crypto.Sha256Digests;

import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.protocol.v2.PaimonFilesReadContext;
import org.pangrova.protocol.v2.PinnedMetadataObject;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;

import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Objects;

/** Native file metadata relation with immutable SDK-planned source selections. */
public record PaimonFilesTableHandle(PaimonTableHandle baseTable, List<Manifest> manifests,
        String sourceIdentity, String tableUuid, long snapshotId,
        PinnedMetadataObject snapshot, boolean partitionEntries) implements ConnectorTableHandle {
    /** One exact manifest and the active physical file identities selected from it. */
    public record Manifest(String uri, long length, String sha256, long snapshotId,
            PaimonFilesReadContext context) {
        public Manifest {
            context = Objects.requireNonNull(context, "context").toBuilder().build();
            if (uri == null || uri.isBlank() || length <= 0 || snapshotId <= 0
                    || !Sha256Digests.isSha256Hex(sha256)
                    || (context.getFilesCount() == 0) != context.hasPartitionIndex()) {
                throw new IllegalArgumentException("Paimon file manifest requires exact identity and selected files");
            }
            if (context.hasPartitionIndex()) {
                var index = context.getPartitionIndex().getManifest();
                if (!uri.equals(index.getUri()) || length != index.getLength()
                        || !Sha256Digests.equalSha256(sha256,
                                java.util.HexFormat.of().formatHex(index.getSha256().toByteArray()))) {
                    throw new IllegalArgumentException("Paimon partition index differs from its selected manifest");
                }
            }
        }

        @Override
        public PaimonFilesReadContext context() {
            return context.toBuilder().build();
        }
    }

    public PaimonFilesTableHandle(PaimonTableHandle baseTable, List<Manifest> manifests, String sourceIdentity,
            String tableUuid, long snapshotId, PinnedMetadataObject snapshot) {
        this(baseTable, manifests, sourceIdentity, tableUuid, snapshotId, snapshot, false);
    }

    public PaimonFilesTableHandle {
        Objects.requireNonNull(baseTable, "baseTable");
        manifests = List.copyOf(manifests);
        Objects.requireNonNull(sourceIdentity, "sourceIdentity");
        Objects.requireNonNull(tableUuid, "tableUuid");
        snapshot = Objects.requireNonNull(snapshot, "snapshot").toBuilder().build();
        if (snapshotId < 0 || (!sourceIdentity.isBlank() && tableUuid.isBlank())) {
            throw new IllegalArgumentException("Bound files relation requires its table incarnation");
        }
        if (manifests.stream().filter(item -> item.context().hasPartitionIndex()).count()
                > (partitionEntries ? 1 : 0)) {
            throw new IllegalArgumentException("Unexpected Paimon partition index selection");
        }
        if (sourceIdentity.isBlank() && !manifests.isEmpty()) {
            throw new IllegalArgumentException("An unbound files relation cannot carry sources");
        }
    }

    @Override
    public PinnedMetadataObject snapshot() {
        return snapshot.toBuilder().build();
    }

    public static PaimonFilesTableHandle selector(PaimonTableHandle base) {
        return new PaimonFilesTableHandle(base, List.of(), "", "", 0, PinnedMetadataObject.getDefaultInstance());
    }

    public static PaimonFilesTableHandle partitionEntries(PaimonTableHandle base) {
        return new PaimonFilesTableHandle(base, List.of(), "", "", 0, PinnedMetadataObject.getDefaultInstance(), true);
    }

    public boolean bound() { return !sourceIdentity.isBlank(); }
    public String tableName() { return baseTable.tableName() + (partitionEntries ? "$partitions" : "$files"); }

    /** Output schema of the selected manifest projection. */
    public List<ConnectorTableMetadata.Column> typedColumns() {
        return projection(partitionEntries);
    }

    /** Common physical manifest projection for filesystem and accepted catalog selections. */
    public static List<ConnectorTableMetadata.Column> projection(boolean partitionEntries) {
        if (partitionEntries) {
            return List.of(column("partition_identity", PangrovaType.VARBINARY),
                    column("partition_label", PangrovaType.VARCHAR),
                    column("record_count", PangrovaType.BIGINT), column("file_size_in_bytes", PangrovaType.BIGINT),
                    column("creation_time", PangrovaType.TIMESTAMP), column("total_buckets", PangrovaType.INTEGER),
                    column("data_file_count", PangrovaType.BIGINT),
                    column("dv_cardinality", PangrovaType.BIGINT));
        }
        return PaimonTypeMapper.toPangrovaColumns(org.apache.paimon.table.system.FilesTable.TABLE_TYPE);
    }

    private static ConnectorTableMetadata.Column column(String name, PangrovaType type) {
        return new ConnectorTableMetadata.Column(name, type);
    }

    @Override
    public PaimonFilesTableHandle withTimeTravelSnapshot(String snapshotToken) {
        var timed = baseTable.withTimeTravelSnapshot(snapshotToken);
        return partitionEntries ? partitionEntries(timed) : selector(timed);
    }
}
