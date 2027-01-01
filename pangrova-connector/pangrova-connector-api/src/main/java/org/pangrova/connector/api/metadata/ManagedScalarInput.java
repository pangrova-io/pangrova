package org.pangrova.connector.api.metadata;

import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;

import java.io.IOException;
import java.util.List;

/** Format-owned scalar input proven by the original signed snapshot, never a lookup by table name. */
public interface ManagedScalarInput {
    /** Bound memory for one original file. Larger sources require separately admitted streaming reads. */
    int MAX_FILE_BYTES = 16 * 1024 * 1024;

    /** Original declaration, exact manifest closure and undeleted physical rows from the same SDK selection. */
    Selected selectScalar(
            SourceCatalogDeclaration catalog,
            SelectedTableRead selected,
            ConnectorReadSelection declaration,
            MetadataObject metadata,
            MetadataObject manifestList,
            MetadataObject manifest,
            MetadataReceipt data)
            throws IOException;

    /** At most this many data and manifest objects may be selected in one verified scalar build. */
    int MAX_ORIGINAL_MEMBERS = 256;

    /** Traverse one complete current SDK closure. A missing/extra original must reject the entire inventory. */
    List<Selected> selectScalarFiles(
            SourceCatalogDeclaration catalog,
            SelectedTableRead selected,
            ConnectorReadSelection declaration,
            MetadataObject metadata,
            MetadataObject manifestList,
            List<MetadataObject> manifests,
            List<MetadataReceipt> data)
            throws IOException;

    /** The metadata and file versions traversed from one exact, complete, positively authorized native archive. */
    record NativeSelection(List<MetadataReceipt> metadata, List<MetadataReceipt> data, List<Selected> files) {
        public NativeSelection {
            metadata = List.copyOf(metadata);
            data = List.copyOf(data);
            files = List.copyOf(files);
            if (metadata.size() < 3 || data.isEmpty() || data.size() != files.size()
                    || metadata.size() + data.size() > MAX_ORIGINAL_MEMBERS) {
                throw new IllegalArgumentException("Incomplete native scalar source");
            }
        }
    }

    /** Caller supplies only exact receipts looked up from a separately authorized membership archive. */
    NativeSelection selectNativeScalarFiles(SourceCatalogDeclaration catalog, SelectedTableRead selected,
            ConnectorReadSelection declaration, MetadataObject primary, ManagedIcebergDeclaration.NativeReadMembers members)
            throws IOException;

    interface Selected {
        SnapshotDataFile file();

        /** The exact version-bound connector split produced by this same complete SDK traversal. */
        ConnectorSplit split();

        ColumnValueReader.RowCursor open(byte[] exactData, List<String> columns) throws IOException;
    }
}
