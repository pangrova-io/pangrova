package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobPage;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow;

import java.util.Optional;

/** One bounded S3 Blob read under the caller's already-admitted query and exact source selection. */
public final class RetainedBlobReads {
    private RetainedBlobReads() {}

    /** Pins only the selected S3 publication; release follows a joined Worker response. */
    public static Optional<BlobPage> readPinnedS3(NativeDatasetReadReceiptPort port, ConnectorMetadata metadata,
            ConnectorSession session, QualifiedTableName name, SourceTableKey target, AcceptedSourceSnapshot snapshot,
            BlobWindow window, TableIdentity identity, Optional<RetainedReadWorker> worker) {
        if (!snapshot.datasetUri().startsWith("s3://")) {
            throw new IllegalArgumentException("Pinned Blob reads require a managed S3 publication");
        }
        var query = session.getQueryAuthority().orElseThrow();
        var version = Long.toString(snapshot.version());
        var provider = metadata.getRetainedSnapshotPinProvider(session).orElseThrow();
        var owner = SnapshotPinOwner.forBlobRead(query.queryId());
        provider.pinRetainedSnapshot(name.catalog(), name.schema(), name.table(), version, owner, identity);
        // An uncertain Worker outcome keeps the exact query pin until recovery proves drain.
        var page = port.readBlobWindow(session, target, owner, snapshot, window, worker);
        provider.unpinRetainedSnapshot(name.catalog(), name.schema(), name.table(), version, owner, identity);
        return page;
    }
}
