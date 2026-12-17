package org.pangrova.coordinator.metadata;

import org.pangrova.common.lifecycle.ResourceCloser;
import com.google.protobuf.ByteString;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.exception.RetainedBlobAbsentException;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobPage;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow;

import java.util.Optional;
import java.util.function.Supplier;

/** One bounded S3 Blob read under the caller's already-admitted query and exact source selection. */
public final class RetainedBlobReads {
    private RetainedBlobReads() {}

    /** Pins only the selected S3 publication; release follows a joined response or proven non-dispatch. */
    public static Optional<BlobPage> readPinnedS3(NativeDatasetReadReceiptPort port, ConnectorMetadata metadata,
            ConnectorSession session, QualifiedTableName name, SourceTableKey target, AcceptedSourceSnapshot snapshot,
            BlobWindow window, TableIdentity identity, Optional<RetainedReadWorker> worker) {
        return withS3Pin(metadata, session, name, snapshot, identity,
                owner -> port.readBlobWindow(session, target, owner, snapshot, window, worker));
    }

    /** Planning reuses the exact same query-scoped pin; the durable Dataset read lease owns later dispatch. */
    public static org.pangrova.protocol.v2.RetainedBlobReadDetail planPinnedS3(NativeDatasetReadReceiptPort port,
            ConnectorMetadata metadata, ConnectorSession session, QualifiedTableName name, SourceTableKey target,
            AcceptedSourceSnapshot snapshot, BlobWindow window, TableIdentity identity, RetainedReadWorker worker,
            ByteString datasetManifest) {
        var result = withS3Pin(metadata, session, name, snapshot, identity,
                owner -> port.planBlobResult(session, target, owner, snapshot, window, worker, datasetManifest));
        org.pangrova.protocol.catalog.RetainedBlobReadContract.requireSelection(result);
        return result;
    }

    private static <T> T withS3Pin(ConnectorMetadata metadata, ConnectorSession session, QualifiedTableName name,
            AcceptedSourceSnapshot snapshot, TableIdentity identity,
            java.util.function.Function<SnapshotPinOwner, T> action) {
        if (!snapshot.datasetUri().startsWith("s3://")) {
            throw new IllegalArgumentException("Pinned Blob reads require a managed S3 publication");
        }
        var query = session.getQueryAuthority().orElseThrow();
        var version = Long.toString(snapshot.version());
        var provider = metadata.getRetainedSnapshotPinProvider(session).orElseThrow();
        var owner = SnapshotPinOwner.forBlobRead(query.queryId());
        provider.pinRetainedSnapshot(name.catalog(), name.schema(), name.table(), version, owner, identity);
        Runnable release = () -> provider.unpinRetainedSnapshot(
                name.catalog(), name.schema(), name.table(), version, owner, identity);
        return joinedPinnedActivity(() -> action.apply(owner), release);
    }

    /** Only an interior zero-length probe is descriptor-only. Exact EOF rejoins the retained SDK carrier. */
    static BlobPage readPlannedWindow(long size, BlobWindow window, RetainedBlobTransfer.RangeReader read) {
        if (!window.fits(size) || (window.length() == 0 && window.offset() < size)) {
            // Return the joined descriptor so the hold can be released before reporting an invalid range.
            return new BlobPage(size, ByteString.EMPTY);
        }
        return new BlobPage(size, read.read(window.offset(), window.length()).getData());
    }

    /** Release only the window's own hold after a join, or a row check proven before dispatch. */
    static Optional<BlobPage> joinedWindow(Supplier<Optional<BlobPage>> read, Runnable release) {
        return joinedPinnedActivity(read, release);
    }

    private static <T> T joinedPinnedActivity(Supplier<T> read, Runnable release) {
        T page;
        try {
            page = read.get();
        } catch (RetainedBlobAbsentException absent) {
            var failure = new IllegalArgumentException(absent.getMessage(), absent);
            ResourceCloser.closeAll(failure, release);
            throw failure;
        }
        // An uncertain Worker outcome keeps the exact query pin until recovery proves drain.
        release.run();
        return page;
    }
}
