package org.pangrova.connector.iceberg;

import org.apache.iceberg.TableMetadata;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.protocol.catalog.IcebergTaskReadAccess;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;

/** One original task's SDK data-file encoder, with no live table discovery or metadata publication. */
final class IcebergIssuedWorkerResources implements ConnectorPageSinkProvider {
    private static final int WINDOW_BYTES = 1024 * 1024;
    private static final int STREAMS = 4;

    static long requiredHeapBytes() {
        return Math.addExact(IcebergPublicationMetadata.MAX_METADATA_BYTES, (long) WINDOW_BYTES * STREAMS);
    }

    private final TaskRequest request;
    private final OriginalSdkWriteAdmission.Iceberg original;
    private final IcebergOutputTableHandle handle;
    private final ConnectorSession session;
    private final IcebergTaskReadAccess authority;
    private final ObjectLocation location;
    private final Path drafts;
    private final long configuredSpool;
    private final IcebergIssuedPageSink.Permit permit;

    IcebergIssuedWorkerResources(TaskRequest request, OriginalSdkWriteAdmission.Iceberg original,
            IcebergOutputTableHandle handle, ConnectorSession session, IcebergTaskReadAccess authority,
            ObjectLocation location, Path drafts, long configuredSpool) {
        this.request = Objects.requireNonNull(request);
        this.original = Objects.requireNonNull(original);
        this.handle = Objects.requireNonNull(handle);
        this.session = Objects.requireNonNull(session);
        this.authority = Objects.requireNonNull(authority);
        this.location = Objects.requireNonNull(location);
        this.drafts = Objects.requireNonNull(drafts);
        if (configuredSpool <= 0) throw new IllegalArgumentException("Expected original Iceberg spool ceiling");
        this.configuredSpool = configuredSpool;
        permit = new IcebergIssuedPageSink.Permit(original.allocation());
    }

    @Override public ConnectorPageSink createPageSink(ConnectorTransactionHandle transaction,
            ConnectorSession current, ConnectorOutputTableHandle output) {
        return open(current, output, IcebergOutputTableHandle.MODE_INSERT);
    }

    @Override public ConnectorPageSink createOverwritePageSink(ConnectorTransactionHandle transaction,
            ConnectorSession current, ConnectorOutputTableHandle output) {
        return open(current, output, IcebergOutputTableHandle.MODE_OVERWRITE);
    }

    private ConnectorPageSink open(ConnectorSession current, ConnectorOutputTableHandle output, String mode) {
        if (!session.equals(current) || !handle.equals(output) || !mode.equals(handle.writeMode())) {
            throw new IllegalArgumentException("Iceberg sink differs from its bound original task");
        }
        active();
        var parent = authority.originalParent(original);
        parent.requireAllocation(original.allocation());
        var limits = limits(parent);
        var metadata = readParent(parent);
        active();
        return IcebergIssuedPageSink.open(permit, handle, metadata, location,
                ObjectStoreProviders.openExplicit(location.profile()), drafts, limits);
    }

    private IcebergReservedFileIO.Limits limits(IcebergOriginalWriteParent parent) {
        var grant = request.getResourceGrant();
        // A raw independent metadata digest and SDK decode each read that same immutable file.
        long input = Math.multiplyExact(2, parent.metadata().revision().sizeBytes());
        long read = grant.getObjectStoreReadBytes();
        long write = grant.getObjectStoreWriteBytes();
        long effective = Math.min(IcebergReservedFileIO.Limits.boundedSpool(configuredSpool, grant.getSpillBytes()),
                Math.min(write, read - input));
        // The existing bounded metadata decoder and its active read windows must both fit this task.
        if (input > read || effective <= 0 || requiredHeapBytes() > grant.getJvmHeapBytes()) {
            throw new IllegalArgumentException("Original Iceberg task lacks its exact input and readback budget");
        }
        return new IcebergReservedFileIO.Limits(effective, effective, WINDOW_BYTES, STREAMS);
    }

    private TableMetadata readParent(IcebergOriginalWriteParent parent) {
        var metadata = parent.metadata();
        var revision = metadata.revision();
        try (var stores = ObjectStoreProviders.openExplicit(location.profile())) {
            var accessor = stores.accessor(location.profile());
            var relative = metadata.uri().substring(original.allocation().scope().tableRoot().length() + 1);
            ReservedObjectTransfer.verifyOriginal(accessor, location, relative,
                    new ReservedObjectTransfer.Intent(location.exactTarget(relative, revision.sizeBytes()),
                            metadata.sha256()), revision, this::active);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot verify original Iceberg parent metadata", failure);
        }
        try (var io = IcebergRetainedFileIO.open(original.allocation().scope().tableRoot(), location,
                ObjectStoreProviders.openExplicit(location.profile()), Map.of(metadata.uri(), revision),
                WINDOW_BYTES, STREAMS, this::active)) {
            var table = IcebergPublicationMetadata.read(io, metadata.uri());
            boolean sameVersion = parent.initial()
                    ? table.currentSnapshot() == null && table.lastSequenceNumber() == 0
                    : table.currentSnapshot() != null
                            && table.currentSnapshot().snapshotId() == parent.identity().snapshot()
                            && table.currentSnapshot().sequenceNumber() == parent.identity().sequence();
            if (!table.metadataFileLocation().equals(metadata.uri()) || !sameVersion) {
                throw new IllegalStateException("Original Iceberg metadata differs from the accepted parent sequence");
            }
            return table;
        }
    }

    private void active() {
        if (Thread.currentThread().isInterrupted() || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original Iceberg task is no longer active");
        }
    }
}
