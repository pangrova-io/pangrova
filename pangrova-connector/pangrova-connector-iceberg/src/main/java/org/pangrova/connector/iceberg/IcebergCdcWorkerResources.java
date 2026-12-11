package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.StaticTableOperations;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCdcReadParent;
import org.pangrova.protocol.catalog.IcebergTaskReadAccess;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

/** The original registered Worker borrows only one exact, bounded accepted SDK roster and the same task grant. */
final class IcebergCdcWorkerResources implements ConnectorPageSinkProvider {
    private static final int WINDOW = 1024 * 1024;
    private static final int STREAMS = 4;
    private final TaskRequest request;
    private final OriginalSdkWriteAdmission.IcebergCdc original;
    private final IcebergOutputTableHandle handle;
    private final ConnectorSession session;
    private final IcebergTaskReadAccess authority;
    private final ObjectLocation location;
    private final Path drafts;
    private final long configuredSpool;
    private final AtomicBoolean opened = new AtomicBoolean();

    IcebergCdcWorkerResources(TaskRequest request, OriginalSdkWriteAdmission.IcebergCdc original,
            IcebergOutputTableHandle handle, ConnectorSession session, IcebergTaskReadAccess authority,
            ObjectLocation location, Path drafts, long configuredSpool) {
        this.request = request;
        this.original = original;
        this.handle = handle;
        this.session = session;
        this.authority = authority;
        this.location = location;
        this.drafts = drafts;
        this.configuredSpool = configuredSpool;
    }

    @Override public ConnectorPageSink createPageSink(ConnectorTransactionHandle transaction,
            ConnectorSession current, ConnectorOutputTableHandle output) {
        throw new UnsupportedOperationException("Original Iceberg CDC is a distinct row-kind sink");
    }

    @Override public ConnectorPageSink createCdcAppendPageSink(ConnectorTransactionHandle transaction,
            ConnectorSession current, ConnectorOutputTableHandle output) {
        if (!original.allocation().appendOnly()) {
            throw new UnsupportedOperationException("Original Iceberg mutation requires its ordered row-kind sink");
        }
        return openCdc(current, output);
    }

    @Override public ConnectorCdcPageSink createCdcPageSink(ConnectorTransactionHandle transaction,
            ConnectorSession current, ConnectorOutputTableHandle output) {
        if (original.allocation().appendOnly()) {
            throw new UnsupportedOperationException("Original Iceberg INSERT CDC uses its single DATA sink");
        }
        return openCdc(current, output);
    }

    private IcebergCdcIssuedPageSink openCdc(ConnectorSession current, ConnectorOutputTableHandle output) {
        if (!session.equals(current) || !handle.equals(output) || !opened.compareAndSet(false, true)) {
            throw new IllegalArgumentException("Iceberg CDC sink differs from its one bound original task");
        }
        var budget = new IcebergCdcTaskBudget(request);
        budget.active();
        var parent = authority.cdcParent(original);
        var members = readRoster(parent, budget);
        var limits = limits(parent);
        verifyOriginalMetadata(parent, budget);
        var io = IcebergReservedFileIO.openIssuedCdc(original.allocation(), location,
                ObjectStoreProviders.openExplicit(location.profile()), drafts, limits, members, budget);
        try {
            var base = IcebergPublicationMetadata.read(io, parent.parent().metadata().uri());
            var identity = parent.parent().identity();
            if (!base.uuid().equals(identity.tableUuid().toString()) || !base.location().equals(identity.tableRoot())
                    || base.currentSnapshot() == null || base.currentSnapshot().snapshotId() != identity.snapshot()
                    || base.currentSnapshot().sequenceNumber() != identity.sequence() || base.formatVersion() != 2
                    || base.spec().isPartitioned() || !base.encryptionKeys().isEmpty()) {
                throw new IllegalStateException("Original Iceberg CDC SDK metadata differs from its accepted parent");
            }
            var ops = new StaticTableOperations(base, io,
                    LocationProviders.locationsFor(base.location(), base.properties()));
            var table = new BaseTable(new IcebergDeclarationTableOperations(ops, handle),
                    original.allocation().qualifiedTable());
            budget.active();
            return new IcebergCdcIssuedPageSink(request, original.allocation(), table, handle, io, location, members);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, io::discardAbandonedDrafts, io::close);
            throw failure;
        }
    }

    private Map<String, CatalogObjectMembership.Receipt> readRoster(IcebergCdcReadParent parent,
            IcebergCdcTaskBudget budget) {
        var members = new ArrayList<CatalogObjectMembership.Receipt>(parent.memberCount());
        while (members.size() < parent.memberCount()) {
            budget.active();
            int start = members.size();
            int count = Math.min(parent.memberCount() - start, IcebergCdcReadParent.PAGE_MEMBERS);
            var page = authority.cdcMembers(original, parent.digest(), start, count);
            if (page.start() != start || page.total() != parent.memberCount() || page.members().size() != count) {
                throw new IllegalStateException("Original Iceberg CDC member roster is incomplete");
            }
            members.addAll(page.members());
        }
        parent.requireRoster(original.allocation(), members);
        return members.stream().collect(Collectors.toUnmodifiableMap(
                CatalogObjectMembership.Receipt::uri, Function.identity()));
    }

    private IcebergReservedFileIO.Limits limits(IcebergCdcReadParent parent) {
        var grant = request.getResourceGrant();
        long spool = Math.min(IcebergReservedFileIO.Limits.boundedSpool(configuredSpool, grant.getSpillBytes()),
                grant.getObjectStoreWriteBytes());
        long metadataWorkspace = Math.addExact(IcebergPublicationMetadata.MAX_METADATA_BYTES, (long) WINDOW * STREAMS);
        if (spool <= 0 || metadataWorkspace > grant.getJvmHeapBytes()
                || parent.parent().metadata().revision().sizeBytes() <= 0) {
            throw new IllegalArgumentException("Original Iceberg CDC task lacks its exact SDK resource grant");
        }
        return new IcebergReservedFileIO.Limits(spool, spool, WINDOW, STREAMS);
    }

    private void verifyOriginalMetadata(IcebergCdcReadParent parent, IcebergCdcTaskBudget budget) {
        var meta = parent.parent().metadata();
        var revision = meta.revision();
        try (var stores = ObjectStoreProviders.openExplicit(location.profile())) {
            budget.requireRead(revision.sizeBytes());
            var relative = meta.uri().substring(original.allocation().scope().tableRoot().length() + 1);
            ReservedObjectTransfer.verifyOriginal(stores.accessor(location.profile()), location, relative,
                    new ReservedObjectTransfer.Intent(location.exactTarget(relative, revision.sizeBytes()),
                            meta.sha256()), revision, budget::active);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot verify original Iceberg CDC accepted metadata", failure);
        }
    }
}
