package org.pangrova.connector.iceberg;

import org.apache.iceberg.TableMetadata;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.plugin.ManagedInsertFactory;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;

import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import java.util.concurrent.atomic.AtomicBoolean;

/** One task's append sink over the exact selected metadata. The Worker never opens a mutable SDK catalog. */
final class IcebergManagedInsert implements ManagedInsertFactory.Sink {
    private final ConnectorSession session;
    private final IcebergOutputTableHandle handle;
    private final TableMetadata metadata;
    private final long deadline;
    private final ObjectLocation location;
    private final IcebergIssuedWrite allocation;
    private final IcebergReservedFileIO.Limits limits;
    private final Path spool;
    private Path drafts;
    private static final int WINDOW_BYTES = 1024 * 1024;
    private final AtomicBoolean claimed = new AtomicBoolean();

    IcebergManagedInsert(Map<String, String> resolved, ManagedInsertFactory.Metadata head, ConnectorSession session,
            IcebergOutputTableHandle handle, long deadline) {
        this.session = session;
        this.handle = handle;
        this.deadline = deadline;
        active();
        if (head.formatVersion() != 2 || !Sha256Digests.isSha256Hex(head.sha256())
                || !head.tableLocation().equals(handle.tableLocation())
                || !IcebergOutputTableHandle.MODE_INSERT.equals(handle.writeMode())
                || handle.requiresOriginalSdkPublication()
                || handle.baseSnapshotId() <= 0 && handle.baseSnapshotId() != -1
                || head.revision().sizeBytes() <= 0
                || head.revision().sizeBytes() > IcebergPublicationMetadata.MAX_METADATA_BYTES) {
            throw new IllegalArgumentException("Managed INSERT requires its exact table and metadata scope");
        }
        location = originalLocation(resolved, head);
        var issuance = head.issuance();
        spool = issuance.spool();
        var workerAllocation = new IcebergIssuedWrite(issuance.taskSeal(), issuance.deployment(), issuance.tenant(),
                handle.schemaName(), handle.tableName(), UUID.fromString(handle.tableUuid()), handle.baseSnapshotId(),
                location.profile().type(), new CatalogObjectMembership.Scope(location.revisionScopeSha256(),
                        head.tableLocation()),
                issuance.outputSha256());
        var roster = issuance.ordinaryIdentityRoster();
        allocation = roster.length == 0 ? workerAllocation : workerAllocation.withIdentityPartitions(
                org.pangrova.protocol.catalog.IcebergIdentityAppendRoster.decode(roster));
        if (allocation.seal().getDeadlineEpochMs() != deadline) {
            throw new IllegalArgumentException("Managed INSERT task deadline differs from its seal");
        }
        IcebergIssuedPageSink.requireHandle(allocation, handle);
        long readback = Math.subtractExact(issuance.readBytes(), Math.multiplyExact(2L, head.revision().sizeBytes()));
        long bytes = IcebergReservedFileIO.Limits.boundedSpool(issuance.spillBytes(),
                Math.min(readback, issuance.writeBytes()));
        limits = new IcebergReservedFileIO.Limits(bytes, bytes, WINDOW_BYTES, 1);
        active();
        metadata = read(head);
        active();
        if (metadata.formatVersion() != head.formatVersion()
                || metadata.spec().isPartitioned() != allocation.identityPartitions().isPresent()
                || !metadata.metadataFileLocation().equals(head.metadataLocation())
                || !handle.equals(IcebergTableHandleFactory.outputFromMetadata(handle.schemaName(), handle.tableName(),
                        metadata, IcebergTableHandleFactory.parseSchema(handle)))) {
            throw new IllegalStateException("Managed INSERT differs from its selected Iceberg head");
        }
    }

    /** Resolve only the declared provider and the previously selected immutable primary. Never open a catalog. */
    static ObjectLocation originalLocation(Map<String, String> resolved, ManagedInsertFactory.Metadata head) {
        var provider = StorageObjectScope.requireRemoteProvider(head.tableLocation());
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        StorageObjectScope.object(scheme, resolved.get("warehouse"), head.tableLocation());
        StorageObjectScope.object(scheme, head.tableLocation() + "/metadata", head.metadataLocation());
        if (provider == StorageType.OSS) {
            CatalogStorageRoutingContract.originalOssEncryptionOptions(resolved);
        }
        var profile = IcebergStorageProfile.from(head.tableLocation(), provider, resolved);
        var route = new ObjectLocation(profile, profile.prefix());
        var relative = route.requireRevisionPath(provider, head.revision());
        if (!head.metadataLocation().equals(head.tableLocation() + "/" + relative)) {
            throw new IllegalArgumentException("Managed INSERT receipt differs from its primary metadata location");
        }
        return route;
    }

    private TableMetadata read(ManagedInsertFactory.Metadata head) {
        var profile = location.profile();
        var path = head.metadataLocation();
        var relative = location.requireRevisionPath(profile.type(), head.revision());
        var revision = head.revision();
        try (var stores = ObjectStoreProviders.openExplicit(profile)) {
            var target = location.exactTarget(relative, revision.sizeBytes());
            ReservedObjectTransfer.verifyOriginal(stores.accessor(profile), location, relative,
                    new ReservedObjectTransfer.Intent(target, head.sha256()), revision, this::active);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot verify selected Iceberg metadata", failure);
        }
        try (var retained = IcebergRetainedFileIO.open(head.tableLocation(), location,
                ObjectStoreProviders.openExplicit(profile), Map.of(path, revision),
                IcebergExactInputFile.MAX_WINDOW_BYTES, 1, this::active)) {
            var base = IcebergPublicationMetadata.read(retained, path);
            if (handle.baseSnapshotId() == -1) IcebergPublicationMetadata.requireInitial(base);
            IcebergManifestCompatibility.requireWrite(base, retained, handle.baseSnapshotId());
            return base;
        }
    }

    @Override
    public ConnectorPageSink createPageSink(ConnectorTransactionHandle transaction, ConnectorSession caller,
            ConnectorOutputTableHandle selected) {
        return append(caller, selected, false);
    }

    @Override
    public ConnectorPageSink createCdcAppendPageSink(ConnectorTransactionHandle transaction, ConnectorSession caller,
            ConnectorOutputTableHandle selected) {
        return append(caller, selected, true);
    }

    private ConnectorPageSink append(ConnectorSession caller, ConnectorOutputTableHandle selected, boolean cdc) {
        active();
        if (!session.equals(caller) || !handle.equals(selected) || !claimed.compareAndSet(false, true)) {
            throw new IllegalStateException("Managed INSERT requires its original single append");
        }
        try {
            drafts = Files.createTempDirectory(Files.createDirectories(spool), "managed-iceberg-");
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot create private managed INSERT spool", failure);
        }
        return IcebergIssuedPageSink.open(new IcebergIssuedPageSink.Permit(allocation), handle, metadata,
                location, ObjectStoreProviders.openExplicit(location.profile()), drafts, limits, cdc);
    }

    private void active() {
        if (Thread.currentThread().isInterrupted() || System.currentTimeMillis() >= deadline) {
            throw new IllegalStateException("Managed INSERT deadline elapsed or task interrupted");
        }
    }

    @Override
    public void close() {
        if (drafts == null) return;
        try {
            Files.delete(drafts);
            drafts = null;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot retire managed INSERT spool", failure);
        }
    }
}
