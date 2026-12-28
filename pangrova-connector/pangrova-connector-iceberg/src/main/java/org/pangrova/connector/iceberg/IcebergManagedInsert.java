package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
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
import org.pangrova.connector.iceberg.write.IcebergPageSink;
import org.pangrova.connector.iceberg.write.IcebergWriteContext;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/** One task's append sink over the exact selected metadata. The Worker never opens a mutable SDK catalog. */
final class IcebergManagedInsert implements ManagedInsertFactory.Sink {
    private final ConnectorSession session;
    private final IcebergOutputTableHandle handle;
    private final TableMetadata metadata;
    private final long deadline;
    private final IcebergScopedFileIO io;
    private final AtomicBoolean claimed = new AtomicBoolean();

    IcebergManagedInsert(Map<String, String> resolved, ManagedInsertFactory.Metadata head, ConnectorSession session,
            IcebergOutputTableHandle handle, long deadline) {
        this.session = session;
        this.handle = handle;
        this.deadline = deadline;
        active();
        StorageObjectScope.object("s3", resolved.get("warehouse"), head.tableLocation());
        if (!head.tableLocation().equals(handle.tableLocation()) || !head.metadataLocation().startsWith(
                head.tableLocation() + "/metadata/") || !IcebergOutputTableHandle.MODE_INSERT.equals(handle.writeMode())
                || handle.requiresOriginalSdkPublication() || handle.baseSnapshotId() <= 0
                || head.revision().sizeBytes() > IcebergPublicationMetadata.MAX_METADATA_BYTES) {
            throw new IllegalArgumentException("Managed INSERT requires its exact table and metadata scope");
        }
        metadata = read(head, resolved);
        active();
        if (metadata.formatVersion() != head.formatVersion()
                || !metadata.metadataFileLocation().equals(head.metadataLocation())
                || !handle.equals(IcebergTableHandleFactory.outputFromMetadata(handle.schemaName(), handle.tableName(),
                        metadata, IcebergTableHandleFactory.parseSchema(handle)))) {
            throw new IllegalStateException("Managed INSERT differs from its selected Iceberg head");
        }
        var scoped = new HashMap<>(resolved);
        scoped.put("warehouse", head.tableLocation());
        io = IcebergScopedFileIO.managedS3(scoped);
    }

    private TableMetadata read(ManagedInsertFactory.Metadata head, Map<String, String> resolved) {
        var profile = IcebergStorageProfile.from(head.tableLocation(), StorageType.S3, resolved);
        var location = new ObjectLocation(profile, profile.prefix());
        var path = StorageObjectScope.object("s3", head.tableLocation(), head.metadataLocation());
        var relative = path.substring(head.tableLocation().length() + 1);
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
            return IcebergPublicationMetadata.read(retained, path);
        }
    }

    @Override
    public ConnectorPageSink createPageSink(ConnectorTransactionHandle transaction, ConnectorSession caller,
            ConnectorOutputTableHandle selected) {
        active();
        if (!session.equals(caller) || !handle.equals(selected) || !claimed.compareAndSet(false, true)) {
            throw new IllegalStateException("Managed INSERT requires its original single append");
        }
        var operations = new StaticTableOperations(metadata, io,
                LocationProviders.locationsFor(metadata.location(), metadata.properties()));
        var table = new BaseTable(new IcebergDeclarationTableOperations(operations, handle),
                handle.schemaName() + "." + handle.tableName());
        IcebergManifestCompatibility.requireWrite(table, handle.baseSnapshotId());
        return new IcebergPageSink(new IcebergWriteContext(table, metadata.schema(), handle.schemaName(),
                handle.tableName()));
    }

    private void active() {
        if (Thread.currentThread().isInterrupted() || System.currentTimeMillis() >= deadline) {
            throw new IllegalStateException("Managed INSERT deadline elapsed or task interrupted");
        }
    }

    @Override
    public void close() {
        io.close();
    }
}
