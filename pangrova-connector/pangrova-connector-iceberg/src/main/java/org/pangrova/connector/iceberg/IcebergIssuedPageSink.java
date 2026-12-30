package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.pangrova.batch.api.page.NativePage;
import org.pangrova.batch.api.page.Page;
import org.pangrova.batch.api.reader.ReadableBatch;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.write.IcebergPageSink;
import org.pangrova.connector.iceberg.write.IcebergOverwritePageSink;
import org.pangrova.connector.iceberg.write.IcebergWriteContext;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergEmptyAppendReceipt;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Private one-file Worker SDK PageSink adapter, using the existing real Parquet writer. */
@Internal
public final class IcebergIssuedPageSink implements ColumnarPageSink {
    /** One local owner of a durable pre-issued task, retained across connector sink creation. */
    @Internal
    public static final class Permit {
        private final IcebergIssuedWrite allocation;
        private final AtomicBoolean opened = new AtomicBoolean();

        /** Trusted task admission constructs exactly one permit for its durable V156 issued object. */
        public Permit(IcebergIssuedWrite allocation) {
            this.allocation = Objects.requireNonNull(allocation);
        }

        private IcebergIssuedWrite claim() {
            if (!opened.compareAndSet(false, true)) {
                throw new IllegalStateException("Original issued Iceberg sink already opened");
            }
            return allocation;
        }
    }

    private final IcebergIssuedWrite allocation;
    private final ObjectLocation location;
    private final IcebergReservedFileIO io;
    private final ColumnarPageSink delegate;
    private final IcebergPublicationOperation operation;
    private final boolean requireEmptyReceipt;
    private final IcebergOutputTableHandle handle;
    private final TableMetadata base;
    private long rows;
    private byte[] finished;
    private boolean stopped;
    private boolean closed;

    /** Derives the same allocation on the original canonical NETWORK task and connector output handle. */
    public static IcebergIssuedWrite allocate(TaskRequest request, SourceCatalogDeclaration declaration,
            IcebergOutputTableHandle handle) {
        var write = request.getExecutionOptions().getWrite();
        if (request.getTaskKind() != TaskKind.TASK_KIND_WRITE
                || !write.getOutputBinding().hasConnector() || !handle.writeMode().equals(write.getWriteMode())
                || write.getFileFormat() != FileFormat.FILE_FORMAT_PARQUET || write.getPartitionSpecCount() != 0
                || handle.formatVersion() != 2) {
            throw new IllegalArgumentException("Only private unpartitioned ordinary Iceberg writes are qualified");
        }
        IcebergReservedWritePlan.requireExactOperation(handle);
        if (request.hasCopySourceStagingCommandSha256()
                || org.apache.iceberg.PartitionSpecParser.fromJson(
                        IcebergTableHandleFactory.parseSchema(handle), handle.partitionSpecJson()).isPartitioned()) {
            throw new IllegalArgumentException(
                    "Private Iceberg Worker issuance requires an unpartitioned ordinary table");
        }
        var connector = write.getOutputBinding().getConnector();
        requireNetworkHandle(connector, handle);
        requireNetworkDeployment(declaration, connector.getCatalog());
        var deployment = declaration.deployment();
        var serialized = connector.getOutputHandle();
        var location = IcebergReservedWritePlan.location(declaration, handle.tableLocation());
        return new IcebergIssuedWrite(CanonicalTaskAdmissionSeals.create(request), deployment,
                request.getSecurity().getTenantId(), handle.schemaName(), handle.tableName(),
                UUID.fromString(handle.tableUuid()), handle.baseSnapshotId(), location.profile().type(),
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), handle.tableLocation()),
                HexFormat.of().formatHex(serialized.getPayloadChecksum().getDigest().toByteArray()));
    }

    static void requireNetworkHandle(org.pangrova.protocol.v2.ConnectorWriteBinding connector,
            IcebergOutputTableHandle handle) {
        var serialized = connector.getOutputHandle();
        var codec = new IcebergOutputHandleCodec();
        byte[] payload = codec.serializeVersion(handle, serialized.getCodecVersion());
        if (!codec.typeUrl().equals(serialized.getTypeUrl())
                || !codec.supportsDecodeVersion(serialized.getCodecVersion())
                || !Arrays.equals(payload, serialized.getPayload().toByteArray())
                || !ProtocolChecksums.sha256(payload).equals(serialized.getPayloadChecksum())
                || !codec.writeColumnNames(handle).equals(serialized.getWriteColumnNamesList())) {
            throw new IllegalArgumentException("Iceberg issued write differs from its exact NETWORK output handle");
        }
    }

    static void requireNetworkDeployment(SourceCatalogDeclaration declaration,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog) {
        var deployment = declaration.deployment();
        if (!"iceberg".equals(declaration.provider()) || !"iceberg".equals(catalog.getConnectorProvider())
                || !deployment.catalog().equals(catalog.getCatalogName())
                || !deployment.incarnation().equals(catalog.getCatalogIncarnationId())
                || deployment.revision() != catalog.getCatalogRevision()
                || !CatalogDeploymentFingerprint.matches(catalog.getConfigurationFingerprint(), declaration)) {
            throw new IllegalArgumentException("Iceberg issued write differs from its exact NETWORK catalog");
        }
    }

    /**
     * Transfers a dedicated exact provider owner. The host must retain its original issuance permit and
     * supply the original exact SDK table metadata; this adapter never discovers a current object or pointer.
     */
    public static IcebergIssuedPageSink open(Permit permit, IcebergOutputTableHandle handle, TableMetadata base,
            ObjectLocation location, ObjectStoreAccessorProvider owner, Path spool,
            IcebergReservedFileIO.Limits limits) {
        return open(permit, handle, base, location, owner, spool, limits, false);
    }

    static IcebergIssuedPageSink open(Permit permit, IcebergOutputTableHandle handle, TableMetadata base,
            ObjectLocation location, ObjectStoreAccessorProvider owner, Path spool,
            IcebergReservedFileIO.Limits limits, boolean managedCdc) {
        Objects.requireNonNull(owner);
        IcebergIssuedWrite allocation;
        IcebergPublicationOperation operation;
        try {
            allocation = permit.claim();
            operation = IcebergReservedWritePlan.requireExactOperation(handle);
            requireBase(allocation, handle, base);
            if (allocation.identityPartitions().isPresent() && (managedCdc || operation!=IcebergPublicationOperation.APPEND
                    || handle.requiresOriginalSdkPublication())) throw new IllegalArgumentException(
                            "Only the original ordinary Meta APPEND owns partition data");
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
        var io = IcebergReservedFileIO.openIssued(allocation, location, owner, spool, limits);
        try {
            var staticOps = new StaticTableOperations(base, io,
                    LocationProviders.locationsFor(base.location(), base.properties()));
            var table = new BaseTable(new IcebergDeclarationTableOperations(staticOps, handle),
                    allocation.qualifiedTable());
            table.schema(); // Recheck the whole original declaration before the encoder opens.
            var context = new IcebergWriteContext(table, IcebergTableHandleFactory.parseSchema(handle),
                    handle.schemaName(), handle.tableName());
            ColumnarPageSink sink = switch (operation) {
                case APPEND -> allocation.identityPartitions().isPresent() ? new IcebergPageSink(context,allocation)
                        : new IcebergPageSink(context, allocation.uri());
                case WHOLE_TABLE_OVERWRITE -> new IcebergOverwritePageSink(context, handle.baseSnapshotId(),
                        allocation.uri());
            };
            return new IcebergIssuedPageSink(allocation, location, io, sink, operation, handle,base,
                    managedCdc || handle.requiresOriginalSdkPublication());
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, io::discardAbandonedDrafts, io::close);
            throw failure;
        }
    }

    static void requireHandle(IcebergIssuedWrite a, IcebergOutputTableHandle h) {
        var codec = new IcebergOutputHandleCodec();
        String handleSha = Sha256Digests.sha256Hex(codec.serialize(h));
        if (!Sha256Digests.equalSha256(a.outputHandleSha256(), handleSha)
                && (h.requiresOriginalSdkPublication() || !Sha256Digests.equalSha256(a.outputHandleSha256(),
                        Sha256Digests.sha256Hex(codec.serializeVersion(
                                h, IcebergOutputHandleCodec.ISSUED_ORDINARY_VERSION))))) {
            throw new IllegalArgumentException("Issued Iceberg Worker handle differs from its original allocation");
        }
    }

    private static void requireBase(IcebergIssuedWrite a, IcebergOutputTableHandle h, TableMetadata base) {
        long snapshot = base.currentSnapshot() == null ? -1 : base.currentSnapshot().snapshotId();
        requireHandle(a, h);
        if (base.formatVersion() != 2 || base.spec().isPartitioned() != a.identityPartitions().isPresent() || !base.encryptionKeys().isEmpty()
                || !a.tableUuid().toString().equals(base.uuid())
                || !a.tableUuid().toString().equals(h.tableUuid())
                || !a.scope().tableRoot().equals(base.location()) || !a.scope().tableRoot().equals(h.tableLocation())
                || !a.schema().equals(h.schemaName()) || !a.table().equals(h.tableName())
                || snapshot != a.baseSnapshot() || h.baseSnapshotId() != snapshot) {
            throw new IllegalArgumentException("Issued Iceberg Worker base differs from its original exact table");
        }
    }

    private IcebergIssuedPageSink(IcebergIssuedWrite allocation, ObjectLocation location,
            IcebergReservedFileIO io, ColumnarPageSink delegate, IcebergPublicationOperation operation,
            IcebergOutputTableHandle handle, TableMetadata base, boolean requireEmptyReceipt) {
        this.handle=handle;this.base=base;
        this.allocation = allocation;
        this.location = location;
        this.io = io;
        this.delegate = delegate;
        this.operation = operation;
        this.requireEmptyReceipt = requireEmptyReceipt;
    }

    private void requireOpen() {
        if (stopped || closed) throw new IllegalStateException("Issued Iceberg sink has stopped accepting rows");
    }

    @Override public synchronized void appendPage(Page page) {
        requireOpen();
        delegate.appendPage(page);
        rows = Math.addExact(rows, page.getPositionCount());
    }

    @Override public synchronized void appendNativePage(NativePage page) {
        requireOpen();
        delegate.appendNativePage(page);
        rows = Math.addExact(rows, page.getRowCount());
    }

    @Override public synchronized void appendColumnarBatch(ReadableBatch batch) {
        requireOpen();
        delegate.appendColumnarBatch(batch);
        rows = Math.addExact(rows, batch.rowCount());
    }

    @Override
    public synchronized byte[] finishWithMetadata() {
        if (finished != null) return finished.clone();
        requireOpen();
        stopped = true;
        if(allocation.identityPartitions().isPresent()) {
            if(rows!=allocation.identityPartitions().orElseThrow().tuples().stream()
                    .mapToLong(org.pangrova.protocol.catalog.IcebergIdentityAppendRoster.Tuple::rows).sum())
                throw new IllegalStateException("Managed partitioned APPEND differs from its sealed SQL");
            byte[] fragment=delegate.finishWithMetadata();
            finished=IcebergPartitionAppendFiles.elected(allocation,handle,base,fragment,io.freeze(),location);
        } else if (rows == 0) {
            // An empty issued task contributes no file. The coordinator's existing qualified overwrite
            // requires a nonempty original winner cohort; never infer a whole-table empty replacement.
            io.discardUnsubmittedDrafts();
            delegate.abort();
            if (!io.freeze().isEmpty()) {
                throw new IllegalStateException("Empty issued Iceberg writer unexpectedly submitted an object");
            }
            finished = requireEmptyReceipt && operation == IcebergPublicationOperation.APPEND
                    ? IcebergEmptyAppendReceipt.issued(allocation).encode() : new byte[0];
        } else {
            byte[] fragment = delegate.finishWithMetadata();
            var members = io.freeze();
            var receipt = members.get(allocation.uri());
            if (receipt == null || members.size() != 1 || fragment.length == 0) {
                throw new IllegalStateException("Issued Iceberg writer has no exact original object receipt");
            }
            String relative = allocation.uri().substring(allocation.scope().tableRoot().length() + 1);
            var original = location.exactRevision(relative, receipt.version(), receipt.bytes());
            finished = IcebergWorkerWriteReceipt.issued(allocation, new CatalogObjectMembership.ExactReceipt(
                    receipt.uri(), original, receipt.sha256()), fragment, operation).encode();
        }
        return finished.clone();
    }

    @Override
    public synchronized void abort() {
        if (finished != null || closed) return;
        stopped = true;
        io.discardUnsubmittedDrafts();
        delegate.abort();
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        stopped = true;
        if (finished == null) io.discardUnsubmittedDrafts();
        try {
            delegate.close();
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, io);
            throw failure;
        }
        io.close();
        closed = true;
    }
}
