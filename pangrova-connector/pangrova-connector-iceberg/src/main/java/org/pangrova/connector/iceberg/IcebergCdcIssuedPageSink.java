package org.pangrova.connector.iceberg;

import org.pangrova.protocol.catalog.enums.IcebergCdcSlotKind;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.Table;
import org.pangrova.batch.api.page.Page;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.iceberg.write.IcebergCdcPageSink;
import org.pangrova.connector.iceberg.write.IcebergPageSink;
import org.pangrova.connector.iceberg.write.IcebergWriteContext;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCdcIssuedWrite;
import org.pangrova.protocol.catalog.IcebergCdcWorkerWriteReceipt;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.types.value.TypedRow;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Original qualified CDC sink retains SDK before images, two role ACKs and explicit empty completion. */
final class IcebergCdcIssuedPageSink implements ConnectorCdcPageSink {
    private final TaskRequest request;
    private final IcebergCdcIssuedWrite allocation;
    private final Table table;
    private final IcebergOutputTableHandle handle;
    private final IcebergReservedFileIO io;
    private final ConnectorPageSink delegate;
    private final ObjectLocation location;
    private final Map<String, CatalogObjectMembership.Receipt> parent;
    private byte[] finished;
    private boolean closed;
    private boolean stopped;

    IcebergCdcIssuedPageSink(TaskRequest request, IcebergCdcIssuedWrite allocation,
            Table table, IcebergOutputTableHandle handle, IcebergReservedFileIO io, ObjectLocation location,
            Map<String, CatalogObjectMembership.Receipt> parent) {
        this.request = request;
        this.allocation = allocation;
        this.table = table;
        this.handle = handle;
        this.io = io;
        this.location = location;
        this.parent = Map.copyOf(parent);
        delegate = allocation.appendOnly() ? new AppendDraft(table, handle, allocation.uri())
                : IcebergCdcPageSink.forIssued(table, handle, allocation, io::discardUnsubmittedDrafts);
    }

    @Override public List<Column> targetKeyColumns() {
        return delegate instanceof ConnectorCdcPageSink mutation ? mutation.targetKeyColumns() : List.of();
    }

    @Override public synchronized void appendRow(TypedRow row, CdcRowKind kind) {
        requireOpen();
        if (!(delegate instanceof ConnectorCdcPageSink mutation)) {
            throw new UnsupportedOperationException("Original INSERT CDC uses its append page allocation");
        }
        mutation.appendRow(row, kind);
    }

    @Override public synchronized void appendPage(Page page) {
        requireOpen();
        delegate.appendPage(page);
    }

    private void requireOpen() {
        if (stopped || closed) throw new IllegalStateException("Original Iceberg CDC sink is no longer active");
    }

    @Override public synchronized byte[] finishWithMetadata() {
        if (finished != null) return finished.clone();
        requireOpen();
        stopped = true;
        byte[] fragment = delegate.finishWithMetadata();
        var files = IcebergFragmentParser.committedOriginalCdcFiles(table.spec(), handle, fragment);
        var all = io.freeze();
        if (!all.entrySet().containsAll(parent.entrySet())) {
            throw new IllegalStateException("Original Iceberg accepted member roster changed");
        }
        var outputs = new ArrayList<IcebergCdcWorkerWriteReceipt.Output>(2);
        collect(all, files.dataFiles(), IcebergCdcSlotKind.DATA, outputs);
        collect(all, files.deleteFiles(), IcebergCdcSlotKind.POSITION_DELETE, outputs);
        if (all.size() != parent.size() + outputs.size()) {
            throw new IllegalStateException("Original CDC staged unreported physical objects");
        }
        finished = IcebergCdcWorkerWriteReceipt.issued(request, allocation, outputs, fragment).encode();
        return finished.clone();
    }

    private void collect(Map<String, CatalogObjectMembership.Receipt> all, List<? extends ContentFile<?>> files,
            IcebergCdcSlotKind slot, List<IcebergCdcWorkerWriteReceipt.Output> outputs) {
        if (files.size() > 1) throw new IllegalStateException("Original CDC output exceeds its fixed role");
        if (files.isEmpty()) return;
        var file = files.get(0);
        String uri = allocation.uri(slot);
        var receipt = all.get(uri);
        if (!uri.equals(file.location()) || receipt == null || receipt.bytes() != file.fileSizeInBytes()
                || receipt.bytes() <= 0 || file.recordCount() <= 0) {
            throw new IllegalStateException("Original CDC SDK descriptor differs from its exact acknowledged role");
        }
        var revision = location.exactRevision(uri.substring(allocation.scope().tableRoot().length() + 1),
                receipt.version(), receipt.bytes());
        outputs.add(new IcebergCdcWorkerWriteReceipt.Output(slot,
                new CatalogObjectMembership.ExactReceipt(uri, revision, receipt.sha256())));
    }

    /** Ordinary SDK INSERT writer is opened only on a real page, so empty completion has no physical output. */
    private static final class AppendDraft implements ConnectorPageSink {
        private final IcebergWriteContext context;
        private final String uri;
        private IcebergPageSink writer;

        AppendDraft(Table table, IcebergOutputTableHandle handle, String uri) {
            context = new IcebergWriteContext(table, IcebergTableHandleFactory.parseSchema(handle),
                    handle.schemaName(), handle.tableName());
            this.uri = uri;
        }

        @Override public void appendPage(Page page) {
            if (page.rows().isEmpty()) return;
            if (writer == null) writer = new IcebergPageSink(context, uri);
            writer.appendPage(page);
        }

        @Override public byte[] finishWithMetadata() {
            String data = "[]";
            if (writer != null) {
                byte[] raw = writer.finishWithMetadata();
                if (raw.length == 0 || raw[0] != '[') {
                    throw new IllegalStateException("Original INSERT CDC lost its SDK DATA descriptor");
                }
                data = new String(raw, java.nio.charset.StandardCharsets.UTF_8);
            }
            return ("{\"operation\":\"CDC_INSERT\",\"dataFiles\":" + data + "}")
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        }

        @Override public void abort() { if (writer != null) writer.abort(); }

        @Override public void close() { if (writer != null) writer.close(); }
    }

    @Override public synchronized void abort() {
        if (finished != null || closed) return;
        stopped = true;
        io.discardUnsubmittedDrafts();
        delegate.abort();
    }

    @Override public synchronized void close() {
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
