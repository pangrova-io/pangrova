package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.util.StructLikeWrapper;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Exact attached SDK delete objects, distinct physical membership and conservative repeated read bytes. */
final class IcebergCompactionDeleteInputs {
    private IcebergCompactionDeleteInputs() {}

    record Selection(long physicalRows, long uniqueInputBytes, long plannedReadBytes, long deletePayloadBytes,
            List<CatalogObjectMembership.Required> objects) {
        Selection {
            objects = List.copyOf(objects);
        }
    }

    static Selection verify(Table table, long snapshot, List<FileScanTask> tasks,
            IcebergCompactionDataStage.Limits limits) {
        if (table.currentSnapshot() == null || table.currentSnapshot().snapshotId() != snapshot
                || tasks.isEmpty() || tasks.size() > limits.maxInputFiles()) {
            throw new IllegalArgumentException("Delete-aware Iceberg group requires its original source and bounds");
        }
        var spec = table.spec();
        var partition = StructLikeWrapper.forType(spec.partitionType()).set(tasks.get(0).file().partition());
        var objects = new TreeMap<String, Long>(Utf8Order::compareUnsigned);
        var data = new HashSet<String>();
        var deletes = new HashSet<String>();
        long rows = 0;
        long readBytes = 0;
        long deletePayload = 0;
        for (var task : tasks) {
            var file = task.file();
            if (!IcebergCompactionDataStage.isWholeFile(task, spec.specId())
                    || !partition.equals(StructLikeWrapper.forType(spec.partitionType()).set(file.partition()))
                    || !data.add(file.location())) {
                throw new IllegalArgumentException("Delete-aware Iceberg group must contain disjoint whole data");
            }
            add(objects, file.location(), file.fileSizeInBytes());
            rows = Math.addExact(rows, file.recordCount());
            readBytes = Math.addExact(readBytes, file.fileSizeInBytes());
            long deletionBytes = verifyDeletes(table, task, objects, deletes);
            readBytes = Math.addExact(readBytes, deletionBytes);
            // Data transfer closes this file's SDK reader and deletion predicate before the next task.
            // Reserve the largest simultaneous typed delete payload; never amortize across Worker slots.
            deletePayload = Math.max(deletePayload,
                    IcebergCompactionDeleteSelection.reservedDeletePayload(table.schema(), task.deletes()));
            if (objects.size() > limits.maxInputFiles() || readBytes > limits.maxInputBytes()) {
                throw new IllegalArgumentException("Delete-aware Iceberg group exceeds its original input budget");
            }
        }
        if (deletes.isEmpty() || !java.util.Collections.disjoint(data, deletes)) {
            throw new IllegalArgumentException("Delete-aware Iceberg group needs real attached distinct deletes");
        }
        long bytes = objects.values().stream().reduce(0L, Math::addExact);
        return new Selection(rows, bytes, readBytes, deletePayload, objects.entrySet().stream()
                .map(entry -> new CatalogObjectMembership.Required(entry.getKey(), entry.getValue())).toList());
    }

    private static long verifyDeletes(Table table, FileScanTask task, Map<String, Long> objects,
            HashSet<String> deletes) {
        var equality = task.deletes().stream().filter(file -> file.content() == FileContent.EQUALITY_DELETES).toList();
        IcebergCompactionDeleteSelection.requireBoundedKeys(table.schema(), equality);
        long readBytes = 0;
        for (var delete : task.deletes()) {
            requireExactDelete(task, delete);
            add(objects, delete.location(), delete.fileSizeInBytes());
            deletes.add(delete.location());
            // Charge each attachment's complete physical bytes, including repeated
            // SDK access to a shared object. This is a conservative plan estimate,
            // not a measurement of actual ranged reads or retry traffic.
            readBytes = Math.addExact(readBytes, delete.fileSizeInBytes());
        }
        return readBytes;
    }

    private static void requireExactDelete(FileScanTask task, DeleteFile delete) {
        if (delete.recordCount() < 0 || delete.fileSizeInBytes() <= 0
                || delete.specId() != task.spec().specId()
                || !(delete.content() == FileContent.POSITION_DELETES
                        || delete.content() == FileContent.EQUALITY_DELETES)) {
            throw new IllegalArgumentException("Iceberg attached delete differs from the qualified current spec");
        }
        if (delete.format() != FileFormat.PUFFIN) {
            if (delete.contentOffset() != null || delete.contentSizeInBytes() != null) {
                throw new IllegalArgumentException("Ordinary delete cannot declare a Puffin slice");
            }
            return;
        }
        var offset = delete.contentOffset();
        var size = delete.contentSizeInBytes();
        if (delete.content() != FileContent.POSITION_DELETES || offset == null || size == null
                || offset < 0 || size <= 0 || offset > delete.fileSizeInBytes() - size) {
            throw new IllegalArgumentException("Iceberg deletion vector lacks its exact valid object interval");
        }
    }

    private static void add(Map<String, Long> objects, String uri, long bytes) {
        var previous = objects.putIfAbsent(uri, bytes);
        if (previous != null && previous != bytes) {
            throw new IllegalArgumentException("Iceberg attached object has inconsistent physical size");
        }
    }
}
