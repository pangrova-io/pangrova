package org.pangrova.connector.iceberg.write;

import org.pangrova.connector.iceberg.manifest.IcebergManifestExecution;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.common.api.annotation.Internal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** Independently reads the acknowledged combined position-delete against the exact original SDK parent. */
@Internal
public final class IcebergCdcPositionProof {
    private static final int MAX_POSITIONS = 20_000;
    private static final int MAX_FILES = 1024;
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(2147483546, "file_path", Types.StringType.get()),
            Types.NestedField.required(2147483545, "pos", Types.LongType.get()));

    private IcebergCdcPositionProof() {}

    /** Every actual new delete position belongs to one live original parent file and is not already removed. */
    public static Set<String> requireOriginal(Table base, DeleteFile deleted) {
        requireDescriptor(base, deleted);
        var positions = read(base, deleted);
        var remaining = new HashSet<>(positions.keySet());
        try (var tasks = IcebergManifestExecution.planFiles(
                base.newScan().useSnapshot(base.currentSnapshot().snapshotId()))) {
            int files = 0;
            for (var task : tasks) {
                if (++files > MAX_FILES) throw new IllegalArgumentException("Original CDC parent exceeds file bound");
                String path = task.file().location();
                var selected = positions.get(path);
                if (selected == null) continue;
                if (!remaining.remove(path)) {
                    throw new IllegalArgumentException("Repeated original CDC parent file");
                }
                requireTask(base, task, selected);
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot prove original CDC parent positions", failure);
        }
        if (!remaining.isEmpty()) {
            throw new IllegalArgumentException("Original CDC delete references missing parent rows");
        }
        return Set.copyOf(positions.keySet());
    }

    private static void requireDescriptor(Table base, DeleteFile deleted) {
        if (deleted.content() != FileContent.POSITION_DELETES || deleted.format() != FileFormat.PARQUET
                || deleted.specId() != base.spec().specId() || deleted.recordCount() <= 0
                || deleted.recordCount() > MAX_POSITIONS || base.currentSnapshot() == null
                || base.spec().isPartitioned()) {
            throw new IllegalArgumentException("Invalid original CDC combined position-delete descriptor");
        }
    }

    private static void requireTask(Table base, org.apache.iceberg.FileScanTask task, Set<Long> selected) {
        if (task.spec().specId() != base.spec().specId() || task.file().format() != FileFormat.PARQUET
                || task.start() != 0 || task.deletes().stream().anyMatch(file ->
                        file.content() != FileContent.POSITION_DELETES || file.format() != FileFormat.PARQUET)) {
            throw new IllegalArgumentException("Original CDC delete references a different parent file");
        }
        var prior = IcebergCompactionExecutor.deletedPositions(base, task);
        for (long position : selected) {
            if (position >= task.file().recordCount() || prior.test(position)) {
                throw new IllegalArgumentException("Original CDC position is not a live parent row");
            }
        }
    }

    private static Map<String, Set<Long>> read(Table base, DeleteFile deleted) {
        var result = new LinkedHashMap<String, Set<Long>>();
        String previous = null;
        long prior = -1;
        long count = 0;
        try (org.apache.iceberg.io.CloseableIterable<Record> rows = Parquet
                .read(base.io().newInputFile(deleted.location(), deleted.fileSizeInBytes()))
                .project(SCHEMA).createReaderFunc(file -> GenericParquetReaders.buildReader(SCHEMA, file)).build()) {
            for (Record row : rows) {
                if (++count > deleted.recordCount() || row.get(0, Object.class) == null
                        || !(row.get(1, Object.class) instanceof Long position) || position < 0) {
                    throw new IllegalArgumentException("Original CDC position-delete row differs");
                }
                String path = row.get(0, Object.class).toString();
                int order = previous == null ? -1 : Arrays.compareUnsigned(previous.getBytes(StandardCharsets.UTF_8),
                        path.getBytes(StandardCharsets.UTF_8));
                if (order > 0 || order == 0 && position <= prior
                        || !result.computeIfAbsent(path, ignored -> new HashSet<>()).add(position)) {
                    throw new IllegalArgumentException("Original CDC combined positions are not canonical");
                }
                previous = path;
                prior = position;
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot read original CDC position-delete evidence", failure);
        }
        if (count != deleted.recordCount()) {
            throw new IllegalArgumentException("Original CDC position-delete count differs");
        }
        return Map.copyOf(result);
    }
}
