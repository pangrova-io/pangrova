package org.pangrova.connector.iceberg;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileContent;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor.CompactionSummary;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Derives repeatable data-file accounting from the original and candidate SDK closures. */
final class IcebergCompactionStatistics {
    private record FileMeasure(FileContent content, long bytes) {}

    private final Map<String, FileMeasure> original = new HashMap<>();
    private final Set<String> candidate = new HashSet<>();
    private long filesProduced;
    private long bytesProduced;

    void original(ContentFile<?> file) {
        if (original.size() >= IcebergCatalogPublication.MAX_MEMBERS
                || original.putIfAbsent(file.location(), measure(file)) != null) {
            throw new IllegalStateException("Compaction parent contains too many or repeated content files");
        }
    }

    void candidate(ContentFile<?> file) {
        if (candidate.size() >= IcebergCatalogPublication.MAX_MEMBERS || !candidate.add(file.location())) {
            throw new IllegalStateException("Compaction candidate contains too many or repeated content files");
        }
        var observed = measure(file);
        var inherited = original.remove(file.location());
        if (inherited != null) {
            if (!inherited.equals(observed)) {
                throw new IllegalStateException("Compaction changed inherited content-file accounting");
            }
        } else {
            if (observed.content() != FileContent.DATA) {
                throw new IllegalStateException("Compaction cannot introduce new delete files");
            }
            filesProduced = Math.addExact(filesProduced, 1L);
            bytesProduced = Math.addExact(bytesProduced, observed.bytes());
        }
    }

    CompactionSummary summary() {
        long filesCompacted = 0;
        long deleteFilesRemoved = 0;
        long bytesRewritten = 0;
        for (var measure : original.values()) {
            if (measure.content() == FileContent.DATA) {
                filesCompacted = Math.addExact(filesCompacted, 1L);
                bytesRewritten = Math.addExact(bytesRewritten, measure.bytes());
            } else {
                deleteFilesRemoved = Math.addExact(deleteFilesRemoved, 1L);
            }
        }
        if (filesCompacted == 0) {
            throw new IllegalStateException("Compaction REPLACE did not rewrite a data file");
        }
        return new CompactionSummary(filesCompacted, filesProduced, bytesRewritten,
                Math.subtractExact(bytesRewritten, bytesProduced), deleteFilesRemoved);
    }

    private static FileMeasure measure(ContentFile<?> file) {
        if (file.fileSizeInBytes() <= 0) {
            throw new IllegalStateException("Compaction content file must have a positive byte length");
        }
        return new FileMeasure(file.content(), file.fileSizeInBytes());
    }
}
