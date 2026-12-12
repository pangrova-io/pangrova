package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.parquet.Parquet;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** The initial unpartitioned original CDC cohort has one deterministic, SDK-owned position-delete object. */
final class IcebergIssuedPositionDeletes {
    private IcebergIssuedPositionDeletes() {}

    record Removal(String sourceUri, int specId, long recordCount, List<Long> positions) {
        Removal(DataFile source, List<Long> positions) {
            this(source.location(), source.specId(), source.recordCount(), positions);
        }

        Removal {
            Objects.requireNonNull(sourceUri);
            positions = List.copyOf(positions);
            if (positions.isEmpty()) throw new IllegalArgumentException("Expected actual original row removals");
            long previous = -1;
            for (long position : positions) {
                if (position <= previous || position >= recordCount) {
                    throw new IllegalArgumentException("Expected exact ordered source-file row positions");
                }
                previous = position;
            }
        }
    }

    static DeleteFile write(Table table, long parentSnapshot, String allocatedUri,
            List<Removal> removals, int maximumPositions) {
        return write(table, parentSnapshot, allocatedUri, removals, maximumPositions, () -> {});
    }

    static DeleteFile write(Table table, long parentSnapshot, String allocatedUri,
            List<Removal> removals, int maximumPositions, Runnable discardUnsubmitted) {
        Objects.requireNonNull(discardUnsubmitted);
        requireOriginalParent(table, parentSnapshot);
        if (removals.isEmpty() || maximumPositions <= 0 || allocatedUri == null || allocatedUri.isBlank()) {
            throw new IllegalArgumentException("Expected original CDC delete allocation");
        }
        var ordered = removals.stream().sorted((left, right) -> Arrays.compareUnsigned(
                left.sourceUri().getBytes(StandardCharsets.UTF_8),
                right.sourceUri().getBytes(StandardCharsets.UTF_8))).toList();
        requireBounded(table, ordered, maximumPositions);

        // The task-owned exact FileIO, not a random SDK filename, owns this original issued location.
        var output = table.io().newOutputFile(allocatedUri);
        try {
            PositionDeleteWriter<Record> writer = Parquet.writeDeletes(output)
                    .setAll(table.properties()).metricsConfig(MetricsConfig.forPositionDelete())
                    .withSpec(table.spec())
                    .buildPositionWriter();
            if (writer == null) {
                var failure = new NullPointerException("Official SDK returned no position-delete writer");
                org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, discardUnsubmitted::run);
                throw failure;
            }
            writeAndClose(writer, ordered, discardUnsubmitted);
            var expected = ordered.stream().map(Removal::sourceUri).toList();
            if (writer.referencedDataFiles().size() != expected.size()
                    || !expected.stream().allMatch(writer.referencedDataFiles()::contains)) {
                throw new IllegalStateException("Official SDK position-delete references differ from original rows");
            }
            return writer.toDeleteFile();
        } catch (IOException failure) {
            // No provider delete is inferred here; the existing task object owner retires only unsubmitted drafts.
            throw new UncheckedIOException("Cannot write the original Iceberg CDC position deletes", failure);
        }
    }

    private static void writeAndClose(PositionDeleteWriter<Record> writer, List<Removal> ordered,
            Runnable discardUnsubmitted) throws IOException {
        try (writer) {
            try {
                var row = PositionDelete.<Record>create();
                for (var removal : ordered) {
                    for (long position : removal.positions()) {
                        writer.write(row.set(removal.sourceUri(), position));
                    }
                }
            } catch (RuntimeException | Error failure) {
                // Stop a partial draft from being submitted by the writer's close.
                org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, discardUnsubmitted::run);
                throw failure;
            }
        }
    }

    private static void requireOriginalParent(Table table, long parentSnapshot) {
        if (!(table instanceof HasTableOperations sdk) || sdk.operations().current().formatVersion() != 2
                || table.currentSnapshot() == null || table.currentSnapshot().snapshotId() != parentSnapshot
                || table.spec().isPartitioned() || table.specs().values().stream().anyMatch(s -> s.isPartitioned())) {
            throw new IllegalArgumentException("Expected original unpartitioned v2 CDC parent");
        }
    }

    private static void requireBounded(Table table, List<Removal> removals, int maximum) {
        String previous = null;
        long count = 0;
        for (var removal : removals) {
            if (removal.specId() != table.spec().specId() || removal.sourceUri().equals(previous)) {
                throw new IllegalArgumentException("Expected each actual original current-spec data file once");
            }
            count = Math.addExact(count, removal.positions().size());
            if (count > maximum) throw new IllegalArgumentException("Original CDC row removal bound exceeded");
            previous = removal.sourceUri();
        }
    }
}
