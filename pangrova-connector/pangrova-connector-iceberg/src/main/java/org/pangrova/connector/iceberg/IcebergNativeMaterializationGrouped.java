package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.IntervalEndpoint;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Exact keyed/CDC grouping membership over two independently retained endpoint archives. */
final class IcebergNativeMaterializationGrouped {
    private IcebergNativeMaterializationGrouped() {}

    private record Opened(BaseTable table, IcebergArchiveClosureFileIO io) {}

    static void requireFirstSnapshot(UUID tableUuid, String root, IntervalEndpoint target,
            ChangeSetMode mode, List<String> groupingColumns) throws IOException {
        boolean append = mode == ChangeSetMode.APPEND_ONLY;
        if ((!append && mode != ChangeSetMode.AFFECTED_KEY && mode != ChangeSetMode.CDC)
                || groupingColumns == null || append != groupingColumns.isEmpty()) {
            throw new IllegalArgumentException("First append strategy and grouping columns disagree");
        }
        var opened = open(tableUuid, root, target);
        var first = opened.table().currentSnapshot();
        if (first.parentId() != null || first.sequenceNumber() != 1
                || !org.apache.iceberg.DataOperations.APPEND.equals(first.operation())) {
            throw new IllegalArgumentException("Expected the first direct append to an empty declaration");
        }
        // open() already requires every SDK leaf to match the original archive. An
        // append-only projection preserves bag semantics, including duplicate rows.
        if (append) return;
        try {
            IcebergAffectedKeyProof.requireIdentifiedRows(opened.table(), target.snapshot(), List.copyOf(groupingColumns));
            opened.io().requireComplete();
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    static AffectedKeyMembership plan(UUID tableUuid, String root, SourceRef source, IntervalEndpoint before,
            IntervalEndpoint target, ChangeSetMode mode, List<String> groupingColumns) throws IOException {
        if (!"iceberg".equals(source.connectorId()) || before.snapshot() == target.snapshot()
                || mode != ChangeSetMode.AFFECTED_KEY && mode != ChangeSetMode.CDC
                || groupingColumns == null || groupingColumns.isEmpty() || groupingColumns.size() > 16
                || new HashSet<>(groupingColumns).size() != groupingColumns.size()) {
            throw new IllegalArgumentException("An actual keyed/CDC Iceberg interval is required");
        }
        if (before.primary().receipt().revision().provider() != target.primary().receipt().revision().provider()
                || !before.primary().receipt().revision().scopeSha256()
                        .equals(target.primary().receipt().revision().scopeSha256())
                || before.primary().receipt().equals(target.primary().receipt())) {
            throw new IllegalArgumentException("Original grouped interval provider scope or endpoint changed");
        }
        var left = open(tableUuid, root, before);
        var right = open(tableUuid, root, target);
        try {
            var membership = IcebergAffectedKeyProof.compareArchives(left.table(), right.table(),
                    before.snapshot(), target.snapshot(), List.copyOf(groupingColumns));
            left.io().requireComplete();
            right.io().requireComplete();
            return membership;
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    private static Opened open(UUID tableUuid, String root, IntervalEndpoint endpoint) throws IOException {
        var io = new IcebergArchiveClosureFileIO(root, endpoint.primary(), endpoint.original());
        try {
            var metadata = IcebergPublicationMetadata.read(io, endpoint.primary().receipt().uri());
            var snapshot = metadata.currentSnapshot();
            if (!tableUuid.toString().equals(metadata.uuid()) || !root.equals(metadata.location())
                    || snapshot == null || snapshot.snapshotId() != endpoint.snapshot()
                    || !Objects.equals(snapshot.schemaId(), metadata.schema().schemaId())
                    || metadata.formatVersion() != 2
                    || !endpoint.primary().receipt().uri().equals(metadata.metadataFileLocation())) {
                throw new IllegalArgumentException(
                        "Original immutable Iceberg endpoint changed source, schema or snapshot");
            }
            var data = new HashSet<String>();
            IcebergRetainedSnapshotClosure.verify(
                    new IcebergRetainedSnapshotClosure.Selection(metadata.uuid(), root,
                            metadata.metadataFileLocation(), snapshot.snapshotId(), snapshot.sequenceNumber()),
                    io, ignored -> {}, ignored -> {}, content -> data.add(content.location()));
            io.markData(data);
            io.requireComplete();
            var table = new BaseTable(new StaticTableOperations(metadata, io), root);
            return new Opened(table, io);
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }
}
