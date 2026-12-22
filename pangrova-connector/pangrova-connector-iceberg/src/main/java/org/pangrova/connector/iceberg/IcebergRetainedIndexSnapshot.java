package org.pangrova.connector.iceberg;

import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotFileDelta;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.fs.IcebergSnapshotColumnValueReader;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata;

import org.pangrova.common.lifecycle.ResourceCloser;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Read each side of a scalar inventory comparison through its own original accepted membership. */
record IcebergRetainedIndexSnapshot(IcebergAcceptedReads reads, ConnectorSession session, SchemaTableName name)
        implements SnapshotAwareMetadata {

    private RetainedIcebergSnapshot snapshot(OptionalLong version) {
        if (!session.getSchema().equals(Optional.of(name.schema()))) {
            throw new SecurityException("Iceberg index metadata requires the authorized schema");
        }
        return reads.lookup(session, name, version).orElseThrow(
                () -> new IllegalStateException("Missing exact accepted Iceberg index snapshot"));
    }

    private RetainedIcebergSnapshot selected(ConnectorReadSelection binding) {
        var original = snapshot(binding.snapshotId());
        if (!(binding.handle() instanceof IcebergTableHandle handle)
                || !original.membershipDigest().equals(
                        handle.properties().get(IcebergAcceptedReads.MEMBERSHIP_PROPERTY))) {
            throw new IllegalStateException("Iceberg index membership changed");
        }
        return original;
    }

    PhysicalSourceOwner owner(ConnectorReadSelection binding) {
        return reads.withTable(selected(binding), table -> {
            IcebergReadBinder.validate(table, (IcebergTableHandle) binding.handle(), binding);
            return binding.physicalOwner().orElseThrow();
        });
    }

    List<SnapshotDataFile> files(ConnectorReadSelection binding) {
        return reads.withTable(selected(binding), table -> {
            IcebergReadBinder.validate(table, (IcebergTableHandle) binding.handle(), binding);
            return IcebergSnapshotAwareMetadata.filesAtSnapshot(table,
                    Long.toString(binding.snapshotId().orElseThrow()));
        });
    }

    boolean canReuseAfterAppend(ConnectorReadSelection prior, ConnectorReadSelection target,
            List<SnapshotDataFile> priorFiles, List<SnapshotDataFile> targetFiles, List<SnapshotDataFile> retained) {
        var first = selected(prior);
        var second = selected(target);
        if (!first.tableUuid().equals(second.tableUuid()) || !first.tableRoot().equals(second.tableRoot())
                || first.sequence() >= second.sequence()
                || !IcebergRetainedScalarAppend.unchanged(first.members(), second.members(),
                        priorFiles, targetFiles, retained)) {
            return false;
        }
        return reads.withTable(first, table -> {
            IcebergReadBinder.validate(table, (IcebergTableHandle) prior.handle(), prior);
            return IcebergRetainedScalarAppend.deleteFree(table, priorFiles.size());
        }) && reads.withTable(second, table -> {
            IcebergReadBinder.validate(table, (IcebergTableHandle) target.handle(), target);
            return IcebergRetainedScalarAppend.appendedTo(
                    table, first.snapshot(), priorFiles.size(), targetFiles.size());
        });
    }

    ColumnValueReader reader(ConnectorReadSelection binding, List<SnapshotDataFile> requested) {
        var original = selected(binding);
        var handle = (IcebergTableHandle) binding.handle();
        return reads.withTable(original, table -> {
            IcebergReadBinder.validate(table, handle, binding);
            if (!table.currentSnapshot().deleteManifests(table.io()).isEmpty()) {
                throw new UnsupportedOperationException("Scalar Iceberg build requires a delete-free publication");
            }
            var exact = IcebergSnapshotAwareMetadata.selectedFiles(table,
                    Long.toString(binding.snapshotId().orElseThrow()), requested);
            var schema = IcebergReadSchema.scanSchema(handle, table);
            return new ColumnValueReader() {
                @Override public RowCursor readColumns(String file, List<String> columns) throws IOException {
                    var view = reads.openIndexTable(original);
                    try {
                        var reader = new IcebergSnapshotColumnValueReader(view.io(), schema, exact);
                        return new Cursor(reader.readColumns(file, columns), view);
                    } catch (IOException | RuntimeException | Error failure) {
                        ResourceCloser.closeOnFailure(failure, view);
                        throw failure;
                    }
                }

                @Override public void close() {
                    // Each cursor owns its exact provider and revision-scoped input streams.
                }
            };
        });
    }

    private static final class Cursor implements ColumnValueReader.RowCursor {
        private final ColumnValueReader.RowCursor rows;
        private final IcebergRetainedFileScan.TableView view;
        private boolean closed;
        private boolean drained;

        Cursor(ColumnValueReader.RowCursor rows, IcebergRetainedFileScan.TableView view) {
            this.rows = rows;
            this.view = view;
        }

        @Override public boolean hasNext() {
            if (closed) return false;
            try {
                if (rows.hasNext()) return true;
                close();
                return false;
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, this);
                throw failure;
            }
        }

        @Override public List<Comparable<?>> next() {
            if (!hasNext()) throw new java.util.NoSuchElementException();
            try {
                return rows.next();
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, this);
                throw failure;
            }
        }

        @Override public void close() throws IOException {
            if (closed) return;
            closed = true;
            try (view) {
                rows.close();
            }
            drained = rows.isDrained();
        }

        @Override public boolean isDrained() { return drained; }
    }

    @Override public Optional<String> currentSnapshotId() {
        return Optional.of(Long.toString(snapshot(OptionalLong.empty()).snapshot()));
    }

    @Override public Optional<CurrentSnapshotFiles> currentSnapshotFiles() {
        var selected = snapshot(OptionalLong.empty());
        String token = Long.toString(selected.snapshot());
        return Optional.of(new CurrentSnapshotFiles(token, files(selected, token)));
    }

    @Override public List<SnapshotDataFile> listFilesAtSnapshot(String token) {
        return files(snapshot(OptionalLong.of(Long.parseLong(token))), token);
    }

    private List<SnapshotDataFile> files(RetainedIcebergSnapshot selected, String token) {
        return reads.withTable(selected, table -> IcebergSnapshotAwareMetadata.filesAtSnapshot(table, token));
    }

    @Override public boolean snapshotAppliesDeletes(String token) {
        return reads.withTable(snapshot(OptionalLong.of(Long.parseLong(token))),
                table -> !table.currentSnapshot().deleteManifests(table.io()).isEmpty());
    }

    @Override public SnapshotRelation relation(String left, String right) {
        var first = snapshot(OptionalLong.of(Long.parseLong(left)));
        var second = snapshot(OptionalLong.of(Long.parseLong(right)));
        if (!first.tableUuid().equals(second.tableUuid()) || !first.tableRoot().equals(second.tableRoot())) {
            throw new IllegalStateException("Unrelated original Iceberg index snapshots");
        }
        return reads.withTable(first.sequence() > second.sequence() ? first : second,
                table -> IcebergSnapshotAwareMetadata.relation(table, left, right));
    }

    @Override public SnapshotAdvance observeAdvance(String from, String to) {
        var lineage = relation(from, to);
        if (lineage != SnapshotRelation.LEFT_ANCESTOR) return SnapshotAdvance.noAdvance(lineage);
        var files = listFilesAtSnapshot(to);
        return new SnapshotAdvance(lineage, files, delta(listFilesAtSnapshot(from), files));
    }

    @Override public SnapshotFileDelta diffFiles(String from, String to) {
        relation(from, to);
        return delta(listFilesAtSnapshot(from), listFilesAtSnapshot(to));
    }

    private static SnapshotFileDelta delta(List<SnapshotDataFile> before, List<SnapshotDataFile> after) {
        var inventory = Collectors.toMap(SnapshotDataFile::path, Function.<SnapshotDataFile>identity());
        return SnapshotFileDelta.between(before.stream().collect(inventory), after.stream().collect(inventory));
    }
}
