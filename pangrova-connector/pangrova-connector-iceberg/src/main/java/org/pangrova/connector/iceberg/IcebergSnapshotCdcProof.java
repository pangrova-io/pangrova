package org.pangrova.connector.iceberg;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeWrapper;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.connector.api.materialization.AffectedKeyMembership.Key;
import org.pangrova.connector.api.materialization.AffectedKeyMembership.Value;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.pangrova.connector.iceberg.manifest.IcebergManifestExecution;
import org.pangrova.connector.iceberg.write.IcebergLogicalParquetReader;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Bounded logical CDC of one exact snapshot interval. Immutable, identically
 * selected data files cancel without reading rows; changed files at both
 * endpoints contribute their full logical row multiset, including delete masks.
 * This does not advertise a production materialization capability.
 */
final class IcebergSnapshotCdcProof {

    private IcebergSnapshotCdcProof() {}

    record Evidence(PinnedSource base, PinnedSource target, AffectedKeyMembership membership,
            int beforeFilesRead, int afterFilesRead) {
        String fingerprint() {
            return membership.fingerprint(ChangeSetMode.CDC, base.source(), base.tenant(),
                    base.snapshot(), target.snapshot());
        }
    }

    private record LogicalRow(Key group, List<Value> values) {}

    private record Selection(Map<String, FileScanTask> tasks, IcebergAffectedKeyProof.ReadBudget budget) {}

    static Evidence compare(Table table, PinnedSource base, PinnedSource target, List<String> groupColumns) {
        long from = IcebergMaterializationSnapshotIdentity.requireToken(table, base.snapshot().snapshotToken());
        long to = IcebergMaterializationSnapshotIdentity.requireToken(table, target.snapshot().snapshotToken());
        IcebergAffectedKeyProof.requireLineage(table, from, to);
        var grouping = IcebergAffectedKeyProof.shape(table, groupColumns).grouping();
        try {
            var before = select(table, from);
            var after = select(table, to);
            var unchanged = new HashSet<String>();
            for (var entry : before.tasks().entrySet()) {
                var counterpart = after.tasks().get(entry.getKey());
                if (counterpart != null && sameLogicalRead(table, entry.getValue(), counterpart)) {
                    unchanged.add(entry.getKey());
                }
            }
            // Cancellation is by complete canonical row and multiplicity, not
            // by a possibly unenforced identifier or a changed-file count.
            var balance = new HashMap<LogicalRow, Long>();
            int beforeRead = account(table, before, unchanged, grouping, balance, -1);
            int afterRead = account(table, after, unchanged, grouping, balance, 1);
            var keys = balance.entrySet().stream()
                    .filter(entry -> entry.getValue() != 0)
                    .map(entry -> entry.getKey().group()).distinct()
                    .sorted(AffectedKeyMembership::compare).toList();
            var membership = new AffectedKeyMembership(
                    grouping.stream().map(IcebergAffectedKeyProof::field).toList(), keys);
            return new Evidence(base, target, membership, beforeRead, afterRead);
        } catch (MaterializationSourceException failure) {
            throw failure;
        } catch (IOException | RuntimeException failure) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                    "Snapshot CDC could not prove the entire retained change interval", failure);
        }
    }

    private static Selection select(Table table, long snapshot) throws IOException {
        var tasksByPath = new HashMap<String, FileScanTask>();
        var budget = new IcebergAffectedKeyProof.ReadBudget();
        IcebergManifestCompatibility.requireSelected(table, table.snapshot(snapshot));
        try (var tasks = IcebergManifestExecution.planFiles(
                table.newScan().useSnapshot(snapshot))) {
            for (FileScanTask task : tasks) {
                // Keep the same total endpoint file/row/byte limits and the
                // same Parquet/position-delete conditions as the original proof.
                budget.admit(task);
                if (task.residual().op() != Expression.Operation.TRUE
                        || tasksByPath.putIfAbsent(task.file().location(), task) != null) {
                    throw IcebergAffectedKeyProof.unsupported("Snapshot CDC requires complete unique scan files");
                }
            }
        }
        return new Selection(Map.copyOf(tasksByPath), budget);
    }

    private static int account(Table table, Selection selection, Set<String> unchanged,
            List<Types.NestedField> grouping, Map<LogicalRow, Long> balance, int direction) {
        int read = 0;
        for (var entry : selection.tasks().entrySet()) {
            if (unchanged.contains(entry.getKey())) continue;
            read++;
            IcebergLogicalParquetReader.forEachWholeFile(table, entry.getValue(), record -> {
                var values = table.schema().columns().stream()
                        .map(field -> IcebergAffectedKeyProof.value(field, record)).toList();
                selection.budget().accountRow(values);
                var row = new LogicalRow(IcebergAffectedKeyProof.key(grouping, record), values);
                balance.merge(row, (long) direction, Math::addExact);
            });
        }
        return read;
    }

    /**
     * Same Iceberg immutable physical file and exactly the same logical read:
     * whole-file ranges, schema, partition constants, and the selected delete set.
     * If any identity cannot be proven, read both endpoints instead of skipping.
     */
    private static boolean sameLogicalRead(Table table, FileScanTask before, FileScanTask after) {
        if (!sameTaskShape(table, before, after) || !sameContent(table, before.file(), after.file())
                || before.deletes().size() != after.deletes().size()) {
            return false;
        }
        var afterDeletes = new HashMap<String, DeleteFile>();
        for (DeleteFile file : after.deletes()) {
            if (afterDeletes.putIfAbsent(file.location(), file) != null) return false;
        }
        for (DeleteFile old : before.deletes()) {
            var next = afterDeletes.remove(old.location());
            if (next == null || !sameContent(table, old, next)
                    || !Objects.equals(old.referencedDataFile(), next.referencedDataFile())
                    || !Objects.equals(old.contentOffset(), next.contentOffset())
                    || !Objects.equals(old.contentSizeInBytes(), next.contentSizeInBytes())) {
                return false;
            }
        }
        return afterDeletes.isEmpty();
    }

    private static boolean sameTaskShape(Table table, FileScanTask before, FileScanTask after) {
        return before.start() == after.start() && before.length() == after.length()
                && before.schema() != null && after.schema() != null
                && before.schema().sameSchema(after.schema())
                && table.schema().sameSchema(before.schema()) && before.spec().equals(after.spec());
    }

    private static boolean sameContent(Table table, ContentFile<?> before, ContentFile<?> after) {
        if (!sameFileIdentity(before, after) || !sameFileLayout(before, after)) {
            return false;
        }
        var spec = table.specs().get(before.specId());
        if (spec == null) return false;
        var wrapper = StructLikeWrapper.forType(spec.partitionType());
        return wrapper.copyFor(before.partition()).equals(wrapper.copyFor(after.partition()));
    }

    private static boolean sameFileIdentity(ContentFile<?> before, ContentFile<?> after) {
        return before.location().equals(after.location()) && before.specId() == after.specId()
                && before.content() == after.content() && before.format() == after.format()
                && before.dataSequenceNumber() != null && before.fileSequenceNumber() != null
                && before.dataSequenceNumber().equals(after.dataSequenceNumber())
                && before.fileSequenceNumber().equals(after.fileSequenceNumber());
    }

    private static boolean sameFileLayout(ContentFile<?> before, ContentFile<?> after) {
        return before.recordCount() == after.recordCount() && before.fileSizeInBytes() == after.fileSizeInBytes()
                && Objects.equals(before.keyMetadata(), after.keyMetadata())
                && Objects.equals(before.splitOffsets(), after.splitOffsets())
                && Objects.equals(before.equalityFieldIds(), after.equalityFieldIds())
                && Objects.equals(before.firstRowId(), after.firstRowId());
    }
}
