package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.pangrova.connector.iceberg.manifest.IcebergManifestExecution;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.AffectedKeyMembership;
import org.pangrova.connector.api.materialization.AffectedKeyMembership.Field;
import org.pangrova.connector.api.materialization.AffectedKeyMembership.Key;
import org.pangrova.connector.api.enums.AffectedKeyScalarType;
import org.pangrova.connector.api.materialization.AffectedKeyMembership.Value;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.iceberg.write.IcebergLogicalParquetReader;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Bounded private logical endpoint comparison for affected grouping keys.
 * Physical rewrites are not logical changes. The caller owns exact retained
 * endpoint tags; this does not publish or advertise materialization support.
 */
final class IcebergAffectedKeyProof {

    private static final int MAX_ROWS = 16_384;
    private static final int MAX_FILES = 1_024;
    private static final int MAX_ANCESTORS = 4_096;
    private static final long MAX_FILE_BYTES = 128L * 1024 * 1024;
    private static final long MAX_CANONICAL_BYTES = 8L * 1024 * 1024;

    private IcebergAffectedKeyProof() {}

    /** Exact membership and endpoint holds that produced it. */
    record Evidence(PinnedSource base, PinnedSource target, AffectedKeyMembership membership) {
        List<Field> fields() { return membership.fields(); }
        List<Key> keys() { return membership.keys(); }
        String fingerprint() {
            return membership.fingerprint(base.source(), base.tenant(), base.snapshot(), target.snapshot());
        }
    }

    static List<String> grouping(PinnedSource from, PinnedSource to, ChangeSetPlan plan) {
        if (plan.mode() != ChangeSetMode.AFFECTED_KEY || !plan.source().equals(from.source())
                || plan.affectedKeys().isEmpty()
                || !plan.fromSnapshot().equals(from.snapshot()) || !plan.toSnapshot().equals(to.snapshot())) {
            throw incomplete();
        }
        return plan.affectedKeys().orElseThrow().fields().stream().map(Field::name).toList();
    }

    static ChangeProof verified(Evidence actual, ChangeSetPlan plan) {
        if (!actual.membership().equals(plan.affectedKeys().orElseThrow())
                || !Sha256Digests.equalSha256(actual.fingerprint(), plan.planFingerprint())) {
            throw incomplete();
        }
        return new ChangeProof(plan.source(), actual.base().snapshot().snapshotToken(),
                actual.target().snapshot().snapshotToken(), ChangeSetMode.AFFECTED_KEY,
                AffectedKeyMembership.verificationFingerprint(plan.planFingerprint()),
                AffectedKeyMembership.PROOF_VERSION, Instant.now(), true);
    }

    private static MaterializationSourceException incomplete() {
        return new MaterializationSourceException(MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                "Affected-key proof differs from the exact pinned plan");
    }

    private record Row(Key group, List<Value> values) {
        private Row {
            values = List.copyOf(values);
        }
    }

    static Evidence compare(Table table, PinnedSource base, PinnedSource target, List<String> groupColumns) {
        String from = base.snapshot().snapshotToken();
        String to = target.snapshot().snapshotToken();
        long fromId = IcebergMaterializationSnapshotIdentity.requireToken(table, from);
        long toId = IcebergMaterializationSnapshotIdentity.requireToken(table, to);
        requireLineage(table, fromId, toId);
        var shape = shape(table, groupColumns);
        var membership = differences(read(table, fromId, shape.identifier(), shape.grouping()),
                read(table, toId, shape.identifier(), shape.grouping()), shape);
        return new Evidence(base, target, membership);
    }

    /** Exact logical grouping difference across two independently retained endpoint tables. */
    static AffectedKeyMembership compareArchives(Table before, Table after, long fromId, long toId,
            List<String> groupColumns) {
        if (fromId <= 0 || toId <= 0 || fromId == toId) {
            throw incomplete();
        }
        if (!before.schema().sameSchema(after.schema()) || before.schema().schemaId() != after.schema().schemaId()) {
            throw unsupported("Affected-key endpoint schema changed");
        }
        requireLineage(after, fromId, toId);
        var shape = shape(after, groupColumns);
        return differences(read(before, fromId, shape.identifier(), shape.grouping()),
                read(after, toId, shape.identifier(), shape.grouping()), shape);
    }

    private static AffectedKeyMembership differences(Map<Key, Row> before, Map<Key, Row> after, Shape shape) {
        Set<Key> changed = new LinkedHashSet<>();
        before.forEach((id, row) -> {
            if (!row.equals(after.get(id))) {
                changed.add(row.group());
                if (after.containsKey(id)) changed.add(after.get(id).group());
            }
        });
        after.forEach((id, row) -> {
            if (!before.containsKey(id)) changed.add(row.group());
        });
        var ordered = changed.stream().sorted(AffectedKeyMembership::compare).toList();
        return new AffectedKeyMembership(
                shape.grouping().stream().map(IcebergAffectedKeyProof::field).toList(), ordered);
    }

    record Shape(List<Types.NestedField> identifier, List<Types.NestedField> grouping) {}

    static void requireIdentifiedRows(Table table, long snapshot, List<String> groupColumns) {
        var shape = shape(table, groupColumns);
        read(table, snapshot, shape.identifier(), shape.grouping());
    }

    static Shape shape(Table table, List<String> groupColumns) {
        var allFields = table.schema().columns();
        if (allFields.isEmpty() || allFields.size() > 64 || allFields.stream().anyMatch(field -> !supported(field))) {
            throw unsupported("Affected-key requires a bounded primitive schema");
        }
        var identityIds = table.schema().identifierFieldIds();
        var identity = allFields.stream().filter(field -> identityIds.contains(field.fieldId())).toList();
        if (identity.isEmpty() || identity.size() != identityIds.size()
                || identity.stream().anyMatch(Types.NestedField::isOptional)) {
            throw unsupported("Affected-key requires required top-level durable identifier fields");
        }
        if (groupColumns.isEmpty() || groupColumns.size() > 16
                || new HashSet<>(groupColumns).size() != groupColumns.size()) {
            throw unsupported("Affected-key requires distinct selected grouping fields");
        }
        var grouping = new ArrayList<Types.NestedField>();
        for (String column : groupColumns) {
            var field = allFields.stream().filter(candidate -> candidate.name().equals(column)).findFirst()
                    .orElseThrow(() -> unsupported("Affected-key grouping field is not directly selected"));
            grouping.add(field);
        }
        grouping.sort(Comparator.comparingInt(Types.NestedField::fieldId));
        return new Shape(List.copyOf(identity), List.copyOf(grouping));
    }

    static void requireLineage(Table table, long from, long to) {
        var snapshot = table.snapshot(to);
        for (int i = 0; i < MAX_ANCESTORS && snapshot != null; i++) {
            if (snapshot.schemaId() == null || snapshot.schemaId() != table.schema().schemaId()) {
                throw unsupported("Affected-key history changes its schema");
            }
            if (snapshot.snapshotId() == from) return;
            snapshot = snapshot.parentId() == null ? null : table.snapshot(snapshot.parentId());
        }
        throw unavailable("Affected-key retained ancestry is incomplete or exceeds its limit");
    }

    private static Map<Key, Row> read(Table table, long snapshot,
            List<Types.NestedField> identifier, List<Types.NestedField> grouping) {
        Map<Key, Row> rows = new HashMap<>();
        var budget = new ReadBudget();
        IcebergManifestCompatibility.requireSelected(table, table.snapshot(snapshot));
        try (var tasks = IcebergManifestExecution.planFiles(
                table.newScan().useSnapshot(snapshot))) {
            for (FileScanTask task : tasks) {
                budget.admit(task);
                IcebergLogicalParquetReader.forEachWholeFile(table, task, record -> {
                    if (rows.size() >= MAX_ROWS) {
                        throw unsupported("Affected-key logical row proof exceeds its budget");
                    }
                    var values = table.schema().columns().stream().map(field -> value(field, record)).toList();
                    budget.accountRow(values);
                    var id = key(identifier, record);
                    if (id.values().stream().anyMatch(value -> value.canonical() == null)
                            || rows.putIfAbsent(id, new Row(key(grouping, record), values)) != null) {
                        throw unsupported("Affected-key identifier is null or not unique at the selected endpoint");
                    }
                });
            }
        } catch (MaterializationSourceException failure) {
            throw failure;
        } catch (IOException | RuntimeException failure) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                    "Affected-key could not read the complete retained endpoint", failure);
        }
        return rows;
    }

    static Key key(List<Types.NestedField> fields, Record row) {
        return new Key(fields.stream().map(field -> value(field, row)).toList());
    }

    static Field field(Types.NestedField field) {
        return new Field(field.fieldId(), field.name(), AffectedKeyScalarType.valueOf(field.type().typeId().name()));
    }

    private static boolean supported(Types.NestedField field) {
        return switch (field.type().typeId()) {
            case BOOLEAN, INTEGER, LONG, STRING, DATE -> true;
            default -> false;
        };
    }

    static Value value(Types.NestedField field, Record row) {
        Object value = row.getField(field.name());
        String canonical = value == null ? null : switch (field.type().typeId()) {
            case BOOLEAN -> Boolean.toString((Boolean) value);
            case INTEGER -> Integer.toString((Integer) value);
            case LONG -> Long.toString((Long) value);
            case STRING -> value.toString();
            case DATE -> ((LocalDate) value).toString();
            default -> throw unsupported("Unsupported affected-key field type");
        };
        return new Value(field(field), canonical);
    }

    static final class ReadBudget {
        private int files;
        private long bytes;
        private long physicalRows;
        private long canonicalBytes;

        void admit(FileScanTask task) {
            var file = task.file();
            if (task.start() != 0 || task.length() != file.fileSizeInBytes() || file.format() != FileFormat.PARQUET) {
                throw unsupported("Affected-key requires complete unsplit Parquet files");
            }
            account(file.fileSizeInBytes(), file.recordCount());
            for (var delete : task.deletes()) {
                if (delete.content() != FileContent.POSITION_DELETES || delete.format() != FileFormat.PARQUET) {
                    throw unsupported("Affected-key only supports Parquet position deletes");
                }
                account(delete.fileSizeInBytes(), delete.recordCount());
            }
        }

        private void account(long size, long count) {
            if (size <= 0 || count < 0 || size > MAX_FILE_BYTES - bytes || count > MAX_ROWS - physicalRows
                    || ++files > MAX_FILES) {
                throw unsupported("Affected-key scan exceeds its private proof budget");
            }
            bytes += size;
            physicalRows += count;
        }

        void accountRow(List<Value> values) {
            for (Value value : values) {
                if (value.canonical() == null) continue;
                canonicalBytes += value.canonical().getBytes(StandardCharsets.UTF_8).length;
                if (canonicalBytes > MAX_CANONICAL_BYTES) {
                    throw unsupported("Affected-key canonical values exceed their proof budget");
                }
            }
        }
    }

    private static MaterializationSourceException unavailable(String reason) {
        return new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE, reason);
    }

    static MaterializationSourceException unsupported(String reason) {
        return new MaterializationSourceException(MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED, reason);
    }
}
