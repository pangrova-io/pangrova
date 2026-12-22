package org.pangrova.connector.lance;

import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.connector.api.metadata.NativeDatasetInputSchema;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;

import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.function.Function;

/** Ordered logical declarations shared by V0 DDL and exact published schema intents. */
final class LanceSchemaEvolutionPlan {
    static final List<String> STRUCTURAL_COLUMN_PROPERTIES = List.of(
            "pangrova.vector.dimension.", "pangrova.array.element.",
            FileColumnDeclaration.COLUMN_PREFIX, FileColumnDeclaration.STORAGE_PREFIX);

    private LanceSchemaEvolutionPlan() {}

    record Declaration(List<LanceColumn> columns, Map<String, String> properties) {
        Declaration {
            columns = List.copyOf(columns);
            properties = Map.copyOf(properties);
            LanceFileDeclaration.requireExact(columns, properties);
        }
    }

    static void requireUserColumnName(String name) {
        if (name == null || name.isBlank() || RetainedLogicalRowIdentity.FIELD_NAME.equalsIgnoreCase(name)) {
            throw new IllegalArgumentException("Lance column name is empty or reserved");
        }
    }

    static Declaration add(LanceTableHandle current, ConnectorTableMetadata.Column column,
            Map<String, String> structuralProperties) {
        requireUserColumnName(column.name());
        if (current.columns().stream().anyMatch(value -> value.name().equals(column.name()))) {
            throw new IllegalArgumentException("Lance column already exists");
        }
        var added = LanceColumn.from(column);
        added.requireManagedWriteSupported();
        var columns = new ArrayList<>(current.columns());
        columns.add(added);
        var properties = new LinkedHashMap<>(current.properties());
        addStructuralProperties(properties, column.name(), structuralProperties);
        return new Declaration(columns, properties);
    }

    static void addStructuralProperties(Map<String, String> properties, String column,
            Map<String, String> structuralProperties) {
        for (var entry : structuralProperties.entrySet()) {
            if (STRUCTURAL_COLUMN_PROPERTIES.stream().noneMatch(prefix -> entry.getKey().equals(prefix + column))
                    || properties.putIfAbsent(entry.getKey(), entry.getValue()) != null) {
                throw new IllegalArgumentException("Lance column structural property differs from exact declaration");
            }
        }
    }

    static Declaration rename(LanceTableHandle current, String from, String to) {
        requireUserColumnName(from);
        requireUserColumnName(to);
        if (current.columns().stream().noneMatch(value -> value.name().equals(from))
                || current.columns().stream().anyMatch(value -> value.name().equals(to))) {
            throw new IllegalArgumentException("Lance RENAME requires an existing source and unused destination");
        }
        var columns = current.columns().stream().map(value -> value.name().equals(from)
                ? new LanceColumn(to, value.type(), value.signature()) : value).toList();
        var properties = new LinkedHashMap<>(current.properties());
        for (String prefix : STRUCTURAL_COLUMN_PROPERTIES) {
            String value = properties.remove(prefix + from);
            if (value != null && properties.putIfAbsent(prefix + to, value) != null) {
                throw new IllegalArgumentException("Lance RENAME destination has stale structural properties");
            }
        }
        return new Declaration(columns, properties);
    }

    static Declaration drop(LanceTableHandle current, String column) {
        requireUserColumnName(column);
        var columns = current.columns().stream().filter(value -> !value.name().equals(column)).toList();
        if (columns.size() == current.columns().size()
                || columns.stream().noneMatch(value ->
                        !RetainedLogicalRowIdentity.FIELD_NAME.equalsIgnoreCase(value.name()))) {
            throw new IllegalArgumentException("Lance DROP requires an existing non-final user column");
        }
        var properties = new LinkedHashMap<>(current.properties());
        STRUCTURAL_COLUMN_PROPERTIES.forEach(prefix -> properties.remove(prefix + column));
        return new Declaration(columns, properties);
    }

    /** Keep the actual accepted physical profile when an ordinary scalar field changes beside declared VECTORs. */
    static byte[] targetPhysicalFingerprint(ConnectorSession session, NativeDatasetControlPlane control,
            LanceTableHandle accepted, Declaration target) {
        var targetColumns = target.columns().stream().map(LanceColumn::metadata).toList();
        var vectors = accepted.columns().stream().filter(column -> column.type() == PangrovaType.VECTOR).toList();
        if (vectors.isEmpty()) {
            return control.schemaFingerprint(session, targetColumns);
        }
        var targetVectors = target.columns().stream().filter(column -> column.type() == PangrovaType.VECTOR).toList();
        if (!vectors.equals(targetVectors)) {
            throw new UnsupportedOperationException("Published VECTOR field evolution requires its own exact contract");
        }
        var originalColumns = accepted.columns().stream().map(LanceColumn::metadata).toList();
        var profile = originalSchemaProfile(accepted, requested ->
                control.schemaFingerprint(session, originalColumns, requested));
        return control.schemaFingerprint(session, targetColumns, profile);
    }

    private static NativeDatasetSchemaProfile originalSchemaProfile(LanceTableHandle accepted,
            Function<NativeDatasetSchemaProfile, byte[]> observe) {
        var standard = NativeDatasetSchemaProfile.STANDARD;
        if (MessageDigest.isEqual(observe.apply(standard), accepted.schemaFence())) return standard;
        // A VECTOR declaration alone cannot select a physical profile. Match the accepted fence.
        var vector = NativeDatasetSchemaProfile.ORDINARY_VECTOR;
        if (accepted.columns().stream().anyMatch(column -> column.type() == PangrovaType.VECTOR)
                && MessageDigest.isEqual(observe.apply(vector), accepted.schemaFence())) return vector;
        throw new IllegalArgumentException("Published schema differs from its original physical fence");
    }

    static Declaration widen(LanceTableHandle table, ConnectorTableMetadata.Column column) {
        var old = table.columns().stream().filter(value -> value.name().equals(column.name())).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown Lance column"));
        var replacement = LanceColumn.from(column);
        if (old.type() != PangrovaType.INTEGER || replacement.type() != PangrovaType.BIGINT
                || table.columns().stream().anyMatch(value -> value.type() != PangrovaType.INTEGER
                        && value.type() != PangrovaType.BIGINT)
                || table.rowCount() < 1
                || table.rowCount() > org.pangrova.protocol.catalog.NativeDatasetMutationCodec.MAX_PHYSICAL_ROWS) {
            throw new UnsupportedOperationException(
                    "Published Lance type change requires an INTEGER to BIGINT widening on 1 to 4096 rows");
        }
        return new Declaration(table.columns().stream().map(value -> value.equals(old) ? replacement : value).toList(),
                table.properties());
    }

    static SourceSchemaEvolutionIntent recoverWidening(SourceSchemaEvolutionIntent previous,
            LanceCatalogStore.Snapshot base, ConnectorTableMetadata.Column column, Declaration next) {
        if (!(previous.change() instanceof SourceSchemaEvolutionIntent.ChangeColumnType change)
                || !change.sourceName().equals(column.name())
                || !MessageDigest.isEqual(previous.target().payload(), intent(previous.executionId(), base,
                        change, previous.target().schemaSha256(), next).target().payload())) {
            throw new IllegalArgumentException("Type change differs from the original allocation");
        }
        return previous;
    }

    static SourceSchemaEvolutionIntent observeWidening(ConnectorSession session, NativeDatasetControlPlane control,
            String executionId, LanceCatalogStore.Snapshot base, ConnectorTableMetadata.Column column,
            Declaration next, int id, int allocated) {
        var current = base.table().columns().stream().map(LanceColumn::metadata).toList();
        var before = control.inputSchema(session, current, NativeDatasetSchemaProfile.STANDARD);
        var after = control.inputSchema(session, next.columns().stream().map(LanceColumn::metadata).toList(),
                NativeDatasetSchemaProfile.STANDARD);
        var oldSchema = OriginalArrowInputAllocationCodec.openSchema(before.arrowSchemaIpc());
        var newSchema = OriginalArrowInputAllocationCodec.openSchema(after.arrowSchemaIpc());
        if (!MessageDigest.isEqual(before.physicalSchemaSha256(), base.table().schemaFence())
                || !oldSchema.getCustomMetadata().equals(newSchema.getCustomMetadata())
                || oldSchema.getFields().size() != current.size() || newSchema.getFields().size() != current.size()) {
            throw new IllegalArgumentException("Type change requires the original ordered Arrow schema");
        }
        Field changed = null;
        for (int i = 0; i < current.size(); i++) {
            var original = oldSchema.getFields().get(i);
            var target = newSchema.getFields().get(i);
            if (!original.getName().equals(current.get(i).name()) || !target.getName().equals(original.getName())) {
                throw new IllegalArgumentException("Type change moved a physical field");
            }
            if (original.getName().equals(column.name())) {
                requireSignedField(original, 32);
                requireSignedField(target, 64);
                changed = target;
            } else if (!original.equals(target)) {
                throw new IllegalArgumentException("Type change altered an unrelated field");
            }
        }
        if (changed == null) throw new IllegalArgumentException("Missing original field");
        var change = new SourceSchemaEvolutionIntent.ChangeColumnType(id, column.name(),
                new Schema(List.of(changed)).serializeAsMessage(), allocated);
        return intent(executionId, base, change, after.physicalSchemaSha256(), next);
    }

    private static void requireSignedField(Field field, int width) {
        if (!field.isNullable() || !field.getChildren().isEmpty() || !field.getMetadata().isEmpty()
                || field.getDictionary() != null
                || !field.getType().equals(new org.apache.arrow.vector.types.pojo.ArrowType.Int(width, true))) {
            throw new IllegalArgumentException("Type change requires an ordinary nullable signed integer");
        }
    }

    static SourceSchemaEvolutionIntent observeNullableAddition(ConnectorSession session,
            NativeDatasetControlPlane control, String executionId, LanceCatalogStore.Snapshot accepted,
            ConnectorTableMetadata.Column column, int fieldId) {
        var beforeColumns = accepted.table().columns().stream().map(LanceColumn::metadata).toList();
        var target = add(accepted.table(), column, Map.of());
        var observed = new EnumMap<NativeDatasetSchemaProfile, NativeDatasetInputSchema>(
                NativeDatasetSchemaProfile.class);
        var profile = originalSchemaProfile(accepted.table(), requested ->
                observed.computeIfAbsent(requested, key -> control.inputSchema(session, beforeColumns, key))
                        .physicalSchemaSha256());
        var afterColumns = target.columns().stream().map(LanceColumn::metadata).toList();
        return nullableAdditionIntent(executionId, accepted, column, fieldId,
                observed.get(profile), control.inputSchema(session, afterColumns, profile));
    }

    /**
     * Builds the exact logical target from a catalog-owned accepted base, not an arbitrary target payload.
     * The proposed physical fingerprint and retained field ID must later be verified by the qualified Native producer.
     */
    static SourceSchemaEvolutionIntent renameIntent(String executionId, LanceCatalogStore.Snapshot accepted,
            SourceSchemaEvolutionIntent.RenameColumn change, byte[] proposedSchemaFence) {
        return intent(executionId, accepted, change, proposedSchemaFence,
                rename(accepted.table(), change.sourceName(), change.targetName()));
    }

    static SourceSchemaEvolutionIntent dropIntent(String executionId, LanceCatalogStore.Snapshot accepted,
            SourceSchemaEvolutionIntent.DropColumn change, byte[] proposedSchemaFence) {
        return intent(executionId, accepted, change, proposedSchemaFence,
                drop(accepted.table(), change.sourceName()));
    }

    /**
     * Build a proposed ordinary nullable addition from the same Native schema compiler used by writes.
     * The original exact physical fence and every existing ordered Arrow field must be retained.
     * The nominated ID is not yet proved by the actual SDK high-water mark and this grants no publication.
     */
    static SourceSchemaEvolutionIntent nullableAdditionIntent(String executionId, LanceCatalogStore.Snapshot accepted,
            ConnectorTableMetadata.Column column, int fieldId, NativeDatasetInputSchema baseObservation,
            NativeDatasetInputSchema targetObservation) {
        var next = add(accepted.table(), column, Map.of());
        if (!MessageDigest.isEqual(accepted.table().schemaFence(), baseObservation.physicalSchemaSha256())) {
            throw new IllegalArgumentException("Nullable addition requires the original physical schema fence");
        }
        var before = OriginalArrowInputAllocationCodec.openSchema(baseObservation.arrowSchemaIpc());
        var after = OriginalArrowInputAllocationCodec.openSchema(targetObservation.arrowSchemaIpc());
        if (!before.getFields().stream().map(Field::getName).toList()
                        .equals(accepted.table().columns().stream().map(LanceColumn::name).toList())
                || after.getFields().size() != before.getFields().size() + 1
                || !after.getFields().subList(0, before.getFields().size()).equals(before.getFields())
                || !after.getCustomMetadata().equals(before.getCustomMetadata())) {
            throw new IllegalArgumentException("Nullable addition changed unrelated ordered physical fields");
        }
        var added = after.getFields().get(before.getFields().size());
        if (!added.getName().equals(column.name()) || !added.isNullable() || !added.getChildren().isEmpty()
                || added.getDictionary() != null || !added.getMetadata().isEmpty()) {
            throw new IllegalArgumentException("Nullable addition requires one ordinary scalar physical field");
        }
        var change = new SourceSchemaEvolutionIntent.AddNullableColumn(fieldId, column.name(),
                new Schema(List.of(added)).serializeAsMessage());
        return intent(executionId, accepted, change, targetObservation.physicalSchemaSha256(), next);
    }

    /** Validate recovery against the same requested logical declaration without querying another schema fingerprint. */
    static SourceSchemaEvolutionIntent requireRecoveredNullableAddition(SourceSchemaEvolutionIntent original,
            LanceCatalogStore.Snapshot accepted, ConnectorTableMetadata.Column column, OptionalInt proposedFieldId) {
        if (!(original.change() instanceof SourceSchemaEvolutionIntent.AddNullableColumn addition)
                || !column.name().equals(addition.targetName())
                || (proposedFieldId.isPresent() && proposedFieldId.getAsInt() != addition.fieldId())) {
            throw new IllegalArgumentException("Nullable addition differs from its original durable proposal");
        }
        var expected = intent(original.executionId(), accepted, original.change(), original.target().schemaSha256(),
                add(accepted.table(), column, Map.of()));
        // Reconstruct only canonical logical metadata, never the Native field observation or allocated identity.
        if (!MessageDigest.isEqual(expected.target().payload(), original.target().payload())) {
            throw new IllegalArgumentException("Nullable logical target differs from its original durable proposal");
        }
        return original;
    }

    private static SourceSchemaEvolutionIntent intent(String executionId, LanceCatalogStore.Snapshot accepted,
            SourceSchemaEvolutionIntent.Change change, byte[] proposedSchemaFence, Declaration declaration) {
        var base = accepted.table();
        var target = new LanceTableHandle(base.catalog(), base.tenantId(), base.table(), base.tableId(),
                base.datasetUri(), declaration.columns(), declaration.properties(), proposedSchemaFence,
                Math.addExact(base.version(), 1), Math.addExact(base.revision(), 1), base.rowCount());
        return new SourceSchemaEvolutionIntent(executionId,
                new SourceSnapshot(LanceCatalogStore.state(base), accepted.reference()),
                LanceCatalogStore.state(target), change);
    }
}
