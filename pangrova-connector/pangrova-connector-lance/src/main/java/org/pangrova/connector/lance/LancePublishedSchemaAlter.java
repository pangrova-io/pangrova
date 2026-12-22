package org.pangrova.connector.lance;

import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetOriginalField;
import org.pangrova.connector.api.metadata.NativeDatasetOriginalSchema;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity;
import org.pangrova.connector.api.session.ConnectorSession;

import java.security.MessageDigest;
import java.util.Map;
import java.util.OptionalInt;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

/** Binds SQL names to one accepted physical schema and keeps its admitted owner through publication. */
record LancePublishedSchemaAlter(LanceCatalogStore store, NativeDatasetControlPlane control,
        ConnectorSession session, LanceTableHandle selected) {
    LancePublishedSchemaAlter {
        if (selected.version() <= 0 || !selected.datasetUri().startsWith("s3://")
                || LanceManagedBlobDeclaration.declared(selected.properties())
                || LanceRealtimeTableDeclaration.declared(selected.properties())) {
            throw new UnsupportedOperationException("Published ALTER requires an ordinary managed Lance S3 table");
        }
    }

    void rename(String from, String to) {
        requireAvailableName(to);
        existing(from, id -> new SourceSchemaEvolutionIntent.RenameColumn(id, from, to));
    }

    void drop(String column) {
        existing(column, id -> new SourceSchemaEvolutionIntent.DropColumn(id, column));
    }

    private static void requireSimpleName(String name) {
        LanceSchemaEvolutionPlan.requireUserColumnName(name);
        if (name.length() > 1024 || !name.matches("[A-Za-z][A-Za-z0-9_]*")) {
            throw new IllegalArgumentException("Published ALTER requires a simple top-level user field");
        }
    }

    private void requireAvailableName(String name) {
        requireSimpleName(name);
        if (selected.columns().stream().anyMatch(column -> column.name().equalsIgnoreCase(name))) {
            throw new IllegalArgumentException("Lance column already exists");
        }
    }

    private void existing(String name, IntFunction<SourceSchemaEvolutionIntent.Change> operation) {
        requireSimpleName(name);
        var original = selected.columns().stream().filter(column -> column.name().equals(name)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown Lance column"));
        switch (original.type()) {
            case ARRAY, MAP, STRUCT, VECTOR -> throw new UnsupportedOperationException(
                    "Published ALTER requires an ordinary scalar field");
            default -> { }
        }
        var owner = session.getQueryAuthority().orElseThrow();
        try (var ignored = owner.enterOperation()) {
            var base = accepted();
            var previous = store.reopenSchemaEvolutionIntent(owner.queryId(), base);
            var intent = previous.orElseGet(() -> {
                int id = fields(base).fields().stream().filter(field -> field.name().equals(name))
                        .findFirst().orElseThrow(() -> new IllegalArgumentException("Unknown Lance column")).fieldId();
                return existingIntent(session, control, owner.queryId(), base, operation.apply(id));
            });
            if (!intent.change().equals(operation.apply(intent.change().fieldId()))) {
                throw new IllegalArgumentException("ALTER differs from its original durable operation");
            }
            publish(session, control, intent);
        }
    }

    private static SourceSchemaEvolutionIntent existingIntent(ConnectorSession session,
            NativeDatasetControlPlane control, String executionId, LanceCatalogStore.Snapshot base,
            SourceSchemaEvolutionIntent.Change change) {
        if (change instanceof SourceSchemaEvolutionIntent.RenameColumn rename) {
            var next = LanceSchemaEvolutionPlan.rename(base.table(), rename.sourceName(), rename.targetName());
            var schema = LanceSchemaEvolutionPlan.targetPhysicalFingerprint(session, control, base.table(), next);
            return LanceSchemaEvolutionPlan.renameIntent(executionId, base, rename, schema);
        }
        if (change instanceof SourceSchemaEvolutionIntent.DropColumn drop) {
            var next = LanceSchemaEvolutionPlan.drop(base.table(), drop.sourceName());
            var schema = LanceSchemaEvolutionPlan.targetPhysicalFingerprint(session, control, base.table(), next);
            return LanceSchemaEvolutionPlan.dropIntent(executionId, base, drop, schema);
        }
        throw new IllegalArgumentException("Expected a rename or drop of an existing field");
    }

    void add(ConnectorTableMetadata.Column column, Map<String, String> structuralProperties) {
        requireAvailableName(column.name());
        if (column.fieldId().isPresent() || !structuralProperties.isEmpty()) {
            throw new IllegalArgumentException("Published ADD requires a scalar column without a supplied field ID");
        }
        var owner = session.getQueryAuthority().orElseThrow();
        try (var ignored = owner.enterOperation()) {
            var base = accepted();
            var intent = store.reopenSchemaEvolutionIntent(owner.queryId(), base)
                    .map(original -> LanceSchemaEvolutionPlan.requireRecoveredNullableAddition(
                            original, base, column, OptionalInt.empty()))
                    .orElseGet(() -> reserve(owner.queryId(), base, column));
            publish(session, control, intent);
        }
    }

    void changeType(ConnectorTableMetadata.Column column, Map<String, String> structuralProperties) {
        requireSimpleName(column.name());
        if (column.fieldId().isPresent() || !structuralProperties.isEmpty()) {
            throw new IllegalArgumentException("Type change cannot supply field IDs or structural properties");
        }
        var next = LanceSchemaEvolutionPlan.widen(selected, column);
        var owner = session.getQueryAuthority().orElseThrow();
        try (var ignored = owner.enterOperation()) {
            var base = accepted();
            var intent = store.reopenSchemaEvolutionIntent(owner.queryId(), base)
                    .map(original -> LanceSchemaEvolutionPlan.recoverWidening(original, base, column, next))
                    .orElseGet(() -> {
                        var original = fields(base);
                        int id = original.fields().stream().filter(field -> field.name().equals(column.name()))
                                .findFirst().orElseThrow().fieldId();
                        int allocated = original.nextFieldId().orElseThrow(() -> new UnsupportedOperationException(
                                "Published type change requires the original SDK field boundary"));
                        var change = LanceSchemaEvolutionPlan.observeWidening(session, control,
                                owner.queryId(), base, column, next, id, allocated);
                        store.recordSchemaEvolutionIntent(change);
                        return change;
                    });
            publish(session, control, intent);
        }
    }

    private SourceSchemaEvolutionIntent reserve(String executionId, LanceCatalogStore.Snapshot base,
            ConnectorTableMetadata.Column column) {
        int id = fields(base).nextFieldId().orElseThrow(() -> new UnsupportedOperationException(
                "Published ADD requires the SDK's non-reusable field allocation boundary"));
        var intent = LanceSchemaEvolutionPlan.observeNullableAddition(session, control, executionId, base, column, id);
        store.recordSchemaEvolutionIntent(intent);
        return intent;
    }

    private LanceCatalogStore.Snapshot accepted() {
        var base = store.loadSnapshot(selected);
        if (!base.table().equals(selected) || !base.reference().deployment().catalog().equals(selected.catalog())
                || base.reference().exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalStateException("Published ALTER requires the exact selected retained revision");
        }
        return base;
    }

    private NativeDatasetOriginalSchema fields(LanceCatalogStore.Snapshot base) {
        var schema = control.schemaEvolutionFields(session, base.reference(), SplitPlanningBudget.standard(),
                selected.columns().stream().map(LanceColumn::name).collect(Collectors.toUnmodifiableSet()));
        if (!schema.fields().stream().map(NativeDatasetOriginalField::name).toList()
                .equals(selected.columns().stream().map(LanceColumn::name).toList())) {
            throw new IllegalStateException("Original SDK fields differ from the accepted declaration");
        }
        return schema;
    }

    static void publish(ConnectorSession session, NativeDatasetControlPlane control,
            SourceSchemaEvolutionIntent intent) {
        var columns = LanceCatalogStore.decode(intent.base().table()).columns().stream().map(LanceColumn::name)
                .filter(name -> !RetainedLogicalRowIdentity.FIELD_NAME.equalsIgnoreCase(name))
                .collect(Collectors.toUnmodifiableSet());
        var result = control.publishSchemaAlter(session, intent, columns);
        requirePublication(intent, result);
    }

    static void requirePublication(SourceSchemaEvolutionIntent intent, SourceSnapshot result) {
        var target = LanceCatalogStore.decode(intent.target());
        var ref = result.reference();
        var base = intent.base().reference();
        if (!target.equals(LanceCatalogStore.decode(result.table()))
                || !ref.deployment().equals(base.deployment()) || !ref.namingScheme().equals(base.namingScheme())
                || !ref.exactRevisionScopeSha256().equals(base.exactRevisionScopeSha256())
                || ref.membershipId().equals(base.membershipId())
                || MessageDigest.isEqual(ref.manifestSha256(), base.manifestSha256())
                || !ref.tenant().equals(target.tenantId()) || !ref.tableId().equals(target.tableId())
                || !ref.datasetUri().equals(target.datasetUri()) || ref.generation() != intent.target().generation()
                || ref.version() != target.version() || ref.exactRevisionScopeSha256().isEmpty()
                || !MessageDigest.isEqual(ref.schemaSha256(), target.schemaFence())) {
            throw new IllegalStateException("Published ALTER did not return the exact accepted target");
        }
    }
}
