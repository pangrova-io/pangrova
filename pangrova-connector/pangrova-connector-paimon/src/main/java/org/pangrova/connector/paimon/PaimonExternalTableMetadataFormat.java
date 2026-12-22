package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.SnapshotManager;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Observe the explicit main-branch snapshot and its exact SDK-selected schema, not a mutable catalog head. */
public final class PaimonExternalTableMetadataFormat implements ExternalTableMetadataFormat {
    private static final long MAX_METADATA_OBJECT_BYTES = 4L * 1024 * 1024;
    private static final String MAIN_BRANCH = "main";

    @Override
    public Observation observe(Selection selection, MetadataReader reader) throws IOException {
        var tableRoot = tableRoot(selection);
        var object = selection.read(reader, selection.metadataUri(),
                Math.min(selection.maxBytes(), MAX_METADATA_OBJECT_BYTES));
        var snapshot = JsonSerdeUtil.fromJson(decode(object), Snapshot.class);
        if (snapshot.id() != selection.version() || snapshot.schemaId() < 0
                || snapshot.version() != 3 || !canonicalUuid(snapshot.uuid())) {
            throw new IllegalArgumentException("The selected Paimon metadata is not the fixed snapshot");
        }
        var schemaPath = new FileSystemSchemaManager(null, new Path(tableRoot), MAIN_BRANCH)
                .toSchemaPath(snapshot.schemaId()).toString();
        long remaining = selection.maxBytes() - object.receipt().revision().sizeBytes();
        var schemaObject = selection.read(reader, schemaPath, Math.min(remaining, MAX_METADATA_OBJECT_BYTES));
        var schema = TableSchema.fromJson(decode(schemaObject));
        if (schema.id() != snapshot.schemaId()) {
            throw new IllegalArgumentException("The selected Paimon snapshot has no captured schema");
        }
        // The SDK's snapshot UUID identifies this revision, not a stable table incarnation.
        return selection.observed(tableRoot, PaimonTableIdentity.schemaFingerprint(schema), Optional.empty(),
                snapshot.uuid(), List.of(object.receipt(), schemaObject.receipt()));
    }

    @Override
    public org.pangrova.connector.api.metadata.table.ConnectorReadSelection bindExternalPaimon(
            org.pangrova.connector.api.metadata.ExternalPaimonReadSnapshot original, MetadataReader reader)
            throws IOException {
        return PaimonExternalReadPlanner.bind(original, reader).selection();
    }

    @Override
    public FrozenRead planExternalPaimon(org.pangrova.connector.api.metadata.ExternalPaimonReadSnapshot original,
            org.pangrova.connector.api.metadata.SourceCatalogDeclaration catalog, MetadataReader reader,
            org.pangrova.connector.api.metadata.SplitPlanningBudget budget) throws IOException {
        return PaimonExternalReadPlanner.plan(original, catalog, reader, budget);
    }

    private static String tableRoot(Selection selection) {
        var path = new Path(selection.metadataUri());
        var directory = path.getParent();
        if (directory == null || directory.getParent() == null) {
            throw new IllegalArgumentException("External Paimon registration requires an explicit snapshot path");
        }
        var root = directory.getParent();
        var selected = new SnapshotManager(null, root, MAIN_BRANCH, null, null).snapshotPath(selection.version());
        if (!selection.metadataUri().equals(selected.toString())) {
            throw new IllegalArgumentException("External Paimon registration requires the explicit main snapshot path");
        }
        return root.toString();
    }

    private static boolean canonicalUuid(String value) {
        try {
            return value != null && UUID.fromString(value).toString().equals(value);
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private static String decode(MetadataObject object) throws IOException {
        byte[] bytes = object.bytes();
        PaimonMetadataJson.requireObject(bytes);
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
    }
}
