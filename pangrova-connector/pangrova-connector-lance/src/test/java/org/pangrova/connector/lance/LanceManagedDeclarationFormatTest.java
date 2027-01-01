package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.LanceDeclarationFormat.NameBinding;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class LanceManagedDeclarationFormatTest {
    @Test
    void describeRestoresOnlyTheTypedColumnsAndRejectsPhysicalMetadata() {
        var format = new LanceManagedDeclarationFormat();
        var name = new SchemaTableName("sales", "files");
        var projection = """
                [{"name":"id","type":"BIGINT","signature":{"base":"BIGINT","parameters":[]}}]
                """.strip();
        var selected = format.describe(name, projection.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertEquals(name, selected.table());
        assertEquals(List.of("id"), selected.columns());
        assertEquals(PangrovaType.BIGINT, selected.typedColumns().get(0).type());
        assertEquals(Map.of(), selected.properties());
        var mixed = projection.replace("\"name\"", "\"datasetUri\":\"s3://hidden\",\"name\"");
        assertThrows(IllegalArgumentException.class,
                () -> format.describe(name, mixed.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }

    @Test
    void preservesFileDeclarationAndRejectsChangesToTheOriginalIdentity() {
        var format = new LanceManagedDeclarationFormat();
        var typed = new ConnectorTableMetadata.Column("picture", PangrovaType.STRUCT, OptionalInt.empty(),
                PangrovaTypeConverter.fromSqlTypeName("FILE"));
        var definition = new ConnectorTableMetadata(new SchemaTableName("sales", "files"), List.of("picture"),
                List.of(typed), Map.of("pangrova.file.column.picture", "true", "pangrova.file.storage.picture", "MANAGED"));
        var schema = new byte[32];
        schema[0] = 5;
        String id = UUID.randomUUID().toString();
        var original = format.declare("lake", "tenant", id, "s3://example/sales/" + id + ".lance",
                definition, profile -> {
                    assertEquals(NativeDatasetSchemaProfile.STANDARD, profile);
                    return schema;
                });
        var decoded = format.restore("lake", original);
        assertEquals(definition, decoded);
        assertEquals(definition.fileColumns(), decoded.fileColumns());
        assertEquals(1, decoded.fileColumns().size());
        assertArrayEquals(schema, original.schemaSha256());
        var next = format.project("lake", original, 2, 11);
        assertEquals(3, next.revision());
        assertEquals(2, LanceCatalogStore.decode(next).version());
        assertEquals(11, LanceCatalogStore.decode(next).rowCount());
        assertArrayEquals(schema, next.schemaSha256());
        assertArrayEquals(next.payload(), format.project("lake", original, 2, 11).payload());
        var fingerprint = "a".repeat(64);
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-id", 3), "tenant",
                id, 1, next.datasetUri(), 2, "_pangrova/prepared/" + fingerprint + ".manifest",
                schema, schema, 42, "V2", fingerprint, 3, "b".repeat(64));
        var selected = format.originalFileSelection("lake", next, snapshot, "picture");
        assertEquals(2, selected.snapshotId().orElseThrow());
        assertEquals(definition, selected.declaration().metadata());
        assertEquals(LanceSnapshotResolver.acceptedReadIdentity(snapshot), selected.sourceIdentity());
        assertThrows(SecurityException.class, () -> format.originalFileSelection("lake", next, snapshot, "other"));
        var changedVersion = format.project("lake", original, 3, 12);
        assertThrows(SecurityException.class, () ->
                format.originalFileSelection("lake", changedVersion, snapshot, "picture"));
        assertThrows(IllegalArgumentException.class, () -> format.project("lake", original, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> format.project("lake", next, 3, 15));
        assertThrows(IllegalArgumentException.class, () -> format.restore("foreign", original));
        var changed = new SourceTableState(original.key(), UUID.randomUUID().toString(), original.datasetUri(),
                original.generation(), 1, 0, 0, original.schemaSha256(), original.payload());
        assertThrows(IllegalStateException.class, () -> format.restore("lake", changed));
        var invalid = new ConnectorTableMetadata(definition.table(), List.of("picture"),
                List.of(new ConnectorTableMetadata.Column("picture", PangrovaType.BIGINT)), definition.properties());
        assertThrows(IllegalArgumentException.class, () -> format.declare("lake", "tenant", id, original.datasetUri(),
                invalid, profile -> { throw new AssertionError("Invalid FILE reached the Worker"); }));
    }

    @Test
    void appendCarriesTheOriginalManifestAndPositiveRowCount() {
        var format = new LanceManagedDeclarationFormat();
        var id = UUID.randomUUID().toString();
        var schema = new byte[32];
        schema[0] = 5;
        var name = new SchemaTableName("sales", "orders");
        var definition = new ConnectorTableMetadata(name, List.of("amount"),
                List.of(new ConnectorTableMetadata.Column("amount", PangrovaType.BIGINT)), Map.of());
        var path = "sales/" + id + ".lance";
        var original = format.declare("lake", "tenant", id, "s3://example/" + path, definition, ignored -> schema);
        var head = format.project("lake", original, 2, 11);
        var fingerprint = "a".repeat(64);
        var key = "_pangrova/prepared/" + fingerprint + ".manifest";
        var revision = new ExactObjectRevision(StorageType.S3, "b".repeat(64), path + "/" + key, "version-1", 42);
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-id", 3), "tenant",
                id, 1, head.datasetUri(), 2, key, schema, schema, 42, "V2", fingerprint, 3, revision.scopeSha256());
        var session = session();
        var metadata = format.insert("lake", head, Optional.empty(), Optional.of(snapshot), Optional.of(revision), session, () -> {});
        var handle = metadata.getTableHandle(session, name);
        var stats = metadata.getTableStatistics(session, handle);
        assertEquals(11, stats.rowCount());
        assertEquals(-1, stats.sourceWorkUnits());
        var output = (LanceOutputHandle) metadata.beginInsert(session, handle);
        assertEquals(NativeWriteOperation.APPEND, output.allocation().operation());
        assertEquals(2, output.allocation().readVersion());
        assertEquals(revision, output.ordinaryBaseManifestRevision());
        assertThrows(SecurityException.class, () -> metadata.beginInsert(session(), handle));
        assertThrows(IllegalArgumentException.class, () ->
                format.insert("lake", head, Optional.empty(), Optional.of(snapshot), Optional.empty(), session, () -> {}));

        var current = new SchemaTableName("sales", "renamed");
        var payload = org.pangrova.common.crypto.Sha256Digests.sha256Hex(head.payload());
        var binding = Optional.of(new NameBinding(name.table(), current.table(), 31, payload));
        var live = new java.util.concurrent.atomic.AtomicBoolean(true);
        var renamed = format.insert("lake", head, binding, Optional.of(snapshot), Optional.of(revision), session,
                () -> { if (!live.get()) throw new SecurityException("Name changed again"); });
        assertThrows(SecurityException.class, () -> renamed.getTableHandle(session, name));
        var selected = (LanceTableHandle) renamed.getTableHandle(session, current);
        assertEquals(id, selected.tableId());
        assertEquals(head.datasetUri(), selected.datasetUri());
        var append = (LanceOutputHandle) renamed.beginInsert(session, selected);
        assertEquals(revision, append.ordinaryBaseManifestRevision());
        assertEquals(2, append.allocation().readVersion());
        live.set(false);
        assertThrows(SecurityException.class, () -> renamed.beginInsert(session, selected));
        assertThrows(SecurityException.class, () -> format.insert("lake", head,
                Optional.of(new NameBinding("unrelated", current.table(), 31, payload)),
                Optional.of(snapshot), Optional.of(revision), session, () -> {}));
        assertThrows(SecurityException.class, () -> format.insert("lake", head,
                Optional.of(new NameBinding(name.table(), current.table(), 31, "aa".repeat(32))),
                Optional.of(snapshot), Optional.of(revision), session, () -> {}));
    }

    private static ConnectorSession session() {
        var owner = new ConnectorQueryAuthority() {
            @Override public String queryId() { return "append"; }
            @Override public boolean isClosed() { return false; }
            @Override public void requireDrained() {}
            @Override public ConnectorQueryOperation enterOperation() { return () -> {}; }
        };
        return new ConnectorSession() {
            @Override public String getUser() { return "owner"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("sales"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(owner); }
        };
    }
}
