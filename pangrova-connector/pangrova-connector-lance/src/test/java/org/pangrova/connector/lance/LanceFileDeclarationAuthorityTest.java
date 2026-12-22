package org.pangrova.connector.lance;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.schema.ColumnAlteration;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.NativeWritePreparation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.enums.FileColumnStorageMode;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;
import org.pangrova.types.primitive.DecimalType;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual official Java Lance SDK schema oracle plus PostgreSQL definition CAS; no Native publication is simulated. */
class LanceFileDeclarationAuthorityTest {
    private static final SchemaTableName TABLE = new SchemaTableName("db", "records");
    private static final Field ID = Field.nullable("id", new ArrowType.Int(32, true));
    private static final String FILE = "pangrova.file.column.";
    private static final String STORAGE = "pangrova.file.storage.";

    @TempDir Path warehouse;

    @Test
    void onlyExactFileStructOwnsManagedFileSemanticsAcrossDefinitionChanges() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    static void verify(DataSource db, Path warehouse) throws Exception {
        String catalog = "file_declaration";
        var authority = authority(db, catalog, warehouse);
        var store = new LanceCatalogStore(authority);
        var oracle = new SchemaOracle();
        var metadata = new LanceMetadata(catalog, warehouse.toString(), () -> store, Optional.of(oracle));
        var session = session(catalog);
        metadata.createSchema(session, TABLE.schema(), Map.of());
        try (var allocator = new RootAllocator();
                var scalar = Dataset.create(allocator, warehouse.resolve("scalar-oracle.lance").toString(),
                        new Schema(List.of(ID)), new WriteParams.Builder().build());
                var lookalike = Dataset.create(allocator, warehouse.resolve("other-struct-oracle.lance").toString(),
                        new Schema(List.of(ID, fileField(false))), new WriteParams.Builder().build());
                var file = Dataset.create(allocator, warehouse.resolve("file-struct-oracle.lance").toString(),
                        new Schema(List.of(ID, fileField(true))), new WriteParams.Builder().build())) {
            var initial = declaration(scalar.getSchema(), TABLE, Map.of());
            oracle.expect(scalar.getSchema());
            var original = ((LanceOutputHandle) metadata.createTable(session, initial)).table();
            int calls = oracle.calls;
            var bad = declaration(lookalike.getSchema(), new SchemaTableName("db", "bad"), managed("payload"));
            oracle.expect(lookalike.getSchema());
            assertThatThrownBy(() -> metadata.createTable(session, bad)).hasMessageContaining("canonical FILE");
            assertThat(metadata.getTableHandle(session, bad.table())).isNull();
            assertThatThrownBy(() -> metadata.addColumn(session, original, bad.typedColumns().get(1),
                    managed("payload"), null)).hasMessageContaining("canonical FILE");
            assertThat(oracle.calls).isEqualTo(calls);
            assertThat(store.load(catalog, "tenant-a", TABLE).revision()).isEqualTo(1);

            var canonical = declaration(file.getSchema(), TABLE, managed("payload"));
            var fileColumn = canonical.typedColumns().get(1);
            assertThat(fileColumn.parameterizedType()).isEqualTo(PangrovaTypeConverter.fromSqlTypeName("FILE"));
            oracle.expect(file.getSchema());
            assertThatThrownBy(() -> metadata.addColumn(session, original, fileColumn,
                    Map.of(STORAGE + "payload", "MANAGED"), null)).hasMessageContaining("canonical FILE");
            assertThatThrownBy(() -> metadata.addColumn(session, original, fileColumn,
                    Map.of(FILE + "payload", "false", STORAGE + "payload", "MANAGED"), null))
                    .hasMessageContaining("canonical FILE");
            assertThatThrownBy(() -> metadata.addColumn(session, original, fileColumn,
                    Map.of(FILE + "payload", "true", STORAGE + "payload", "UNDEFINED"), null))
                    .hasMessageContaining("canonical FILE");
            assertThat(oracle.calls).isEqualTo(calls);
            metadata.addColumn(session, original, fileColumn, managed("payload"), null);
            var added = store.load(catalog, "tenant-a", TABLE);
            assertThat(added.revision()).isEqualTo(2);
            assertThat(metadata.getTableMetadata(session, added)).isEqualTo(canonical);
            assertThat(metadata.getFileColumnDeclarations(session, added)).containsExactly(
                    new FileColumnDeclaration("payload", FileColumnStorageMode.MANAGED));
            var external = declaration(file.getSchema(), new SchemaTableName("db", "external"),
                    Map.of(FILE + "payload", "true", STORAGE + "payload", "EXTERNAL"));
            metadata.createTable(session, external);
            assertThat(metadata.getTableMetadata(session, metadata.getTableHandle(session, external.table())))
                    .isEqualTo(external);
            assertThat(metadata.getFileColumnDeclarations(session, metadata.getTableHandle(session, external.table())))
                    .containsExactly(new FileColumnDeclaration("payload", FileColumnStorageMode.EXTERNAL));
            assertThatThrownBy(() -> metadata.getTableMetadata(session, original)).hasMessageContaining("exact durable evidence");

            file.alterColumns(List.of(new ColumnAlteration.Builder("payload").rename("attachment").build()));
            oracle.expect(file.getSchema());
            metadata.renameColumn(session, added, "payload", "attachment");
            var renamed = store.load(catalog, "tenant-a", TABLE);
            assertThat(metadata.getTableMetadata(session, renamed))
                    .isEqualTo(declaration(file.getSchema(), TABLE, managed("attachment")));
            assertThat(renamed.properties()).doesNotContainKeys(FILE + "payload", STORAGE + "payload");
            assertThat(metadata.getFileColumnDeclarations(session, renamed)).containsExactly(
                    new FileColumnDeclaration("attachment", FileColumnStorageMode.MANAGED));
            file.dropColumns(List.of("attachment"));
            oracle.expect(file.getSchema());
            metadata.dropColumn(session, renamed, "attachment");
            var dropped = store.load(catalog, "tenant-a", TABLE);
            assertThat(metadata.getTableMetadata(session, dropped)).isEqualTo(initial);
            assertThat(metadata.getFileColumnDeclarations(session, dropped)).isEmpty();
            assertThat(dropped.revision()).isEqualTo(4);

            // A lookalike ordinary physical STRUCT has no FILE semantics without the marker.
            var plain = declaration(lookalike.getSchema(), new SchemaTableName("db", "ordinary"), Map.of());
            oracle.expect(lookalike.getSchema());
            metadata.createTable(session, plain);
            assertThat(metadata.getTableMetadata(session, metadata.getTableHandle(session, plain.table())))
                    .isEqualTo(plain);
            requireHistoricalPropertiesStayUnqualified(authority, store, dropped);
        }
    }

    @Test
    void changesExactScalarDecimalAndFileDeclarationsOnlyBeforePublication() throws Exception {
        var db = MigratedPostgres.create();
        String catalog = "type_evolution";
        var authority = authority(db, catalog, warehouse);
        var store = new LanceCatalogStore(authority);
        var oracle = new SchemaOracle();
        var metadata = new LanceMetadata(catalog, warehouse.toString(), () -> store, Optional.of(oracle));
        var session = session(catalog);
        metadata.createSchema(session, TABLE.schema(), Map.of());
        var originalSchema = new Schema(List.of(ID, decimalField(12, 2), fileField(true)));
        var bigId = Field.nullable("id", new ArrowType.Int(64, true));
        var idSchema = new Schema(List.of(bigId, decimalField(12, 2), fileField(true)));
        var decimalSchema = new Schema(List.of(bigId, decimalField(18, 2), fileField(true)));
        String uri = warehouse.resolve("type-evolution-oracle.lance").toString();
        // V0 has no published dataset. Independently confirm every target declaration
        // with the real SDK's schema creation, not a cast or mutable latest pointer.
        try (var allocator = new RootAllocator();
                var sdk = Dataset.create(allocator, uri, originalSchema, new WriteParams.Builder().build());
                var idOracle = Dataset.create(allocator, warehouse.resolve("big-id.lance").toString(),
                        idSchema, new WriteParams.Builder().build());
                var decimalOracle = Dataset.create(allocator, warehouse.resolve("decimal-wide.lance").toString(),
                        decimalSchema, new WriteParams.Builder().build())) {
            oracle.expect(sdk.getSchema());
            var original = ((LanceOutputHandle) metadata.createTable(session,
                    declaration(sdk.getSchema(), TABLE, managed("payload")))).table();
            var selected = metadata.bindRead(session, original);
            oracle.expect(idOracle.getSchema());
            metadata.changeColumnType(session, original, "id", PangrovaType.BIGINT);
            var widenedId = store.load(catalog, "tenant-a", TABLE);
            assertThat(widenedId.revision()).isEqualTo(2);
            assertThat(metadata.getTableMetadata(session, widenedId))
                    .isEqualTo(declaration(idOracle.getSchema(), TABLE, managed("payload")));
            assertThatThrownBy(() -> metadata.validateReadBinding(session, selected))
                    .hasMessageContaining("exact durable evidence");
            assertThatThrownBy(() -> metadata.changeColumnType(session, original, "id", PangrovaType.BIGINT))
                    .hasMessageContaining("exact durable evidence");

            oracle.expect(decimalOracle.getSchema());
            var widened = declaration(decimalOracle.getSchema(), TABLE, managed("payload"));
            int calls = oracle.calls;
            assertThatThrownBy(() -> metadata.changeColumnType(session, widenedId, "amount", PangrovaType.DECIMAL))
                    .hasMessageContaining("exact parameterized");
            assertThatThrownBy(() -> metadata.changeColumnType(session, widenedId, "missing", PangrovaType.INTEGER))
                    .hasMessageContaining("existing column");
            var mismatched = new ConnectorTableMetadata.Column("amount", PangrovaType.DECIMAL,
                    java.util.OptionalInt.empty(), PangrovaTypeConverter.toType(PangrovaType.BIGINT));
            assertThatThrownBy(() -> metadata.changeColumnType(session, widenedId, mismatched, Map.of()))
                    .hasMessageContaining("parameterized declaration");
            assertThatThrownBy(() -> metadata.changeColumnType(session, widenedId, widened.typedColumns().get(1),
                    managed("payload"))).hasMessageContaining("structural property");
            assertThat(oracle.calls).isEqualTo(calls);
            metadata.changeColumnType(session, widenedId, widened.typedColumns().get(1), Map.of());
            var widenedDecimal = store.load(catalog, "tenant-a", TABLE);
            assertThat(widenedDecimal.revision()).isEqualTo(3);
            assertThat(metadata.getTableMetadata(session, widenedDecimal)).isEqualTo(widened);
            assertThat(widenedDecimal.columns().get(1).metadata().parameterizedType()).isEqualTo(new DecimalType(18, 2));

            var fileColumn = widened.typedColumns().get(2);
            metadata.changeColumnType(session, widenedDecimal, fileColumn,
                    Map.of(FILE + "payload", "true", STORAGE + "payload", "EXTERNAL"));
            var external = store.load(catalog, "tenant-a", TABLE);
            assertThat(external.revision()).isEqualTo(4);
            assertThat(external.properties()).containsEntry(STORAGE + "payload", "EXTERNAL");
            assertThat(external.columns()).isEqualTo(widenedDecimal.columns());
            metadata.changeColumnType(session, external, fileColumn, Map.of());
            var ordinary = store.load(catalog, "tenant-a", TABLE);
            assertThat(ordinary.revision()).isEqualTo(5);
            assertThat(ordinary.properties()).doesNotContainKeys(FILE + "payload", STORAGE + "payload");
            assertThat(metadata.getTableMetadata(session, ordinary))
                    .isEqualTo(declaration(decimalOracle.getSchema(), TABLE, Map.of()));
            assertThat(metadata.beginInsert(session, ordinary)).isInstanceOf(LanceOutputHandle.class);
            assertThatThrownBy(() -> metadata.beginInsert(session, external)).hasMessageContaining("exact durable evidence");

            try (var historical = Dataset.open(allocator, uri, new ReadOptions.Builder().setVersion(1).build())) {
                assertThat(historical.getSchema().getFields()).isEqualTo(originalSchema.getFields());
                assertThat(historical.countRows()).isZero();
            }
        }
    }

    @Test
    void pinnedSdkEmptyCastVersionDoesNotProveAChangedSchema() throws Exception {
        var schema = new Schema(List.of(ID, decimalField(12, 2)));
        String uri = warehouse.resolve("sdk-cast-boundary.lance").toString();
        try (var allocator = new RootAllocator();
                var sdk = Dataset.create(allocator, uri, schema, new WriteParams.Builder().build())) {
            sdk.alterColumns(List.of(new ColumnAlteration.Builder("id").castTo(new ArrowType.Int(64, true)).build()));
            try (var versionTwo = Dataset.open(allocator, uri, new ReadOptions.Builder().setVersion(2).build())) {
                assertThat(versionTwo.getSchema().getFields()).isEqualTo(schema.getFields());
                var wider = new ArrowType.Decimal(18, 2, 128);
                versionTwo.alterColumns(List.of(new ColumnAlteration.Builder("amount").castTo(wider).build()));
            }
            try (var versionThree = Dataset.open(allocator, uri, new ReadOptions.Builder().setVersion(3).build())) {
                assertThat(versionThree.getSchema().getFields()).isEqualTo(schema.getFields());
                assertThat(versionThree.countRows()).isZero();
            }
        }
    }

    private static Field decimalField(int precision, int scale) {
        return Field.nullable("amount", new ArrowType.Decimal(precision, scale, 128));
    }

    private static void requireHistoricalPropertiesStayUnqualified(JdbcManagedSourceCatalog authority,
            LanceCatalogStore store, LanceTableHandle valid) throws Exception {
        // Only seed an old-format, incomplete semantic declaration in the isolated catalog fixture.
        // The physical schema fence and ordered types still describe the actual scalar SDK schema.
        var old = LanceCatalogStore.state(valid);
        var json = (ObjectNode) LanceOutputHandleCodec.MAPPER.readTree(old.payload());
        json.put("revision", old.revision() + 1);
        var properties = (ObjectNode) json.get("properties");
        properties.put(FILE + "id", "true");
        properties.put(STORAGE + "id", "MANAGED");
        var next = new SourceTableState(old.key(), old.tableId(), old.datasetUri(), old.generation(),
                old.revision() + 1, 0, 0, old.schemaSha256(), LanceOutputHandleCodec.MAPPER.writeValueAsBytes(json));
        authority.replaceUnpublishedDefinition(old, next);
        assertThatThrownBy(() -> store.load(valid.catalog(), valid.tenantId(), valid.table()))
                .hasStackTraceContaining("canonical FILE");
        assertThat(authority.load(old.key()).orElseThrow().payload()).containsExactly(next.payload());
    }

    private static Field fileField(boolean exact) {
        return new Field("payload", FieldType.nullable(ArrowType.Struct.INSTANCE), List.of(
                Field.nullable("uri", new ArrowType.Utf8()),
                Field.nullable("mime_type", new ArrowType.Utf8()),
                Field.nullable("size", new ArrowType.Int(exact ? 64 : 32, true)),
                Field.nullable("checksum", new ArrowType.Utf8()),
                Field.nullable("created_at", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null))));
    }

    private static Map<String, String> managed(String name) {
        return Map.of(FILE + name, "true", STORAGE + name, "MANAGED");
    }

    private static ConnectorTableMetadata declaration(Schema schema, SchemaTableName table, Map<String, String> props) {
        var actual = LanceFixtureSchema.metadata(table, schema.serializeAsMessage());
        return new ConnectorTableMetadata(table, actual.columns(), actual.typedColumns(), props);
    }

    private static ConnectorSession session(String catalog) {
        return new ConnectorSession() {
            @Override public String getUser() { return "fixture"; }
            @Override public Optional<String> getCatalog() { return Optional.of(catalog); }
            @Override public Optional<String> getSchema() { return Optional.of(TABLE.schema()); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant-a"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
    }

    private static JdbcManagedSourceCatalog authority(DataSource source, String catalog, Path warehouse) throws Exception {
        var deployment = new SourceCatalogDeployment(catalog, UUID.randomUUID().toString(), 1);
        try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                VALUES (?,'CONNECTOR','lance','ACTIVE',?::jsonb,?,1)
                """)) {
            statement.setString(1, catalog);
            statement.setString(2, LanceOutputHandleCodec.MAPPER.writeValueAsString(Map.of("warehouse", warehouse.toString())));
            statement.setString(3, deployment.incarnation());
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
        return new JdbcManagedSourceCatalog(source, deployment, ignored -> { throw new AssertionError(); },
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection c, String principal, Set<String> names) {
                        throw new AssertionError();
                    }
                    @Override public void requireCurrent(Connection c, String principal, List<ModelSnapshot> expected) {
                        throw new AssertionError();
                    }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
    }

    /** Test-only opaque catalog fence from the SDK's actual schema. Never substitutes for Native publication proof. */
    private static final class SchemaOracle implements NativeDatasetControlPlane {
        private Schema observed;
        private int calls;

        void expect(Schema schema) { observed = schema; }

        @Override
        public byte[] schemaFingerprint(ConnectorSession session, List<ConnectorTableMetadata.Column> columns) {
            calls++;
            var expected = declaration(observed, TABLE, Map.of()).typedColumns();
            assertThat(columns).containsExactlyElementsOf(expected);
            return Sha256Digests.sha256().digest(observed.serializeAsMessage());
        }

        @Override public NativeDatasetScanPage scanPartitions(ConnectorSession session, AcceptedSourceSnapshot snapshot,
                OptionalLong afterPartitionId, int pageSize,
                org.pangrova.connector.api.metadata.SplitPlanningBudget budget) { throw new AssertionError(); }

        @Override public void cleanupSourceObjects(ConnectorSession session, SourcePublicationReservation reservation) {
            throw new AssertionError();
        }

        @Override public NativeWritePreparation prepareWrite(ConnectorSession session, ConnectorOutputTableHandle output,
                List<byte[]> fragments, DistributedWriteCommitContext context, SourcePublicationReservation reservation) {
            throw new AssertionError();
        }
    }
}
