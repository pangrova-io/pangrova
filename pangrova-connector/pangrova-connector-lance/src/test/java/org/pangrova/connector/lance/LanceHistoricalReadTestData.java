package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.schema.ColumnAlteration;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetInputSchema;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.FieldEvidence;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual independent SDK historical source data and PostgreSQL metadata setup; no test class coupling. */
final class LanceHistoricalReadTestData {
    static final String CATALOG = "lance_schema";
    static final String TENANT = "tenant-a";
    static final SchemaTableName TABLE = new SchemaTableName("db", "records");
    static final String EXECUTION = "rename-column";
    static final Duration LEASE = Duration.ofMinutes(2);

    private final Path warehouse;

    LanceHistoricalReadTestData(Path warehouse) {
        this.warehouse = Objects.requireNonNull(warehouse);
    }

    /** Reuses the genuine historical SDK fixture without duplicating the retention test suite. */
    static RetainedSourceFixture openRetentionFixture(DataSource source, Path warehouse) throws Exception {
        Files.createDirectories(warehouse);
        var data = new LanceHistoricalReadTestData(warehouse);
        var pair = data.sdkPair();
        var deployment = data.installHistoricalFixture(source, List.of(pair.before(), pair.after()));
        var catalog = authority(source, deployment).catalog();
        return new RetainedSourceFixture(deployment, catalog, catalog.snapshot(pair.before().state()),
                catalog.snapshot(pair.after().state()));
    }

    static void installPendingRetentionFixture(DataSource source, RetainedSourceFixture fixture) throws Exception {
        installLegacyPendingFixture(source, fixture.deployment(), fixture.later().table());
    }

    record RetainedSourceFixture(SourceCatalogDeployment deployment, JdbcManagedSourceCatalog catalog,
            SourceSnapshot first, SourceSnapshot later) { }

    static List<Observed> fileHistory(Path uri) throws Exception {
        String tableId = UUID.randomUUID().toString();
        try (var allocator = new RootAllocator(64L * 1024 * 1024);
                var sdk = createFileSdkDataset(allocator, uri)) {
            assertThat(sdk.version()).isEqualTo(1);
            var initial = manifests(uri);
            var before = observe(sdk, uri, tableId, initial.get(0), managedFile("payload"));
            assertThat(fileDigests(sdk, uri)).isNotEmpty();
            sdk.alterColumns(List.of(new ColumnAlteration.Builder("payload").rename("attachment").build()));
            var next = manifests(uri).stream().filter(path -> !initial.contains(path)).findFirst().orElseThrow();
            try (var selected = Dataset.open(allocator, uri.toString(), new ReadOptions.Builder().setVersion(2).build())) {
                return List.of(before, observe(selected, uri, tableId, next, managedFile("attachment")));
            }
        }
    }

    private static Map<String, String> managedFile(String name) {
        return Map.of(FileColumnDeclaration.COLUMN_PREFIX + name, "true",
                FileColumnDeclaration.STORAGE_PREFIX + name, "MANAGED");
    }

    static byte[] catalogFixtureWire(SourceCatalogDeployment deployment) {
        return org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName(deployment.catalog()).setConnectorProvider("lance")
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConfigurationFingerprint(org.pangrova.protocol.v2.Checksum.newBuilder()
                        .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(digest("fixture".getBytes(StandardCharsets.UTF_8)))))
                .build().toByteArray();
    }

    static NativeDatasetScanPage sdkPage(RootAllocator allocator, AcceptedSourceSnapshot reference,
            byte[] catalog, OptionalLong after, int limit) {
        try (var sdk = Dataset.open(allocator, reference.datasetUri(),
                new ReadOptions.Builder().setVersion(Math.toIntExact(reference.version())).build())) {
            byte[] manifest = Files.readAllBytes(Path.of(reference.datasetUri()).resolve(reference.manifestRelativePath()));
            assertThat(digest(manifest)).containsExactly(reference.manifestSha256());
            var schema = digest(sdk.getSchema().serializeAsMessage());
            assertThat(schema).containsExactly(reference.schemaSha256());
            assertThat(sdk.version()).isEqualTo(reference.version());
            var fragments = sdk.getFragments().stream()
                    .sorted(java.util.Comparator.comparingInt(com.lancedb.lance.Fragment::getId)).toList();
            var remaining = fragments.stream().filter(fragment -> fragment.getId() > after.orElse(-1)).toList();
            var partitions = remaining.stream().limit(limit).map(fragment -> new NativeDatasetScanPage.Partition(
                    fragment.getId(), fragment.metadata().getPhysicalRows())).toList();
            var next = remaining.size() > partitions.size()
                    ? OptionalLong.of(partitions.get(partitions.size() - 1).id()) : OptionalLong.empty();
            return new NativeDatasetScanPage(sdk.version(), digest(manifest), schema, catalog, fragments.size(),
                    partitions, next);
        } catch (Exception failure) {
            throw new IllegalStateException("Actual SDK historical read failed", failure);
        }
    }

    SdkPair sdkPair() throws Exception {
        return sdkPair(false);
    }

    SdkPair sdkPair(boolean multipleFragments) throws Exception {
        var uri = warehouse.resolve("real-sdk.lance");
        var tableId = UUID.randomUUID().toString();
        try (var allocator = new RootAllocator(64L * 1024 * 1024);
                var sdk = createSdkDataset(allocator, uri, multipleFragments)) {
            assertThat(sdk.version()).isEqualTo(1);
            var initialManifests = manifests(uri);
            assertThat(initialManifests).hasSize(1);
            var before = observe(sdk, uri, tableId, initialManifests.get(0));
            var beforeFields = fieldEvidence(sdk);
            var beforeField = sdk.getLanceSchema().fields().get(1);
            assertThat(beforeField.getName()).isEqualTo("label");
            var files = fileDigests(sdk, uri);
            assertThat(files).isNotEmpty();
            sdk.alterColumns(List.of(new ColumnAlteration.Builder("label").rename("title").build()));
            assertThat(sdk.version()).isEqualTo(2);
            var afterManifest = manifests(uri).stream().filter(path -> !initialManifests.contains(path))
                    .findFirst().orElseThrow();
            try (var reopened = Dataset.open(allocator, uri.toString(), new ReadOptions.Builder().setVersion(2).build());
                    var historical = Dataset.open(allocator, uri.toString(), new ReadOptions.Builder().setVersion(1).build())) {
                var after = observe(reopened, uri, tableId, afterManifest);
                var renamed = reopened.getLanceSchema().fields().get(1);
                assertThat(renamed.getName()).isEqualTo("title");
                assertThat(renamed.getId()).isEqualTo(beforeField.getId());
                assertThat(renamed.getParentId()).isEqualTo(beforeField.getParentId());
                assertThat(renamed.getType()).isEqualTo(beforeField.getType());
                assertThat(fileDigests(reopened, uri)).isEqualTo(files);
                assertThat(reopened.getFragments().stream().map(fragment -> fragment.metadata()).toList())
                        .isEqualTo(historical.getFragments().stream().map(fragment -> fragment.metadata()).toList());
                assertThat(historical.getLanceSchema().fields().get(1).getName()).isEqualTo("label");
                assertThat(historical.countRows()).isEqualTo(3);
                assertThat(reopened.countRows()).isEqualTo(3);
                assertRows(historical, "label");
                assertRows(reopened, "title");
                assertThat(after.state().schemaSha256()).isNotEqualTo(before.state().schemaSha256());
                var rename = new SourceSchemaEvolutionIntent.RenameColumn(beforeField.getId(), "label", "title");
                LanceSchemaEvolutionCandidateProof.requireRenameLineage(rename, beforeFields, fieldEvidence(reopened));
                assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireRenameLineage(
                        new SourceSchemaEvolutionIntent.RenameColumn(beforeField.getId(), "label", "other"),
                        beforeFields, fieldEvidence(reopened))).hasMessageContaining("retained field");
                return new SdkPair(before, after, rename);
            }
        }
    }

    /** Actual Java SDK oracle for normal logical addition, not a pinned Native field allocation proof. */
    NullablePair sdkNullablePair() throws Exception {
        var uri = warehouse.resolve("nullable-sdk.lance");
        var tableId = UUID.randomUUID().toString();
        try (var allocator = new RootAllocator(64L * 1024 * 1024);
                var sdk = createSdkDataset(allocator, uri, false)) {
            var initial = manifests(uri);
            var before = observe(sdk, uri, tableId, initial.get(0));
            var base = sdk.getSchema();
            int lastId = sdk.getLanceSchema().fields().stream().mapToInt(field -> field.getId()).max().orElseThrow();
            sdk.addColumns(List.of(Field.nullable("quality", new ArrowType.Int(64, true))));
            var next = manifests(uri).stream().filter(path -> !initial.contains(path)).findFirst().orElseThrow();
            try (var latest = Dataset.open(allocator, uri.toString(), new ReadOptions.Builder().setVersion(2).build());
                    var historical = Dataset.open(allocator, uri.toString(), new ReadOptions.Builder().setVersion(1).build())) {
                var after = observe(latest, uri, tableId, next);
                var target = latest.getSchema();
                var added = latest.getLanceSchema().fields().get(2);
                assertThat(added.getName()).isEqualTo("quality");
                assertThat(added.getId()).isGreaterThan(lastId);
                assertThat(historical.getSchema()).isEqualTo(base);
                assertThat(latest.countRows()).isEqualTo(3);
                assertRows(historical, "label");
                assertRows(latest, "label");
                try (var rows = latest.take(List.of(0L, 1L, 2L), List.of("quality"))) {
                    assertThat(rows.loadNextBatch()).isTrue();
                    var root = rows.getVectorSchemaRoot();
                    assertThat(root.getRowCount()).isEqualTo(3);
                    assertThat(((BigIntVector) root.getVector("quality")).getNullCount()).isEqualTo(3);
                    assertThat(rows.loadNextBatch()).isFalse();
                }
                // A real SDK schema stream is the logical oracle; we do not assert its digest is the Native fence.
                return new NullablePair(before, after, added.getId(), schemaObservation(base), schemaObservation(target));
            }
        }
    }

    private static NativeDatasetInputSchema schemaObservation(Schema schema) {
        var message = schema.serializeAsMessage();
        byte[] stream = java.util.Arrays.copyOf(message, message.length + 8);
        java.util.Arrays.fill(stream, message.length, message.length + 4, (byte) 0xff);
        return new NativeDatasetInputSchema(digest(message), stream);
    }

    /** Actual SDK scalar field type/nullability/metadata observations, not a production Native semantic codec. */
    private static List<FieldEvidence> fieldEvidence(Dataset sdk) {
        return sdk.getLanceSchema().fields().stream().map(field -> {
            assertThat(field.getChildren()).isEmpty();
            var independent = new Field("field", field.asArrowField().getFieldType(), List.of());
            return new FieldEvidence(field.getId(), field.getParentId(), field.getName(),
                    hex(digest(new Schema(List.of(independent)).serializeAsMessage())));
        }).toList();
    }

    static void assertRows(Dataset sdk, String column) throws Exception {
        try (var rows = sdk.take(List.of(0L, 1L, 2L), List.of("id", column))) {
            assertThat(rows.loadNextBatch()).isTrue();
            var root = rows.getVectorSchemaRoot();
            assertThat(root.getRowCount()).isEqualTo(3);
            for (int i = 0; i < 3; i++) {
                assertThat(((IntVector) root.getVector("id")).get(i)).isEqualTo(i + 1);
                assertThat(((VarCharVector) root.getVector(column)).getObject(i).toString()).isEqualTo("record-" + i);
            }
            assertThat(rows.loadNextBatch()).isFalse();
        }
    }

    private static Dataset createSdkDataset(RootAllocator allocator, Path uri, boolean multipleFragments)
            throws Exception {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true)),
                Field.nullable("label", new ArrowType.Utf8())));
        var buffer = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, buffer)) {
            root.allocateNew();
            for (int i = 0; i < 3; i++) {
                ((IntVector) root.getVector("id")).setSafe(i, i + 1);
                ((VarCharVector) root.getVector("label")).setSafe(i,
                        ("record-" + i).getBytes(StandardCharsets.UTF_8));
            }
            root.setRowCount(3);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        try (var reader = new ArrowStreamReader(new ByteArrayInputStream(buffer.toByteArray()), allocator);
                var stream = ArrowArrayStream.allocateNew(allocator)) {
            Data.exportArrayStream(allocator, reader, stream);
            var params = new WriteParams.Builder().withDataStorageVersion(WriteParams.LanceFileVersion.V2_0);
            if (multipleFragments) params.withMaxRowsPerFile(1).withMaxRowsPerGroup(1);
            return Dataset.create(allocator, stream, uri.toString(), params.build());
        }
    }

    private static Dataset createFileSdkDataset(RootAllocator allocator, Path uri) throws Exception {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true)),
                fileField("payload"), fileField("ordinary")));
        var buffer = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, buffer)) {
            root.allocateNew();
            ((IntVector) root.getVector("id")).setSafe(0, 1);
            ((StructVector) root.getVector("payload")).setNull(0);
            ((StructVector) root.getVector("ordinary")).setNull(0);
            root.setRowCount(1);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        try (var reader = new ArrowStreamReader(new ByteArrayInputStream(buffer.toByteArray()), allocator);
                var stream = ArrowArrayStream.allocateNew(allocator)) {
            Data.exportArrayStream(allocator, reader, stream);
            return Dataset.create(allocator, stream, uri.toString(), new WriteParams.Builder()
                    .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0).build());
        }
    }

    private static Field fileField(String name) {
        return new Field(name, FieldType.nullable(ArrowType.Struct.INSTANCE), List.of(
                Field.nullable("uri", new ArrowType.Utf8()),
                Field.nullable("mime_type", new ArrowType.Utf8()),
                Field.nullable("size", new ArrowType.Int(64, true)),
                Field.nullable("checksum", new ArrowType.Utf8()),
                Field.nullable("created_at", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null))));
    }

    private static Observed observe(Dataset sdk, Path uri, String tableId, Path manifest) throws Exception {
        return observe(sdk, uri, tableId, manifest, Map.of());
    }

    private static Observed observe(Dataset sdk, Path uri, String tableId, Path manifest,
            Map<String, String> properties) throws Exception {
        var ipc = sdk.getSchema().serializeAsMessage();
        var declaration = LanceFixtureSchema.metadata(TABLE, ipc);
        // The fixture is an independent actual SDK schema oracle, not the Native V1 fingerprint implementation.
        var handle = new LanceTableHandle(CATALOG, TENANT, TABLE, tableId, uri.toString(),
                declaration.typedColumns().stream().map(LanceColumn::from).toList(),
                properties, digest(ipc), sdk.version(), sdk.version() + 1, sdk.countRows());
        byte[] bytes = Files.readAllBytes(manifest);
        assertThat(bytes).isNotEmpty();
        return new Observed(LanceCatalogStore.state(handle), bytes);
    }

    private static List<Path> manifests(Path uri) throws Exception {
        try (var paths = Files.list(uri.resolve("_versions"))) {
            return paths.filter(path -> path.getFileName().toString().endsWith(".manifest")).sorted().toList();
        }
    }

    private static Map<String, String> fileDigests(Dataset sdk, Path uri) throws Exception {
        var result = new HashMap<String, String>();
        for (var fragment : sdk.getFragments()) {
            for (var file : fragment.metadata().getFiles()) {
                var path = uri.resolve("data").resolve(file.getPath());
                result.put(file.getPath(), hex(digest(Files.readAllBytes(path))));
            }
        }
        return Map.copyOf(result);
    }

    SourceCatalogDeployment installHistoricalFixture(DataSource source, List<Observed> history) throws Exception {
        var deployment = new SourceCatalogDeployment(CATALOG, UUID.randomUUID().toString(), 1);
        var head = history.get(history.size() - 1).state();
        try (var connection = source.getConnection()) {
            try (var statement = connection.prepareStatement("""
                    INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                    VALUES (?,'CONNECTOR','lance','ACTIVE',?::jsonb,?,1)
                    """)) {
                statement.setString(1, CATALOG);
                statement.setString(2, LanceOutputHandleCodec.MAPPER.writeValueAsString(
                        Map.of("warehouse", warehouse.toString())));
                statement.setString(3, deployment.incarnation());
                statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement("INSERT INTO managed_source_schemas VALUES (?,?,?,?)")) {
                statement.setString(1, CATALOG);
                statement.setString(2, deployment.incarnation());
                statement.setString(3, TENANT);
                statement.setString(4, TABLE.schema());
                statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement("""
                    INSERT INTO managed_source_heads VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """)) {
                statement.setString(1, CATALOG);
                statement.setString(2, deployment.incarnation());
                statement.setString(3, TENANT);
                statement.setString(4, TABLE.schema());
                statement.setString(5, TABLE.table());
                statement.setString(6, head.tableId());
                statement.setString(7, head.datasetUri());
                statement.setLong(8, head.generation());
                statement.setLong(9, head.revision());
                statement.setLong(10, head.version());
                statement.setLong(11, head.rows());
                statement.setBytes(12, head.schemaSha256());
                statement.setBytes(13, head.payload());
                statement.executeUpdate();
            }
            for (var observation : history) {
                insertHistoricalSnapshot(connection, deployment, observation);
            }
        }
        return deployment;
    }

    private static void insertHistoricalSnapshot(Connection connection,
            SourceCatalogDeployment deployment, Observed observation) throws Exception {
        var state = observation.state();
        String fingerprint = hex(digest((state.tableId() + ":" + state.version()).getBytes(StandardCharsets.UTF_8)));
        String relative = "_pangrova/prepared/" + fingerprint + ".manifest";
        var path = Path.of(state.datasetUri()).resolve(relative);
        Files.createDirectories(path.getParent());
        Files.write(path, observation.manifest(), java.nio.file.StandardOpenOption.CREATE_NEW);
        // Real historical SDK manifest bytes, imported solely into the migration/read test fixture.
        // Do not create a new accepted target via the V189 intent or simulate a Native response.
        try (var statement = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,manifest_sha256,
                    manifest_size,naming_scheme,row_count,payload,intent_owner_id,intent_owner_incarnation,intent_owner_token)
                VALUES (?,?,?, ?,1,?,?,?,?,?, ?,?,?,'ACCEPTED',?,?,?,?,?,'V2',?,?,'historical','fixture',1)
                """)) {
            int parameter = 1;
            statement.setString(parameter++, fingerprint);
            statement.setString(parameter++, "historical-" + state.version());
            statement.setString(parameter++, CATALOG);
            statement.setString(parameter++, deployment.incarnation());
            statement.setString(parameter++, TENANT);
            statement.setString(parameter++, TABLE.schema());
            statement.setString(parameter++, TABLE.table());
            statement.setString(parameter++, state.tableId());
            statement.setString(parameter++, state.datasetUri());
            statement.setLong(parameter++, state.generation());
            statement.setLong(parameter++, state.revision() - 1);
            statement.setLong(parameter++, state.version() - 1);
            statement.setString(parameter++, relative);
            statement.setLong(parameter++, state.version());
            statement.setBytes(parameter++, state.schemaSha256());
            statement.setBytes(parameter++, digest(observation.manifest()));
            statement.setLong(parameter++, observation.manifest().length);
            statement.setLong(parameter++, state.rows());
            statement.setBytes(parameter, state.payload());
            statement.executeUpdate();
        }
    }

    static void installLegacyPendingFixture(DataSource source, SourceCatalogDeployment deployment,
            SourceTableState base) throws Exception {
        // A pre-upgrade unknown candidate row only: no producer call, manifest, acceptance or object deletion.
        String fingerprint = hex(digest("legacy-pending".getBytes(StandardCharsets.UTF_8)));
        try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,
                    intent_owner_id,intent_owner_incarnation,intent_owner_token)
                VALUES (?,'legacy-pending',?,?,1,?,?,?,?,?,?,?,?,'PREPARING',?,?,?,'historical','fixture',1)
                """)) {
            int parameter = 1;
            statement.setString(parameter++, fingerprint);
            statement.setString(parameter++, CATALOG);
            statement.setString(parameter++, deployment.incarnation());
            statement.setString(parameter++, TENANT);
            statement.setString(parameter++, TABLE.schema());
            statement.setString(parameter++, TABLE.table());
            statement.setString(parameter++, base.tableId());
            statement.setString(parameter++, base.datasetUri());
            statement.setLong(parameter++, base.generation());
            statement.setLong(parameter++, base.revision());
            statement.setLong(parameter++, base.version());
            statement.setString(parameter++, "_pangrova/prepared/" + fingerprint + ".manifest");
            statement.setLong(parameter++, base.version() + 1);
            statement.setBytes(parameter, base.schemaSha256());
            statement.executeUpdate();
        }
    }

    static Authority authority(DataSource source, SourceCatalogDeployment deployment) {
        var anchors = new JdbcExecutionAnchorStore(source);
        var owner = new AtomicReference<>(anchors.tryAcquire(EXECUTION, "coordinator", "process-1", LEASE).orElseThrow());
        var catalog = new JdbcManagedSourceCatalog(source, deployment, ignored -> owner.get(),
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection c, String principal, Set<String> names) {
                        throw new AssertionError();
                    }
                    @Override public void requireCurrent(Connection c, String principal, List<ModelSnapshot> expected) {
                        throw new AssertionError();
                    }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
        return new Authority(catalog, anchors, owner);
    }

    static ConnectorSession session() {
        return new ConnectorSession() {
            @Override public String getUser() { return "fixture"; }
            @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
            @Override public Optional<String> getSchema() { return Optional.of(TABLE.schema()); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", TENANT); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
    }

    static byte[] digest(byte[] bytes) { return Sha256Digests.sha256().digest(bytes); }
    static String hex(byte[] bytes) { return HexFormat.of().formatHex(bytes); }

    record Observed(SourceTableState state, byte[] manifest) {
        Observed { manifest = manifest.clone(); }
        @Override public byte[] manifest() { return manifest.clone(); }
    }

    record SdkPair(Observed before, Observed after, SourceSchemaEvolutionIntent.RenameColumn rename) { }

    record NullablePair(Observed before, Observed after, int fieldId,
            NativeDatasetInputSchema base, NativeDatasetInputSchema target) { }

    record Authority(JdbcManagedSourceCatalog catalog, JdbcExecutionAnchorStore anchors,
            AtomicReference<ExecutionAnchor> owner) { }
}
