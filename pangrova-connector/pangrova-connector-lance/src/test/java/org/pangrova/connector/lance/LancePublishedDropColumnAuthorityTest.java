package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.ipc.ScanOptions;
import com.lancedb.lance.schema.ColumnAlteration;
import com.lancedb.lance.schema.SqlExpressions;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.FieldEvidence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Official local SDK and real database: an intent is not a provider receipt or accepted candidate. */
class LancePublishedDropColumnAuthorityTest {
    private static final String RENAME_EXECUTION = "rename-column";
    private static final String DROP_EXECUTION = "drop-column";
    private static final Duration LEASE = Duration.ofMinutes(2);

    @TempDir Path warehouse;

    @Test
    void upgradePreservesOriginalRenameAndRecoversExactDropIntentWithoutPublication() throws Exception {
        var source = SharedPostgres.isolatedDataSource();
        var previous = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("205").load();
        assertThat(previous.migrate().migrationsExecuted).isEqualTo(191);
        var fixture = LanceHistoricalReadTestData.openRetentionFixture(source,
                warehouse.resolve("history"));
        var store = new LanceCatalogStore(fixture.catalog());
        var base = fixture.later();
        var selected = store.loadSnapshot(store.load(fixture.deployment().catalog(), base.table().key().tenant(),
                base.table().key().table()));
        var uri = Path.of(base.table().datasetUri());
        var renamePath = warehouse.resolve("rename.lance");
        var dropPath = warehouse.resolve("drop.lance");
        copyDataset(uri, renamePath);
        copyDataset(uri, dropPath);

        SourceSchemaEvolutionIntent rename;
        SourceSchemaEvolutionIntent drop;
        try (var allocator = new RootAllocator(64L * 1024 * 1024);
                var renamed = Dataset.open(renamePath.toString(), allocator);
                var dropped = Dataset.open(dropPath.toString(), allocator)) {
            var sourceFields = fieldEvidence(dropped);
            var title = sourceFields.stream().filter(value -> value.name().equals("title")).findFirst().orElseThrow();
            var renameChange = new SourceSchemaEvolutionIntent.RenameColumn(title.id(), "title", "caption");
            var dropChange = new SourceSchemaEvolutionIntent.DropColumn(title.id(), "title");
            var originalFiles = files(dropped, dropPath);
            renamed.alterColumns(List.of(new ColumnAlteration.Builder("title").rename("caption").build()));
            dropped.dropColumns(List.of("title"));
            assertThat(renamed.version()).isEqualTo(base.table().version() + 1);
            assertThat(dropped.version()).isEqualTo(base.table().version() + 1);
            LanceSchemaEvolutionCandidateProof.requireRenameLineage(renameChange, sourceFields, fieldEvidence(renamed));
            LanceSchemaEvolutionCandidateProof.requireDropLineage(dropChange, sourceFields, fieldEvidence(dropped));
            assertThat(files(dropped, dropPath)).isEqualTo(originalFiles);
            assertThat(dropped.countRows()).isEqualTo(base.table().rows());
            try (var historical = Dataset.open(allocator, dropPath.toString(),
                    new ReadOptions.Builder().setVersion(Math.toIntExact(base.table().version())).build())) {
                assertThat(fieldEvidence(historical)).isEqualTo(sourceFields);
                assertThat(files(historical, dropPath)).isEqualTo(originalFiles);
            }
            rename = LanceSchemaEvolutionPlan.renameIntent(RENAME_EXECUTION, selected, renameChange,
                    digest(renamed.getSchema().serializeAsMessage()));
            drop = LanceSchemaEvolutionPlan.dropIntent(DROP_EXECUTION, selected, dropChange,
                    digest(dropped.getSchema().serializeAsMessage()));
        }

        recordHistoricalRename(source, rename);
        var originalRename = storedIntent(source, RENAME_EXECUTION, true);
        assertThat(originalRename).contains("RENAME_COLUMN", "caption");
        var upgraded = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("206").load();
        assertThat(upgraded.migrate().migrationsExecuted).isEqualTo(1);
        assertThat(upgraded.migrate().migrationsExecuted).isZero();
        assertThat(storedIntent(source, RENAME_EXECUTION, true)).isEqualTo(originalRename);
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        assertThat(storedIntent(source, RENAME_EXECUTION)).isEqualTo(originalRename);
        fixture.catalog().recordSchemaEvolutionIntent(rename);
        assertThat(storedIntent(source, RENAME_EXECUTION)).isEqualTo(originalRename);

        var anchors = new JdbcExecutionAnchorStore(source);
        var originalOwner = anchors.tryAcquire(DROP_EXECUTION, "coordinator", "drop-1", LEASE).orElseThrow();
        var owner = new AtomicReference<>(originalOwner);
        var catalog = dropAuthority(source, fixture, owner);
        catalog.recordSchemaEvolutionIntent(drop);
        catalog.recordSchemaEvolutionIntent(drop);
        var originalDrop = storedIntent(source, DROP_EXECUTION);
        assertThat(originalDrop).contains("DROP_COLUMN", "\"target_name\": null");
        assertThat(anchors.yield(originalOwner)).isTrue();
        owner.set(anchors.tryAcquire(DROP_EXECUTION, "coordinator", "drop-2", LEASE).orElseThrow());
        assertThat(owner.get().fencingToken()).isGreaterThan(originalOwner.fencingToken());
        catalog.recordSchemaEvolutionIntent(drop);
        assertThat(storedIntent(source, DROP_EXECUTION)).isEqualTo(originalDrop);
        assertThatThrownBy(() -> catalog.recordSchemaEvolutionIntent(new SourceSchemaEvolutionIntent(
                DROP_EXECUTION, drop.base(), rename.target(), rename.change()))).hasMessageContaining("replay differs");
        owner.set(originalOwner);
        assertThatThrownBy(() -> catalog.recordSchemaEvolutionIntent(drop)).isInstanceOf(RuntimeException.class);
        assertThat(catalog.load(base.table().key()).orElseThrow().version()).isEqualTo(base.table().version());
        assertThat(catalog.snapshot(base.table()).reference().manifestSha256())
                .containsExactly(base.reference().manifestSha256());
        assertThat(catalog.acceptedExactClosure(base.reference())).isEmpty();
        assertThatThrownBy(() -> catalog.snapshot(drop.target())).hasMessageContaining("not visible");
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery(
                        "SELECT count(*) FROM managed_source_publications WHERE state='ACCEPTED'")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(2);
        }
    }

    @Test
    void schemaDropMigrationFreshAndReplay() throws Exception {
        var source = SharedPostgres.isolatedDataSource();
        var flyway = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("206").load();
        assertThat(flyway.migrate().migrationsExecuted).isEqualTo(192);
        assertThat(flyway.migrate().migrationsExecuted).isZero();
    }

    @Test
    void officialStableRowIdsAndPhysicalMembershipDistinguishCoLocatedAndSeparateCarrierDrop() throws Exception {
        var uri = warehouse.resolve("stable.lance");
        try (var allocator = new RootAllocator(128L * 1024 * 1024);
                var sdk = createStableRows(allocator, uri)) {
            var fields = fieldEvidence(sdk);
            var original = files(sdk, uri);
            var rows = stableRows(sdk);
            assertThat(original).hasSize(3);
            assertThat(rows).hasSize(5);
            var score = fields.stream().filter(value -> value.name().equals("score")).findFirst().orElseThrow();
            sdk.dropColumns(List.of("score"));
            LanceSchemaEvolutionCandidateProof.requireDropLineage(
                    new SourceSchemaEvolutionIntent.DropColumn(score.id(), score.name()), fields, fieldEvidence(sdk));
            assertThat(files(sdk, uri)).isEqualTo(original);
            assertThat(stableRows(sdk)).isEqualTo(rows);
            try (var historical = Dataset.open(allocator, uri.toString(),
                    new ReadOptions.Builder().setVersion(1).build())) {
                assertThat(fieldEvidence(historical)).isEqualTo(fields);
                assertThat(files(historical, uri)).isEqualTo(original);
                assertThat(stableRows(historical)).isEqualTo(rows);
            }
            sdk.addColumns(new SqlExpressions.Builder().withExpression("feature", "id*2").build(), Optional.empty());
            var extended = files(sdk, uri);
            assertThat(extended).hasSize(6);
            var extendedFields = fieldEvidence(sdk);
            sdk.dropColumns(List.of("feature"));
            assertThat(stableRows(sdk)).isEqualTo(rows);
            // The official SDK can remove a separate carrier from its new manifest. The exact membership
            // gate in the private cohort rejects this shape even though its remaining field tree is valid.
            assertThat(files(sdk, uri)).isEqualTo(original).isNotEqualTo(extended);
            var feature = extendedFields.stream().filter(value -> value.name().equals("feature"))
                    .findFirst().orElseThrow();
            LanceSchemaEvolutionCandidateProof.requireDropLineage(
                    new SourceSchemaEvolutionIntent.DropColumn(feature.id(), feature.name()),
                    extendedFields, fieldEvidence(sdk));
            try (var historical = Dataset.open(allocator, uri.toString(),
                    new ReadOptions.Builder().setVersion(3).build())) {
                assertThat(files(historical, uri)).isEqualTo(extended);
                assertThat(stableRows(historical)).isEqualTo(rows);
            }
        }
    }

    private static Dataset createStableRows(RootAllocator allocator, Path uri) throws Exception {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(64, true)),
                Field.nullable("score", new ArrowType.Int(64, true))));
        var buffer = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, buffer)) {
            root.allocateNew();
            for (int row = 0; row < 5; row++) {
                ((BigIntVector) root.getVector("id")).setSafe(row, row + 1);
                ((BigIntVector) root.getVector("score")).setSafe(row, 10L * row);
            }
            root.setRowCount(5);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        try (var reader = new ArrowStreamReader(new ByteArrayInputStream(buffer.toByteArray()), allocator);
                var stream = ArrowArrayStream.allocateNew(allocator)) {
            Data.exportArrayStream(allocator, reader, stream);
            return Dataset.create(allocator, stream, uri.toString(), new WriteParams.Builder()
                    .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0)
                    .withEnableStableRowIds(true).withMaxRowsPerFile(2).build());
        }
    }

    private static Map<Long, Long> stableRows(Dataset sdk) throws Exception {
        var result = new TreeMap<Long, Long>();
        var options = new ScanOptions.Builder().columns(List.of("id")).withRowId(true).batchSize(2).build();
        try (var scan = sdk.newScan(options);
                var rows = scan.scanBatches()) {
            while (rows.loadNextBatch()) {
                var root = rows.getVectorSchemaRoot();
                for (int row = 0; row < root.getRowCount(); row++) {
                    long key = ((BigIntVector) root.getVector("id")).get(row);
                    long stable = ((UInt8Vector) root.getVector("_rowid")).get(row);
                    assertThat(result.put(key, stable)).isNull();
                }
            }
        }
        return Map.copyOf(result);
    }

    private static JdbcManagedSourceCatalog dropAuthority(DataSource source,
            LanceHistoricalReadTestData.RetainedSourceFixture fixture,
            AtomicReference<ExecutionAnchor> owner) {
        return new JdbcManagedSourceCatalog(source, fixture.deployment(), ignored -> owner.get(),
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection c, String principal, Set<String> names) {
                        throw new AssertionError();
                    }
                    @Override public void requireCurrent(Connection c, String principal, List<ModelSnapshot> expected) {
                        throw new AssertionError();
                    }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
    }

    private static void recordHistoricalRename(DataSource source, SourceSchemaEvolutionIntent intent)
            throws Exception {
        var reference = intent.base().reference();
        var target = intent.target();
        var rename = (SourceSchemaEvolutionIntent.RenameColumn) intent.change();
        try (var connection = source.getConnection();
                var statement = connection.prepareStatement("""
                    INSERT INTO managed_source_schema_evolution_intents (
                        execution_id,catalog_name,catalog_incarnation,catalog_revision,tenant_id,
                        schema_name,table_name,table_id,dataset_uri,generation,base_membership_id,
                        base_version,base_revision,base_origin_catalog_revision,base_manifest_sha256,
                        base_schema_sha256,base_manifest_size,base_naming_scheme,base_revision_scope_sha256,
                        base_payload_sha256,target_version,target_revision,target_schema_sha256,target_payload,
                        row_count,operation,field_id,source_name,target_name,owner_id,owner_incarnation,owner_token)
                    SELECT a.execution_id,p.catalog_name,p.catalog_incarnation,?,p.tenant_id,
                        p.schema_name,p.table_name,p.table_id,p.dataset_uri,p.generation,p.fingerprint,
                        p.published_version,p.base_revision+1,p.catalog_revision,p.manifest_sha256,
                        p.schema_sha256,p.manifest_size,p.naming_scheme,COALESCE(p.exact_revision_scope_sha256,''),
                        sha256(p.payload),?,?,?,?,p.row_count,'RENAME_COLUMN',?,?,?,
                        a.owner_id,a.owner_incarnation,a.fencing_token
                    FROM managed_source_publications p JOIN execution_anchor a ON a.execution_id=?
                    WHERE p.fingerprint=? AND p.state='ACCEPTED'
                    """)) {
            statement.setLong(1, reference.deployment().revision());
            statement.setLong(2, target.version());
            statement.setLong(3, target.revision());
            statement.setBytes(4, target.schemaSha256());
            statement.setBytes(5, target.payload());
            statement.setInt(6, rename.fieldId());
            statement.setString(7, rename.sourceName());
            statement.setString(8, rename.targetName());
            statement.setString(9, intent.executionId());
            statement.setString(10, reference.membershipId());
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
    }

    private static String storedIntent(DataSource source, String executionId) throws Exception {
        return storedIntent(source, executionId, false);
    }

    private static String storedIntent(DataSource source, String executionId, boolean historical) throws Exception {
        String table = historical ? "managed_source_schema_evolution_intents" : "managed_source_mutation_intents";
        // The current table carries additional field-level columns absent from the historical table.
        // Exclude them so a preserved intent compares equal across both schemas.
        String exclusions = historical
                ? "'target_row_count'-'selected_row_ids'"
                : "'target_row_count'-'selected_row_ids'-'field_arrow_schema'-'field_allocation_id'-'allocated_field_id'";
        try (var connection = source.getConnection(); var query = connection.prepareStatement(
                "SELECT (to_jsonb(i)-" + exclusions + ")::text FROM " + table
                        + " i WHERE execution_id=?" + (historical ? "" : " AND allocated_field_id IS NULL"))) {
            query.setString(1, executionId);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                var value = row.getString(1);
                assertThat(row.next()).isFalse();
                return value;
            }
        }
    }

    private static void copyDataset(Path source, Path target) throws Exception {
        try (var paths = Files.walk(source)) {
            for (var path : paths.toList()) {
                var destination = target.resolve(source.relativize(path));
                if (Files.isDirectory(path)) {
                    Files.createDirectories(destination);
                } else {
                    Files.copy(path, destination);
                }
            }
        }
    }

    private static List<FieldEvidence> fieldEvidence(Dataset sdk) {
        return sdk.getLanceSchema().fields().stream().map(field -> {
            assertThat(field.getChildren()).isEmpty();
            var independent = new Field("field", field.asArrowField().getFieldType(), List.of());
            return new FieldEvidence(field.getId(), field.getParentId(), field.getName(),
                    HexFormat.of().formatHex(digest(new Schema(List.of(independent)).serializeAsMessage())));
        }).toList();
    }

    private static Map<String, String> files(Dataset sdk, Path uri) throws Exception {
        var result = new TreeMap<String, String>();
        for (var fragment : sdk.getFragments()) {
            for (var file : fragment.metadata().getFiles()) {
                try (var input = Files.newInputStream(uri.resolve("data").resolve(file.getPath()))) {
                    var digest = Sha256Digests.sha256();
                    byte[] buffer = new byte[8192];
                    int bytes;
                    while ((bytes = input.read(buffer)) != -1) {
                        digest.update(buffer, 0, bytes);
                    }
                    result.put(file.getPath(), HexFormat.of().formatHex(digest.digest()));
                }
            }
        }
        return Map.copyOf(result);
    }

    private static byte[] digest(byte[] bytes) { return Sha256Digests.sha256().digest(bytes); }
}
