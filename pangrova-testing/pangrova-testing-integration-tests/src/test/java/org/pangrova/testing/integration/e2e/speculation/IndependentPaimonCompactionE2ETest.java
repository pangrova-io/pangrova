package org.pangrova.testing.integration.e2e.speculation;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.testing.integration.catalog.PaimonIssuedWorkerIntegrationTest.Published;
import org.pangrova.testing.integration.e2e.speculation.IndependentPaimonDatasetSnapshotE2ETest.Oracle;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@E2ETest
@Tag("native-runtime-owner")
class IndependentPaimonCompactionE2ETest extends ContainerTestBase {
    private static final String TABLE = "lake.db.docs";
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;

    @Test
    void ordinaryJdbcCompactsEvolvedPrimaryKeysAndPreservesHistoricalSchemas() throws Exception {
        try (var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                IndependentPaimonEvolution.exercise(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Paimon evolution diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void fixedPrimaryKeyRewritePreservesUpsertsAndHistoricalVersions(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        runRewrite(reports, false, processes -> verifyRewrite(processes, "lake", true, new CyclicBarrier(1)));
    }

    @Test
    void fixedWriteOnlyMowPublishesPendingKeysThroughWorkerCompaction(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        runRewrite(reports, true, IndependentPaimonCompactionE2ETest::verifyMow);
    }

    @Test
    void signedLookupMorReadsMergedAndHistoricalRowsFromOriginalVersions(
            @org.junit.jupiter.api.io.TempDir Path reports) throws Exception {
        runLookup(reports, false);
    }

    @Test
    void signedLookupMorReopensTheOriginalVectorAndItsCompactedBase(
            @org.junit.jupiter.api.io.TempDir Path reports) throws Exception {
        runLookup(reports, true);
    }

    private static void runLookup(Path reports, boolean compact) throws Exception {
        withVersionedCatalog(reports, (processes, objects) -> verifyLookup(processes, objects, reports, compact));
    }

    @FunctionalInterface
    private interface CatalogScenario {
        void run(IndependentLocalProcesses processes, S3Client objects) throws Exception;
    }

    private static void withVersionedCatalog(Path reports, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, false, scenario);
    }

    private static final String INDEX_ROOT = "s3://fixture-bucket/warehouse/indexes";

    private static void withVersionedCatalog(Path reports, boolean scalar, CatalogScenario scenario) throws Exception {
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
                processes.allowCatalog("lake", "db");
                processes.enableOrdinaryWriteReceipts();
                if (scalar) processes.configureScalarArtifacts(INDEX_ROOT);
                processes.startCoordinatorAndFirstWorker();
                IndependentPaimonDatasetSnapshotE2ETest.declarePaimonCatalog(processes, endpoint);
                processes.enrollPaimonCompaction("lake", unqualifiedCreate(processes, reports, "lake"));
                scenario.run(processes, objects);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Paimon versioned catalog diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void signedEmptyPrimaryKeyAdditionBindsTheFirstPublicationAndCompaction(
            @org.junit.jupiter.api.io.TempDir Path reports) throws Exception {
        withVersionedCatalog(reports, (processes, objects) -> {
            processes.command(create("lake"), FLIGHT);
            var db = processes.metadataDataSource();
            var deployment = new PostgresCatalogDeploymentRepository(db)
                    .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration().deployment();
            var serving = new JdbcPaimonServingCatalog(db, deployment);
            var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
            var layouts = new ArrayList<Oracle>();
            long previous;
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                var initial = serving.initial(key).orElseThrow();
                var add = "ALTER TABLE " + TABLE + " ADD COLUMN score BIGINT";
                org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                        () -> sql.execute(add + " DEFAULT 0"));
                assertThat(serving.initial(key)).contains(initial);
                requireNoSchemaClaim(db);
                sql.execute(add);
                var evolved = serving.initial(key).orElseThrow();
                assertThat(evolved.root().schemaId()).isOne();
                assertThat(evolved.root().tableUuid()).isEqualTo(initial.root().tableUuid());
                assertThat(evolved.root().scope()).isEqualTo(initial.root().scope());
                assertThat(evolved.revision()).isNotEqualTo(initial.revision());
                assertThat(evolved.seed().fingerprint()).isNotEqualTo(initial.seed().fingerprint());
                assertThat(serving.initialForRead(key, initial)).isEmpty();
                assertThat(serving.select(key, OptionalLong.empty())).isEmpty();
                sql.execute("INSERT INTO " + TABLE + " VALUES (1,10,11),(2,20,21)");
                var first = head(serving);
                assertThat(first.root()).isEqualTo(evolved.root());
                org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                        () -> sql.execute("ALTER TABLE " + TABLE + " ADD COLUMN later BIGINT"));
                assertThat(head(serving)).isEqualTo(first);
                requireNoSchemaClaim(db);
                sql.execute("INSERT INTO " + TABLE + " VALUES (1,30,31),(3,40,41)");
                var mixed = head(serving);
                long firstInput = verifyStatistics(sql, mixed, -1);
                var compacted = compactMow(sql, db, serving, mixed, 2);
                long firstOutput = verifyStatistics(sql, compacted, 3);
                sql.execute("INSERT INTO " + TABLE + " VALUES (2,50,51),(4,60,61)");
                var appended = head(serving);
                long secondInput = verifyStatistics(sql, appended, -1);
                var finalHead = compactMow(sql, db, serving, appended, 2);
                long secondOutput = verifyStatistics(sql, finalHead, 4);
                previous = appended.snapshot();
                var old = List.of(31L, 21L, 41L);
                var latest = List.of(31L, 51L, 41L, 61L);
                var expected = List.of(List.of(11L, 21L), old, old, latest, latest);
                var publications = List.of(first, mixed, compacted, appended, finalHead);
                requireImmutableSchemaReceipt(db, first);
                var schema = originalSchema(db, first, evolved.seed(), objects);
                // New reads must not resolve the mutable key, even on the first historical publication.
                var changed = objects.putObject(r -> r.bucket("fixture-bucket").key(schema.key()),
                        software.amazon.awssdk.core.sync.RequestBody.fromString("wrong schema"));
                assertThat(changed.versionId()).isNotBlank().isNotEqualTo(schema.version());
                for (int i = 0; i < publications.size(); i++) {
                    var publication = publications.get(i);
                    assertThat(publication.root()).isEqualTo(evolved.root());
                    assertThat(originalSchema(db, publication, evolved.seed(), objects)).isEqualTo(schema);
                    var selected = serving.select(key, OptionalLong.of(publication.snapshot())).orElseThrow();
                    assertThat(selected.publication()).isEqualTo(publication);
                    assertThat(selected.seed()).isEqualTo(evolved.seed());
                    requirePublicSchema(db, publication, initial.seed().fingerprint());
                    var snapshot = Published.acceptedSdkSnapshot(db, publication);
                    assertThat(snapshot.schemaId()).isOne();
                    var copy = mirror(serving, objects, reports, publication, snapshot);
                    layouts.add(verifyEvolvedRows(copy, sql, publication, expected.get(i)));
                }
                requireLayout(layouts.get(1), 2, 4, firstInput);
                requireLayout(layouts.get(2), 1, 3, firstOutput);
                requireLayout(layouts.get(3), 2, 5, secondInput);
                requireLayout(layouts.get(4), 1, 4, secondOutput);
                assertThat(layouts.get(3).files()).containsAll(layouts.get(2).files());
                assertThat(layouts.get(4).files()).doesNotContainAnyElementsOf(layouts.get(3).files());
                assertThat(head(serving)).isEqualTo(finalHead);
            }
            var current = serving.select(key, OptionalLong.empty()).orElseThrow();
            IndependentPaimonDatasetSnapshotE2ETest.verifyManifestRelations(
                    processes, current, reports, previous, layouts.get(3), layouts.get(4));
        });
    }

    @Test
    void signedPublishedPrimaryKeyAdditionReopensBothSchemasAndCompacts(
            @org.junit.jupiter.api.io.TempDir Path reports) throws Exception {
        withVersionedCatalog(reports, (processes, objects) -> {
            processes.command(create("lake"), FLIGHT);
            var db = processes.metadataDataSource();
            var deployment = new PostgresCatalogDeploymentRepository(db)
                    .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration().deployment();
            var serving = new JdbcPaimonServingCatalog(db, deployment);
            var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
            var initial = serving.initial(key).orElseThrow();
            PaimonRetainedPublication mixed;
            Oracle old;
            Oracle current;
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                sql.execute("INSERT INTO " + TABLE + " VALUES (1,10),(2,20)");
                var first = head(serving);
                assertThat(first.root()).isEqualTo(initial.root());
                var original = originalSchema(db, first, initial.seed(), objects);
                var add = "ALTER TABLE " + TABLE + " ADD COLUMN score BIGINT";
                org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                        () -> sql.execute(add + " DEFAULT 0"));
                assertThat(head(serving)).isEqualTo(first);
                requireNoSchemaClaim(db);
                sql.execute(add);
                var altered = serving.select(key, OptionalLong.empty()).orElseThrow();
                assertThat(altered.publication()).isEqualTo(first);
                var next = altered.pendingAddition().orElseThrow();
                assertThat(next.fingerprint()).isNotEqualTo(initial.seed().fingerprint());
                assertThat(altered.targetRoot().schemaId()).isOne();
                var replaced = objects.putObject(r -> r.bucket("fixture-bucket").key(original.key()),
                        software.amazon.awssdk.core.sync.RequestBody.fromString("not the retained schema"));
                assertThat(replaced.versionId()).isNotBlank().isNotEqualTo(original.version());
                try (var rows = sql.executeQuery("SELECT id,score FROM " + TABLE + " ORDER BY id")) {
                    for (long id = 1; id <= 2; id++) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(id);
                        assertThat(rows.getObject(2)).isNull();
                    }
                    assertThat(rows.next()).isFalse();
                }
                sql.execute("INSERT INTO " + TABLE + " VALUES (1,30,31),(3,40,41)");
                mixed = head(serving);
                assertThat(mixed.root()).isEqualTo(altered.targetRoot());
                assertThat(mixed.snapshot()).isEqualTo(first.snapshot() + 1);
                var before = verifyStatistics(sql, mixed, -1);
                var compact = compactMow(sql, db, serving, mixed, 2);
                var after = verifyStatistics(sql, compact, 3);
                assertThat(compact.root()).isEqualTo(mixed.root());
                assertThat(originalSchema(db, compact, next, objects))
                        .isEqualTo(originalSchema(db, mixed, next, objects));
                assertThat(originalSchema(db, first, initial.seed(), objects)).isEqualTo(original);
                requirePublicSchema(db, first, next.fingerprint());
                requirePublicSchema(db, mixed, initial.seed().fingerprint());
                requireImmutableSchemaReceipt(db, first);
                var prior = serving.select(key, OptionalLong.of(first.snapshot())).orElseThrow();
                assertThat(prior.seed()).isEqualTo(initial.seed());
                assertThat(prior.pendingAddition()).isEmpty();
                verifyRows(sql, TABLE, first.snapshot(), 10, 20);
                verifyAddedSchema(provenMirror(db, serving, objects, reports, first), first, true);
                old = verifyAddedSchema(provenMirror(db, serving, objects, reports, mixed), mixed, false);
                current = verifyAddedSchema(provenMirror(db, serving, objects, reports, compact), compact, false);
                requireLayout(old, 2, 4, before);
                requireLayout(current, 1, 3, after);
                assertThat(current.files()).doesNotContainAnyElementsOf(old.files());
                for (var publication : List.of(mixed, compact)) {
                    try (var rows = sql.executeQuery("SELECT id,payload,score FROM " + TABLE
                            + " FOR VERSION AS OF " + publication.snapshot() + " ORDER BY id")) {
                        for (int i = 0; i < 3; i++) {
                            assertThat(rows.next()).isTrue();
                            assertThat(rows.getLong(1)).isEqualTo(i + 1L);
                            assertThat(rows.getLong(2)).isEqualTo(List.of(30L, 20L, 40L).get(i));
                            if (i == 1) assertThat(rows.getObject(3)).isNull();
                            else assertThat(rows.getLong(3)).isEqualTo(i == 0 ? 31L : 41L);
                        }
                        assertThat(rows.next()).isFalse();
                    }
                }
                assertThat(head(serving)).isEqualTo(compact);
            }
            IndependentPaimonDatasetSnapshotE2ETest.verifyManifestRelations(processes,
                    serving.select(key, OptionalLong.empty()).orElseThrow(), reports, mixed.snapshot(), old, current);
        });
    }

    private static SdkMirror provenMirror(javax.sql.DataSource db, JdbcPaimonServingCatalog serving, S3Client objects,
            Path reports, PaimonRetainedPublication publication) throws Exception {
        var snapshot = Published.acceptedSdkSnapshot(db, publication);
        assertThat(snapshot.schemaId()).isEqualTo(publication.root().schemaId());
        return mirror(serving, objects, reports, publication, snapshot);
    }

    private static Oracle verifyAddedSchema(SdkMirror copy, PaimonRetainedPublication publication, boolean original)
            throws Exception {
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(copy.options()))) {
            var table = (FileStoreTable) catalog.getTable(Identifier.create("default", "docs"));
            assertThat(table.latestSnapshot().orElseThrow().id()).isEqualTo(publication.snapshot());
            assertThat(table.schema().id()).isEqualTo(original ? 0L : 1L);
            assertThat(table.schema().fieldNames()).isEqualTo(original ? List.of("id", "payload")
                    : List.of("id", "payload", "score"));
            var records = new java.util.TreeMap<Long, String>();
            var builder = table.newReadBuilder();
            try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    var score = original || row.isNullAt(2) ? "null" : Long.toString(row.getLong(2));
                    assertThat(records.put(row.getLong(0), row.getLong(1) + "/" + score)).isNull();
                }
            }
            assertThat(records).isEqualTo(original ? Map.of(1L, "10/null", 2L, "20/null")
                    : Map.of(1L, "30/31", 2L, "20/null", 3L, "40/41"));
            return Oracle.capture(table, copy.receipt().key(), copy.receipt().version());
        }
    }

    private static void requireLayout(Oracle layout, int files, long records, long bytes) {
        assertThat(layout.files()).hasSize(files);
        assertThat(layout.files().stream().mapToLong(file -> file.bytes()).sum()).isEqualTo(bytes);
        assertThat(layout.partitions()).singleElement().satisfies(row -> {
            assertThat(row.files()).isEqualTo(files);
            assertThat(row.records()).isEqualTo(records);
            assertThat(row.bytes()).isEqualTo(bytes);
        });
    }

    private static void requireImmutableSchemaReceipt(javax.sql.DataSource db,
            PaimonRetainedPublication publication) throws java.sql.SQLException {
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            try (var update = c.prepareStatement(
                    "UPDATE paimon_publication_schemas SET schema_member_ordinal=NULL WHERE fingerprint=?")) {
                update.setString(1, publication.fingerprint());
                var denied = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                        update::executeUpdate);
                assertThat(denied.getSQLState()).isEqualTo("P0001");
                assertThat(denied.getMessage()).contains("Paimon catalog evidence is immutable");
            } finally {
                c.rollback();
            }
        }
    }

    private static LookupFile originalSchema(javax.sql.DataSource db, PaimonRetainedPublication publication,
            org.pangrova.protocol.catalog.PaimonInitialSchema seed, S3Client objects) throws Exception {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT schema_id,schema_fingerprint,schema_member_ordinal,schema_uri,schema_wire,object_version
                FROM paimon_publication_schema_receipts
                WHERE fingerprint=? AND table_uuid=? AND branch=? AND selected_revision=? AND selected_snapshot=?
                """)) {
            q.setString(1, publication.fingerprint());
            q.setObject(2, publication.root().tableUuid());
            q.setString(3, publication.root().branch());
            q.setObject(4, publication.revision());
            q.setLong(5, publication.snapshot());
            try (var row = q.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong("schema_id")).isEqualTo(publication.root().schemaId());
                assertThat(row.getString("schema_fingerprint")).isEqualTo(seed.fingerprint());
                assertThat(row.getLong("schema_member_ordinal")).isBetween(0L, publication.memberCount() - 1);
                assertThat(row.wasNull()).isFalse();
                assertThat(row.getString("schema_uri")).isEqualTo(seed.objectUri());
                assertThat(row.getBytes("schema_wire")).isEqualTo(seed.wire());
                var key = URI.create(seed.objectUri()).getRawPath().substring(1);
                var version = row.getString("object_version");
                assertThat(version).isNotBlank().isNotEqualTo("null");
                assertThat(row.next()).isFalse();
                var original = objects.getObjectAsBytes(r -> r.bucket("fixture-bucket").key(key).versionId(version));
                assertThat(original.response().versionId()).isEqualTo(version);
                assertThat(original.asByteArray()).isEqualTo(seed.wire());
                return new LookupFile(key, version);
            }
        }
    }

    private static void requireNoSchemaClaim(javax.sql.DataSource db) throws java.sql.SQLException {
        try (var c = db.getConnection(); var q = c.createStatement(); var rows = q.executeQuery("""
                SELECT operation_id FROM index_schema_operation_claims
                WHERE catalog_name='lake' AND schema_name='db' AND table_name='docs'
                """)) {
            assertThat(rows.next()).isFalse();
        }
    }

    // Exercise the public member predicate without writing private retention rows or granting a pin.
    private static void requirePublicSchema(javax.sql.DataSource db, PaimonRetainedPublication publication,
            String prior) throws java.sql.SQLException {
        var root = publication.root();
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT dataset_public_paimon_member_accepted(jsonb_populate_record(
                    NULL::dataset_source_retention_members, jsonb_build_object(
                    'source_format','PAIMON','tenant_id',?::text,'source_uuid',?::text,
                    'source_snapshot',?::text,'source_location',?::text,'source_schema_fingerprint',?::text,
                    'source_id',?::text,'source_identity',?::text,'pin_state',?::text)))
                """)) {
            q.setString(1, root.tenant());
            q.setString(2, root.tableUuid().toString());
            q.setString(3, Long.toString(publication.snapshot()));
            q.setString(4, root.scope().tableRoot());
            q.setString(6, TABLE);
            q.setString(7, publication.reference().readIdentity());
            for (String schema : List.of(root.schemaFingerprint(), prior)) {
                q.setString(5, schema);
                for (String state : List.of("INTENDED", "PINNED")) {
                    q.setString(8, state);
                    try (var rows = q.executeQuery()) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getBoolean(1))
                                .isEqualTo("INTENDED".equals(state) && schema.equals(root.schemaFingerprint()));
                        assertThat(rows.wasNull()).isFalse();
                        assertThat(rows.next()).isFalse();
                    }
                }
            }
        }
    }

    private static Oracle verifyEvolvedRows(SdkMirror copy, java.sql.Statement sql,
            PaimonRetainedPublication publication, List<Long> expected) throws Exception {
        var independent = new java.util.TreeMap<Long, Long>();
        Oracle layout;
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(copy.options()))) {
            var table = (FileStoreTable) catalog.getTable(Identifier.create("default", "docs"));
            assertThat(table.schema().id()).isOne();
            assertThat(table.schema().fields().get(2).name()).isEqualTo("score");
            assertThat(table.schema().fields().get(2).id()).isEqualTo(2);
            assertThat(table.latestSnapshot().orElseThrow().id()).isEqualTo(publication.snapshot());
            layout = Oracle.capture(table, copy.receipt().key(), copy.receipt().version());
            var builder = table.newReadBuilder();
            try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    assertThat(row.isNullAt(2)).isFalse();
                    assertThat(independent.put(row.getLong(0), row.getLong(2))).isNull();
                    assertThat(row.getLong(1)).isEqualTo(row.getLong(2) - 1);
                }
            }
        }
        assertThat(independent.values()).containsExactlyElementsOf(expected);
        try (var rows = sql.executeQuery("SELECT id,payload,score FROM " + TABLE
                + " FOR VERSION AS OF " + publication.snapshot() + " ORDER BY id")) {
            for (int i = 0; i < expected.size(); i++) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong("id")).isEqualTo(i + 1L);
                assertThat(rows.getLong("score")).isEqualTo(independent.get(i + 1L));
                assertThat(rows.getLong("payload")).isEqualTo(expected.get(i) - 1);
            }
            assertThat(rows.next()).isFalse();
        }
        return layout;
    }

    private static void verifyLookup(IndependentLocalProcesses processes, S3Client objects, Path reports,
            boolean compact)
            throws Exception {
        processes.command(create("lake", ",'write-only'='true','changelog-producer'='lookup',"
                + "'deletion-vectors.enabled'='true','deletion-vectors.merge-on-read'='true'"), FLIGHT);
        var db = processes.metadataDataSource();
        var catalog = new PostgresCatalogDeploymentRepository(db)
                .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration();
        var serving = new JdbcPaimonServingCatalog(db, catalog.deployment());
        processes.command("INSERT INTO " + TABLE + " VALUES (1, 1111), (2, 2222)", FLIGHT);
        var first = head(serving);
        var values = new StringBuilder("(1, 3333), (3, 4444)");
        var expected = new ArrayList<>(List.of(new LookupRow(1, 3333),
                new LookupRow(2, 2222), new LookupRow(3, 4444)));
        if (compact) {
            // The SDK can retain a large settled base when a later update contains one key.
            var random = new java.util.Random(161);
            for (int id = 4; id <= 131; id++) {
                long payload = random.nextLong(10_000, Long.MAX_VALUE);
                values.append(",(").append(id).append(",").append(payload).append(")");
                expected.add(new LookupRow(id, payload));
            }
        }
        processes.command("INSERT INTO " + TABLE + " VALUES " + values, FLIGHT);
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
        var selected = serving.select(key, OptionalLong.empty()).orElseThrow();
        var current = selected.publication();
        assertThat(current.snapshot()).isGreaterThan(first.snapshot());
        var old = lookupOracle(serving, objects, reports, first, Published.acceptedSdkSnapshot(db, first));
        var latest = lookupOracle(serving, objects, reports, current, Published.acceptedSdkSnapshot(db, current));
        assertThat(old.rows()).containsExactly(new LookupRow(1, 1111), new LookupRow(2, 2222));
        assertThat(latest.rows()).containsExactlyElementsOf(expected);
        assertThat(old.files()).hasSize(1);
        assertThat(latest.files()).hasSize(2).containsAll(old.files());
        String query = "SELECT id, payload FROM " + TABLE;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            var refusal = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                    () -> sql.executeQuery(query));
            assertThat(refusal.getMessage()).containsAnyOf("LOOKUP MOR maintenance qualification",
                    "LOOKUP metadata requires");
        }
        if (compact) {
            verifyLookupCompaction(processes, serving, objects, reports, current, latest, key);
            return;
        }
        // Reading the current S3 keys must now fail. Only the retained revisions still contain Parquet.
        for (var file : latest.files()) {
            var replaced = objects.putObject(r -> r.bucket("fixture-bucket").key(file.key()),
                    software.amazon.awssdk.core.sync.RequestBody.fromString("replacement"));
            assertThat(replaced.versionId()).isNotBlank().isNotEqualTo(file.version());
        }
        var report = Files.writeString(reports.resolve("lookup-sdk.txt"), first.fingerprint() + " " + old
                + System.lineSeparator() + current.fingerprint() + " " + latest);
        processes.restartWithPaimonLookupRead(selected, report);
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            assertThat(lookupRows(sql, query + " ORDER BY id")).isEqualTo(latest.rows());
            assertThat(lookupRows(sql, query + " FOR VERSION AS OF " + first.snapshot() + " ORDER BY id"))
                    .isEqualTo(old.rows());
            assertThat(lookupRows(sql, query + " WHERE payload = 1111")).isEmpty();
        }
        assertThat(processes.query(query + " ORDER BY id", FLIGHT).output())
                .contains("3333", "2222", "4444").doesNotContain("1111");
    }

    private static void verifyLookupCompaction(IndependentLocalProcesses processes, JdbcPaimonServingCatalog serving,
            S3Client objects, Path reports, PaimonRetainedPublication pending, LookupOracle initial,
            SourceTableKey key) throws Exception {
        var db = processes.metadataDataSource();
        var report = Files.writeString(reports.resolve("lookup-source.txt"),
                pending.fingerprint() + " " + initial);
        processes.enrollPaimonLookup("lake", report, pending.root());
        PaimonRetainedPublication base;
        PaimonRetainedPublication updated;
        long baseBytes;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            assertThat(verifyStatistics(sql, pending, -1)).isEqualTo(initial.dataBytes());
            base = compactMow(sql, db, serving, pending, 2);
            baseBytes = verifyStatistics(sql, base, initial.rows().size());
            assertThat(Published.acceptedSdkSnapshot(db, base).changelogManifestList()).isNotNull();
            sql.execute("INSERT INTO " + TABLE + " VALUES (1, 5555)");
            var appended = head(serving);
            assertThat(appended.snapshot()).isGreaterThan(base.snapshot());
            verifyStatistics(sql, appended, -1);
            updated = compactMow(sql, db, serving, appended, 2);
        }
        var current = serving.select(key, OptionalLong.empty()).orElseThrow();
        assertThat(current.publication()).isEqualTo(updated);
        var snapshot = Published.acceptedSdkSnapshot(db, updated);
        assertThat(snapshot.changelogManifestList()).isNotNull();
        assertThat(snapshot.indexManifest()).isNotNull();
        var original = lookupOracle(serving, objects, reports, base, Published.acceptedSdkSnapshot(db, base));
        var indexed = lookupOracle(serving, objects, reports, updated, snapshot);
        assertThat(original.rows()).isEqualTo(initial.rows());
        assertThat(baseBytes).isEqualTo(original.dataBytes());
        assertThat(indexed.changes()).containsExactly(
                new LookupChange("UPDATE_BEFORE", 1, 3333), new LookupChange("UPDATE_AFTER", 1, 5555));
        assertThat(original.files()).hasSize(1);
        assertThat(indexed.files()).hasSize(2).containsAll(original.files());
        var expected = new ArrayList<>(original.rows());
        expected.set(0, new LookupRow(1, 5555));
        assertThat(indexed.rows()).containsExactlyElementsOf(expected);
        assertThat(indexed.deleted()).isEqualTo(1L);
        assertThat(indexed.indexes()).hasSize(1);
        var vector = indexed.indexes().get(0);
        var changed = objects.putObject(r -> r.bucket("fixture-bucket").key(vector.key()),
                software.amazon.awssdk.core.sync.RequestBody.fromString("wrong deletion index"));
        assertThat(changed.versionId()).isNotBlank().isNotEqualTo(vector.version());
        var proof = Files.writeString(reports.resolve("lookup-mask.txt"), base.fingerprint() + " " + original
                + System.lineSeparator() + updated.fingerprint() + " " + indexed);
        processes.restartWithPaimonLookupRead(current, proof);
        String query = "SELECT id, payload FROM " + TABLE;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            assertThat(verifyStatistics(sql, updated, indexed.rows().size())).isEqualTo(indexed.dataBytes());
            assertThat(lookupRows(sql, query + " ORDER BY id")).isEqualTo(indexed.rows());
            assertThat(lookupRows(sql, query + " FOR VERSION AS OF " + base.snapshot() + " ORDER BY id"))
                    .isEqualTo(original.rows());
            assertThat(lookupRows(sql, query + " WHERE payload = 3333")).isEmpty();
        }
        assertThat(processes.query(query + " WHERE id <= 3 ORDER BY id", FLIGHT).output())
                .contains("5555", "2222", "4444");

        // The SDK's file and partition views count physical rows. The new change log is not DATA,
        // and the single masked row is reported separately from the live row count.
        var before = original.metadata();
        var after = indexed.metadata();
        assertThat(before.files()).hasSize(1);
        assertThat(after.files()).hasSize(2).containsAll(before.files());
        assertThat(before.partitions()).singleElement().satisfies(row -> {
            assertThat(row.records()).isEqualTo(original.rows().size());
            assertThat(row.deleted()).isEqualTo(0L);
        });
        assertThat(after.partitions()).singleElement().satisfies(row -> {
            assertThat(row.records()).isEqualTo(indexed.rows().size() + indexed.deleted());
            assertThat(row.deleted()).isEqualTo(1L);
        });
        // Both the vector body and its index manifest now have unrelated current S3 versions.
        var changedManifest = objects.putObject(r -> r.bucket("fixture-bucket").key(after.manifestKey()),
                software.amazon.awssdk.core.sync.RequestBody.fromString("wrong index manifest"));
        assertThat(changedManifest.versionId()).isNotBlank().isNotEqualTo(after.manifestVersion());
        IndependentPaimonDatasetSnapshotE2ETest.verifyManifestRelations(processes, current, reports, base.snapshot(),
                before, after);
    }

    private record LookupRow(long id, long payload) {}
    private record LookupFile(String key, String version) {}
    private record LookupChange(String kind, long id, long payload) {}
    private record LookupOracle(List<LookupRow> rows, List<LookupFile> files, List<LookupFile> indexes,
            long deleted, Oracle metadata, List<LookupChange> changes) {
        long dataBytes() {
            return metadata.files().stream().mapToLong(file -> file.bytes()).sum();
        }
    }

    private static List<LookupChange> lookupChanges(FileStoreTable table, org.apache.paimon.Snapshot snapshot)
            throws Exception {
        if (snapshot.changelogManifestList() == null) return List.of();
        var events = new ArrayList<LookupChange>();
        var splits = table.newSnapshotReader().withSnapshot(snapshot)
                .withMode(org.apache.paimon.table.source.ScanMode.CHANGELOG).read().dataSplits();
        var reader = table.newReadBuilder().newRead();
        for (var split : splits) {
            assertThat(split.snapshotId()).isEqualTo(snapshot.id());
            try (var rows = reader.createReader(split).toCloseableIterator()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    events.add(new LookupChange(row.getRowKind().name(), row.getLong(0), row.getLong(1)));
                }
            }
        }
        assertThat(snapshot.changelogRecordCount()).isEqualTo((long) events.size());
        return List.copyOf(events);
    }

    private static List<LookupRow> lookupRows(java.sql.Statement sql, String query) throws Exception {
        var result = new ArrayList<LookupRow>();
        try (var rows = sql.executeQuery(query)) {
            while (rows.next()) result.add(new LookupRow(rows.getLong("id"), rows.getLong("payload")));
        }
        return List.copyOf(result);
    }

    // Reopen original receipt bytes with a standalone SDK catalog, independent of the connector's row planner.
    private record SdkMirror(Options options, List<LookupFile> data, List<LookupFile> indexes, LookupFile receipt) {}

    private static SdkMirror mirror(JdbcPaimonServingCatalog serving, S3Client objects, Path reports,
            PaimonRetainedPublication publication, org.apache.paimon.Snapshot snapshot) throws Exception {
        var owner = new SnapshotPinOwner(java.util.UUID.randomUUID().toString(), 0, "lookup-oracle");
        var warehouse = Files.createTempDirectory(reports, "lookup-");
        var table = warehouse.resolve("default.db/docs");
        var prefix = publication.root().scope().tableRoot() + "/";
        var data = new ArrayList<LookupFile>();
        var indexes = new ArrayList<LookupFile>();
        String manifest = snapshot.indexManifest() == null ? snapshot.deltaManifestList() : snapshot.indexManifest();
        LookupFile receipt = null;
        serving.pin(publication, owner);
        try {
            var receipts = serving.members(publication, owner, 0, 256);
            assertThat(receipts).hasSize(Math.toIntExact(publication.memberCount()));
            for (var item : receipts) {
                assertThat(item.uri()).startsWith(prefix);
                var relative = item.uri().substring(prefix.length());
                var file = table.resolve(relative).normalize();
                assertThat(file.startsWith(table)).isTrue();
                var key = URI.create(item.uri()).getRawPath().substring(1);
                var bytes = objects.getObjectAsBytes(r -> r.bucket("fixture-bucket").key(key)
                        .versionId(item.version())).asByteArray();
                assertThat(org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes)).isEqualTo(item.sha256());
                Files.createDirectories(file.getParent());
                Files.write(file, bytes);
                if (file.getFileName().toString().startsWith("data-") && relative.endsWith(".parquet")) {
                    data.add(new LookupFile(key, item.version()));
                }
                if (relative.startsWith("index/")) indexes.add(new LookupFile(key, item.version()));
                if (relative.equals("manifest/" + manifest)) receipt = new LookupFile(key, item.version());
            }
            serving.validate(publication, owner);
        } finally {
            serving.revoke(publication, owner);
        }
        Files.createDirectories(table.resolve("snapshot"));
        Files.writeString(table.resolve("snapshot/snapshot-" + snapshot.id()),
                org.apache.paimon.utils.JsonSerdeUtil.toJson(snapshot));
        var options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        assertThat(receipt).isNotNull();
        return new SdkMirror(options, List.copyOf(data), List.copyOf(indexes), receipt);
    }

    private static LookupOracle lookupOracle(JdbcPaimonServingCatalog serving, S3Client objects, Path reports,
            PaimonRetainedPublication publication, org.apache.paimon.Snapshot snapshot) throws Exception {
        var mirror = mirror(serving, objects, reports, publication, snapshot);
        var options = mirror.options();
        var data = mirror.data();
        var indexes = mirror.indexes();
        var receipt = mirror.receipt();
        var result = new ArrayList<LookupRow>();
        long deleted = 0;
        Oracle metadata;
        List<LookupChange> changes;
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            var source = (FileStoreTable) catalog.getTable(Identifier.create("default", "docs"));
            assertThat(source.latestSnapshot().orElseThrow().id()).isEqualTo(publication.snapshot());
            metadata = Oracle.capture(source, receipt.key(), receipt.version());
            changes = lookupChanges(source, snapshot);
            var builder = source.newReadBuilder();
            var plan = builder.newScan().plan();
            for (var split : plan.splits()) {
                var group = (org.apache.paimon.table.source.DataSplit) split;
                for (var mask : group.deletionFiles().orElse(List.of())) {
                    if (mask != null) deleted = Math.addExact(deleted, mask.cardinality());
                }
            }
            try (var rows = builder.newRead().createReader(plan).toCloseableIterator()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    result.add(new LookupRow(row.getLong(0), row.getLong(1)));
                }
            }
        }
        result.sort(java.util.Comparator.comparingLong(LookupRow::id));
        return new LookupOracle(List.copyOf(result), List.copyOf(data), List.copyOf(indexes), deleted,
                metadata, changes);
    }

    @Test
    void appendFilesPublishOriginalS3BtreeWithSdkCoverage(@org.junit.jupiter.api.io.TempDir Path reports)
            throws Exception {
        withVersionedCatalog(reports, true, (processes, objects) -> {
            var db = processes.metadataDataSource();
            var declaration = new PostgresCatalogDeploymentRepository(db)
                    .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration();
            var serving = new JdbcPaimonServingCatalog(db, declaration.deployment());
            var config = declaration.properties();
            var root = ObjectLocation.forRoot("scalar-index", StorageType.S3, INDEX_ROOT,
                    config.get("native.storage.s3.endpoint"), config.get("native.storage.s3.region"), Map.of(),
                    Map.of("path-style-access", config.get("native.storage.s3.path-style-access")));
            processes.command("CREATE TABLE " + TABLE + " (id BIGINT, payload BIGINT)"
                    + " WITH ('file.format'='parquet','bucket'='2','bucket-key'='id','write-only'='true')", FLIGHT);
            PaimonRetainedPublication initial;
            PaimonRetainedPublication selected;
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                appendBatch(sql, 0);
                initial = head(serving);
                appendBatch(sql, 1);
                selected = head(serving);
                assertThat(selected.snapshot()).isEqualTo(initial.snapshot() + 1);
                verifyAppendRows(sql, db, selected, 32);
            }
            var copy = provenMirror(db, serving, objects, reports, selected);
            Map<String, List<Long>> keys;
            try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(copy.options()))) {
                var table = (FileStoreTable) catalog.getTable(Identifier.create("default", "docs"));
                keys = PaimonScalarIndexAssertions.sdkKeys(table, selected.snapshot());
                assertThat(keys).hasSize(4);
            }
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                sql.execute("CREATE INDEX idx_append_id ON " + TABLE + " (id) USING BTREE FORCE");
            }
            var publication = PaimonScalarIndexAssertions.awaitPublication(db, selected, root, keys);
            long pid = processes.coordinatorPid();
            processes.restartStageCoordinatorKeepingWorkers(() -> {});
            assertThat(processes.coordinatorPid()).isNotEqualTo(pid);
            assertThat(PaimonScalarIndexAssertions.awaitPublication(db, selected, root, keys)).isEqualTo(publication);
            assertThat(head(serving)).isEqualTo(selected);
            for (var entry : publication.files().entrySet()) {
                var artifact = entry.getValue();
                var revision = artifact.revision();
                var object = objects.getObjectAsBytes(r -> r.bucket(root.profile().bucket()).key(revision.objectKey())
                        .versionId(revision.versionId()).range("bytes=0-" + (revision.sizeBytes() - 1)));
                assertThat(object.response().versionId()).isEqualTo(revision.versionId());
                PaimonScalarIndexAssertions.verifyBtree(artifact, object.asByteArray(), keys.get(entry.getKey()));
                var replacement = objects.putObject(r -> r.bucket(root.profile().bucket()).key(revision.objectKey()),
                        software.amazon.awssdk.core.sync.RequestBody.fromString("unrelated newer object"));
                assertThat(replacement.versionId()).isNotBlank().isNotEqualTo(revision.versionId());
            }
            var read = processes.query("SELECT payload FROM " + TABLE + " WHERE id=9", FLIGHT);
            PaimonScalarIndexAssertions.requirePruning(processes, read.queryId(), keys, 9L);
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                try (var rows = sql.executeQuery("SELECT payload FROM " + TABLE + " WHERE id=9 ORDER BY payload")) {
                    for (long value : List.of(9L, 25L)) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(value);
                    }
                    assertThat(rows.next()).isFalse();
                }
                verifyAppendRows(sql, db, initial, 16);
                sql.execute("DROP INDEX idx_append_id ON " + TABLE);
                verifyAppendRows(sql, db, selected, 32);
            }
            PaimonScalarIndexAssertions.verifyReleased(db, publication);
            assertThat(head(serving)).isEqualTo(selected);
            assertThat(processes.reports().forwardingFailures()).isEmpty();
        });
    }

    @Test
    void fixedAppendCompactsAdjacentFilesAcrossTwoBucketsWithinTheOriginalBudget(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        withVersionedCatalog(reports, (processes, objects) -> verifyFixedAppend(processes, objects, reports));
    }

    @FunctionalInterface
    private interface Scenario {
        void verify(IndependentLocalProcesses processes) throws Exception;
    }

    private static void runRewrite(java.nio.file.Path reports, boolean fixedMow, Scenario scenario) throws Exception {
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            try {
                processes.allowCatalog("lake", "db");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                IndependentPaimonDatasetSnapshotE2ETest.declarePaimonCatalog(processes, endpoint);
                var report = unqualifiedCreate(processes, reports, "lake");
                if (fixedMow) {
                    processes.enrollPaimonMow("lake", report);
                } else {
                    processes.enrollPaimonCompaction("lake", report);
                }
                scenario.verify(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Paimon COMPACT diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyFixedAppend(IndependentLocalProcesses processes, S3Client objects,
            Path reports) throws Exception {
        processes.command("CREATE TABLE " + TABLE + " (id BIGINT, payload BIGINT)"
                + " WITH ('file.format'='parquet','bucket'='2','bucket-key'='id','write-only'='true')", FLIGHT);
        var db = processes.metadataDataSource();
        var catalog = new PostgresCatalogDeploymentRepository(db)
                .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration();
        var serving = new JdbcPaimonServingCatalog(db, catalog.deployment());
        PaimonRetainedPublication before;
        Oracle initial;
        Oracle latest;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            // Each batch uses both buckets. Four files per bucket exceed the two-file group grant.
            for (int batch = 0; batch < 4; batch++) appendBatch(sql, batch);
            before = head(serving);
            verifyAppendRows(sql, db, before, 64);
            initial = appendLayout(provenMirror(db, serving, objects, reports, before), before);
            // A mutable same-key replacement cannot satisfy the accepted manifest-list receipt.
            var replaced = objects.putObject(r -> r.bucket("fixture-bucket").key(initial.manifestKey()),
                    software.amazon.awssdk.core.sync.RequestBody.fromString("not an accepted manifest list"));
            assertThat(replaced.versionId()).isNotBlank().isNotEqualTo(initial.manifestVersion());
            long inputBytes = verifyAppendStatistics(sql, db, before, initial, 8, 64);
            java.util.UUID run;
            try (var result = sql.executeQuery("COMPACT " + TABLE)) {
                assertThat(result.next()).isTrue();
                run = java.util.UUID.fromString(result.getString("task_id"));
                assertThat(result.getLong("files_compacted")).isEqualTo(8);
                assertThat(result.getLong("files_produced")).isEqualTo(4);
                assertThat(result.next()).isFalse();
            }
            var rewritten = head(serving);
            assertThat(rewritten.snapshot()).isGreaterThan(before.snapshot());
            assertThat(Published.acceptedSdkSnapshot(db, rewritten).commitKind().name()).isEqualTo("COMPACT");
            verifyPublication(db, before, rewritten, run, 1, 4);
            var compacted = appendLayout(provenMirror(db, serving, objects, reports, rewritten), rewritten);
            long outputBytes = verifyAppendStatistics(sql, db, rewritten, compacted, 4, 64);
            verifyFixedBudget(db, run, inputBytes, outputBytes);
            assertThat(compacted.files()).doesNotContainAnyElementsOf(initial.files());
            verifyAppendRows(sql, db, rewritten, 64);
            appendBatch(sql, 4);
            var finalHead = head(serving);
            assertThat(finalHead.snapshot()).isGreaterThan(rewritten.snapshot());
            verifyAppendRows(sql, db, finalHead, 80);
            latest = appendLayout(provenMirror(db, serving, objects, reports, finalHead), finalHead);
            verifyAppendStatistics(sql, db, finalHead, latest, 6, 80);
            assertThat(latest.files()).containsAll(compacted.files());
            verifyAppendRows(sql, db, rewritten, 64);
            verifyAppendRows(sql, db, before, 64);
            assertThat(head(serving)).isEqualTo(finalHead);
        }
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
        IndependentPaimonDatasetSnapshotE2ETest.verifyManifestRelations(processes,
                serving.select(key, OptionalLong.empty()).orElseThrow(), reports, before.snapshot(), initial, latest);
    }

    private static Oracle appendLayout(SdkMirror copy, PaimonRetainedPublication publication) throws Exception {
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(copy.options()))) {
            var table = (FileStoreTable) catalog.getTable(Identifier.create("default", "docs"));
            assertThat(table.latestSnapshot().orElseThrow().id()).isEqualTo(publication.snapshot());
            assertThat(table.primaryKeys()).isEmpty();
            assertThat(table.coreOptions().bucket()).isEqualTo(2);
            return Oracle.capture(table, copy.receipt().key(), copy.receipt().version());
        }
    }

    private static long verifyAppendStatistics(java.sql.Statement sql, javax.sql.DataSource db,
            PaimonRetainedPublication publication, Oracle layout, int files, long rows) throws Exception {
        long bytes = verifyStatistics(sql, publication, rows);
        requireLayout(layout, files, rows, bytes);
        try (var c = db.getConnection(); var lookup = c.prepareStatement("""
                SELECT stats.version_token, stats.row_count, stats.data_size, stats.source_work_units
                  FROM table_control_statistics stats JOIN table_control_registry t USING(table_id)
                 WHERE t.catalog_name='lake' AND t.schema_name='db' AND t.table_name='docs'
                   AND t.format='PAIMON' AND t.format_table_uuid=? AND t.format_location=? AND t.state='ACTIVE'
                """)) {
            lookup.setString(1, publication.root().tableUuid().toString());
            lookup.setString(2, publication.root().scope().tableRoot());
            try (var record = lookup.executeQuery()) {
                assertThat(record.next()).isTrue();
                assertThat(record.getString("version_token")).isEqualTo(PaimonCompactionAuthority.version(
                        publication).token());
                assertThat(record.getLong("row_count")).isEqualTo(rows);
                assertThat(record.getLong("data_size")).isEqualTo(bytes);
                assertThat(record.getLong("source_work_units")).isEqualTo(files);
                assertThat(record.next()).isFalse();
            }
        }
        return bytes;
    }

    private static void verifyFixedBudget(javax.sql.DataSource db, java.util.UUID run, long input, long output)
            throws java.sql.SQLException {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT (g#>>'{scope,bucket}')::int AS bucket, (g->>'inputFiles')::int AS files,
                       (g->>'inputBytes')::bigint AS bytes, (g->>'workingSetBytes')::bigint AS working,
                       (p.page_content#>>'{cursor,plan,budget,maxInputFilesPerGroup}')::int AS file_limit,
                       (p.page_content#>>'{cursor,plan,budget,maxInputBytesPerGroup}')::bigint AS byte_limit,
                       (p.page_content#>>'{cursor,plan,budget,maxWorkingSetBytesPerGroup}')::bigint AS work_limit,
                       (p.page_content#>>'{cursor,plan,budget,maxOutputFilesPerGroup}')::int AS output_files,
                       (p.page_content#>>'{cursor,plan,budget,maxOutputBytesPerGroup}')::bigint AS output_limit,
                       a.output_bytes, a.output_file_count
                  FROM compaction_pages p
                  JOIN table_control_maintenance_run r USING(run_id)
                 CROSS JOIN LATERAL jsonb_array_elements(p.page_content->'groups') AS entries(g)
                  JOIN compaction_group_attempts a ON a.run_id=p.run_id AND a.page_ordinal=p.page_ordinal
                    AND a.group_ordinal=(g->>'ordinal')::bigint
                    AND a.input_inventory_sha256=(g->>'inputInventorySha256')
                 WHERE p.run_id=? AND p.settled_at IS NOT NULL AND a.settled_at IS NOT NULL
                   AND p.page_content#>>'{cursor,plan,budget,maxInputFilesPerGroup}'=
                       r.details->>'compaction_input_files'
                   AND p.page_content#>>'{cursor,plan,budget,maxInputBytesPerGroup}'=
                       r.details->>'compaction_input_bytes'
                   AND p.page_content#>>'{cursor,plan,budget,maxWorkingSetBytesPerGroup}'=
                       r.details->>'compaction_working_bytes'
                   AND p.page_content#>>'{cursor,plan,budget,maxOutputFilesPerGroup}'=
                       r.details->>'compaction_output_files'
                   AND p.page_content#>>'{cursor,plan,budget,maxOutputBytesPerGroup}'=
                       r.details->>'compaction_output_bytes'
                """)) {
            query.setObject(1, run);
            var buckets = new ArrayList<Integer>();
            long read = 0;
            long written = 0;
            try (var groups = query.executeQuery()) {
                while (groups.next()) {
                    buckets.add(groups.getInt("bucket"));
                    assertThat(groups.wasNull()).isFalse();
                    assertThat(groups.getInt("files")).isEqualTo(2);
                    assertThat(groups.getInt("file_limit")).isEqualTo(2);
                    assertThat(groups.getLong("byte_limit")).isEqualTo(16L << 20);
                    assertThat(groups.getLong("work_limit")).isEqualTo(512L << 20);
                    assertThat(groups.getInt("output_files")).isEqualTo(8);
                    assertThat(groups.getLong("output_limit")).isEqualTo(16L << 20);
                    assertThat(groups.getLong("bytes")).isBetween(1L, groups.getLong("byte_limit"));
                    assertThat(groups.getLong("working")).isBetween(groups.getLong("bytes"),
                            groups.getLong("work_limit"));
                    assertThat(groups.getInt("output_file_count")).isOne();
                    assertThat(groups.getLong("output_bytes")).isBetween(1L, groups.getLong("output_limit"));
                    read = Math.addExact(read, groups.getLong("bytes"));
                    written = Math.addExact(written, groups.getLong("output_bytes"));
                }
            }
            assertThat(buckets).containsExactlyInAnyOrder(0, 0, 1, 1);
            assertThat(read).isEqualTo(input);
            assertThat(written).isEqualTo(output);
        }
    }

    private static void appendBatch(java.sql.Statement sql, int batch) throws java.sql.SQLException {
        var values = new java.util.StringJoiner(",");
        for (int id = 1; id <= 16; id++) values.add("(" + id + "," + (16 * batch + id) + ")");
        sql.execute("INSERT INTO " + TABLE + " VALUES " + values);
    }

    private static void verifyAppendRows(java.sql.Statement sql, javax.sql.DataSource db,
            PaimonRetainedPublication publication, int expected) throws Exception {
        assertThat(Published.acceptedSdkSnapshot(db, publication).totalRecordCount()).isEqualTo((long) expected);
        var sdk = Published.readAcceptedRows(db, publication).stream()
                .sorted(java.util.Comparator.comparingLong(row -> row.getLong("payload"))).toList();
        assertThat(sdk).hasSize(expected);
        try (var rows = sql.executeQuery("SELECT id, payload FROM " + TABLE + " FOR VERSION AS OF "
                + publication.snapshot() + " ORDER BY payload")) {
            for (int i = 0; i < expected; i++) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong("id")).isEqualTo(i % 16 + 1L).isEqualTo(sdk.get(i).getLong("id"));
                assertThat(rows.getLong("payload")).isEqualTo(i + 1L).isEqualTo(sdk.get(i).getLong("payload"));
            }
            assertThat(rows.next()).isFalse();
        }
    }

    private static void verifyMow(IndependentLocalProcesses processes) throws Exception {
        processes.command(create("lake", ",'write-only'='true','deletion-vectors.enabled'='true',"
                + "'deletion-vectors.merge-on-read'='false'"), FLIGHT);
        var db = processes.metadataDataSource();
        var catalog = new PostgresCatalogDeploymentRepository(db)
                .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration();
        var serving = new JdbcPaimonServingCatalog(db, catalog.deployment());
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            var expected = new java.util.Random(161).longs(128, 1, Long.MAX_VALUE).toArray();
            var values = new java.util.StringJoiner(",");
            for (int i = 0; i < expected.length; i++) values.add("(" + (i + 1) + "," + expected[i] + ")");
            sql.execute("INSERT INTO " + TABLE + " VALUES " + values);
            var pending = head(serving);
            verifyStatistics(sql, pending, 0);
            verifySdk(db, pending);
            verifyRows(sql, TABLE, pending.snapshot());
            var first = compactMow(sql, db, serving, pending, 1);
            verifyStatistics(sql, first, expected.length);
            verifySdk(db, first, expected);
            verifyRows(sql, TABLE, first.snapshot(), expected);
            sql.execute("INSERT INTO " + TABLE + " VALUES (1, 30)");
            var second = head(serving);
            verifyStatistics(sql, second, expected.length);
            verifySdk(db, second, expected);
            verifyRows(sql, TABLE, second.snapshot(), expected);
            var indexed = compactMow(sql, db, serving, second, 2);
            var updated = expected.clone();
            updated[0] = 30;
            Published.verifyDeletionVector(db, indexed);
            verifyStatistics(sql, indexed, updated.length);
            verifySdk(db, indexed, updated);
            verifyRows(sql, TABLE, indexed.snapshot(), updated);
            var rewritten = compactMow(sql, db, serving, indexed, 2);
            verifyStatistics(sql, rewritten, updated.length);
            verifySdk(db, rewritten, updated);
            verifyRows(sql, TABLE, rewritten.snapshot(), updated);
            Published.verifyDeletionVector(db, indexed);
            verifyRows(sql, TABLE, indexed.snapshot(), updated);
            verifySdk(db, first, expected);
            verifyRows(sql, TABLE, first.snapshot(), expected);
            verifyRows(sql, TABLE, pending.snapshot());
        }
    }

    private static long verifyStatistics(java.sql.Statement sql, PaimonRetainedPublication publication,
            long visible) throws java.sql.SQLException {
        try (var result = sql.executeQuery("ANALYZE TABLE " + TABLE)) {
            assertThat(result.next()).isTrue();
            assertThat(result.getString("version_token"))
                    .isEqualTo(PaimonCompactionAuthority.version(publication).token());
            assertThat(result.getLong("row_count")).isEqualTo(visible);
            assertThat(result.wasNull()).isFalse();
            long bytes = result.getLong("data_size");
            assertThat(result.wasNull()).isFalse();
            if (visible == 0) assertThat(bytes).isZero();
            else assertThat(bytes).isPositive();
            assertThat(result.next()).isFalse();
            return bytes;
        }
    }

    private static PaimonRetainedPublication compactMow(java.sql.Statement sql, javax.sql.DataSource db,
            JdbcPaimonServingCatalog serving, PaimonRetainedPublication before, int files) throws Exception {
        try (var receipt = sql.executeQuery("COMPACT " + TABLE)) {
            assertThat(receipt.next()).isTrue();
            var run = java.util.UUID.fromString(receipt.getString("task_id"));
            assertThat(receipt.getLong("files_compacted")).isEqualTo(files);
            long outputs = receipt.getLong("files_produced");
            assertThat(outputs).isPositive();
            assertThat(receipt.next()).isFalse();
            var after = head(serving);
            assertThat(after.snapshot()).isGreaterThan(before.snapshot());
            var snapshot = Published.acceptedSdkSnapshot(db, after);
            assertThat(snapshot.id()).isEqualTo(after.snapshot());
            assertThat(snapshot.commitKind().name()).isEqualTo("COMPACT");
            verifyPublication(db, before, after, run, outputs);
            return after;
        }
    }

    private static String create(String catalogName) {
        return create(catalogName, "");
    }

    private static String create(String catalogName, String options) {
        return "CREATE TABLE " + catalogName + ".db.docs (id BIGINT, payload BIGINT,"
                + " PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet',"
                + "'manifest.merge-min-count'='1000','bucket'='1'" + options + ")";
    }

    static java.nio.file.Path unqualifiedCreate(IndependentLocalProcesses processes, java.nio.file.Path reports,
            String catalogName) throws Exception {
        java.sql.SQLException refusal;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            refusal = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                    () -> sql.execute(create(catalogName)));
            assertThat(refusal.getMessage()).contains("createTable not supported");
        }
        // Private launcher fixture only. This report is never used for production acceptance.
        return java.nio.file.Files.writeString(reports.resolve("unqualified-create.txt"), refusal.getMessage());
    }

    static java.util.UUID verifyRewrite(IndependentLocalProcesses processes, String catalogName, boolean mutations,
            CyclicBarrier ready) throws Exception {
        String table = catalogName + ".db.docs";
        processes.command(create(catalogName), FLIGHT);
        var db = processes.metadataDataSource();
        var catalog = new PostgresCatalogDeploymentRepository(db)
                .getCatalogDescriptor(catalogName).orElseThrow().sourceDeclaration();
        var serving = new JdbcPaimonServingCatalog(db, catalog.deployment());
        processes.command("INSERT INTO " + table + " VALUES (1, 10), (2, 20)", FLIGHT);
        var first = head(serving);
        processes.command("INSERT INTO " + table + " VALUES (1, 30), (3, 40)", FLIGHT);
        var before = head(serving);
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            verifyRows(sql, table, before.snapshot(), 30, 20, 40);
            if (mutations) {
                assertThat(before.root().schemaId()).isZero();
                org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                        () -> sql.execute("ALTER TABLE " + table + " ADD COLUMN score BIGINT DEFAULT 0"));
                assertThat(head(serving)).isEqualTo(before);
                requireNoSchemaClaim(db);
                verifyStatistics(sql, before, -1);
            }
            java.util.UUID run;
            ready.await(60, TimeUnit.SECONDS);
            try (var receipt = sql.executeQuery("COMPACT " + table)) {
                assertThat(receipt.next()).isTrue();
                run = java.util.UUID.fromString(receipt.getString("task_id"));
                assertThat(receipt.getLong("files_compacted")).isEqualTo(2);
                assertThat(receipt.getLong("files_produced")).isEqualTo(1);
                assertThat(receipt.next()).isFalse();
            }
            var after = head(serving);
            assertThat(after.snapshot()).isGreaterThan(before.snapshot());
            var snapshot = Published.acceptedSdkSnapshot(db, after);
            assertThat(snapshot.id()).isEqualTo(after.snapshot());
            assertThat(snapshot.commitKind().name()).isEqualTo("COMPACT");
            assertThat(snapshot.totalRecordCount()).isEqualTo(3);
            verifySdk(db, first, 10, 20);
            verifySdk(db, before, 30, 20, 40);
            verifySdk(db, after, 30, 20, 40);
            verifyRows(sql, table, first.snapshot(), 10, 20);
            verifyRows(sql, table, before.snapshot(), 30, 20, 40);
            verifyRows(sql, table, after.snapshot(), 30, 20, 40);
            verifyPublication(db, before, after, run, 1L);
            if (mutations) {
                verifyStatistics(sql, after, 3);
                verifyMutations(sql, serving, db, after);
            }
            return run;
        }
    }

    private static PaimonRetainedPublication head(JdbcPaimonServingCatalog serving) {
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
        return serving.select(key, OptionalLong.empty()).orElseThrow().publication();
    }

    private static void verifyMutations(java.sql.Statement sql, JdbcPaimonServingCatalog serving,
            javax.sql.DataSource db, PaimonRetainedPublication compacted) throws Exception {
        sql.execute("DELETE FROM " + TABLE + " WHERE id=3");
        var deleted = head(serving);
        assertThat(deleted.snapshot()).isGreaterThan(compacted.snapshot());
        verifyRows(sql, TABLE, deleted.snapshot(), 30, 20);
        verifySdk(db, deleted, 30, 20);
        sql.execute("CREATE TABLE lake.db.changes (id BIGINT, payload BIGINT,"
                + " PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet','bucket'='1')");
        sql.execute("INSERT INTO lake.db.changes VALUES (2, 50), (3, 60)");
        sql.execute("MERGE INTO " + TABLE + " t USING lake.db.changes s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET payload = s.payload "
                + "WHEN NOT MATCHED THEN INSERT (id, payload) VALUES (s.id, s.payload)");
        var merged = head(serving);
        assertThat(merged.snapshot()).isGreaterThan(deleted.snapshot());
        verifyRows(sql, TABLE, merged.snapshot(), 30, 50, 60);
        verifySdk(db, merged, 30, 50, 60);
        verifyRows(sql, TABLE, deleted.snapshot(), 30, 20);
        verifyRows(sql, TABLE, compacted.snapshot(), 30, 20, 40);
        org.slf4j.LoggerFactory.getLogger(IndependentPaimonCompactionE2ETest.class).info(
                "Paimon mutations delete={} deleteMembership={} merge={} mergeMembership={}",
                deleted.revision(), deleted.membershipSha256(), merged.revision(), merged.membershipSha256());
    }

    static void verifyPublication(javax.sql.DataSource db, PaimonRetainedPublication before,
            PaimonRetainedPublication after, java.util.UUID run, long outputs) throws java.sql.SQLException {
        verifyPublication(db, before, after, run, outputs, 1);
    }

    private static void verifyPublication(javax.sql.DataSource db, PaimonRetainedPublication before,
            PaimonRetainedPublication after, java.util.UUID run, long outputs, int groups)
            throws java.sql.SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT a.run_id, i.task_id, i.worker_id, i.drained_at, s.sealed_at, s.output_file_count,
                       s.output_bytes, r.state
                  FROM paimon_compaction_admissions a
                  JOIN table_control_maintenance_run r ON r.run_id=a.run_id
                  JOIN compaction_group_worker_issuances i ON i.run_id=a.run_id
                  JOIN paimon_compaction_stage_executions s ON s.issuance_event=i.issuance_event_id
                       AND s.fingerprint=a.fingerprint
                 WHERE a.parent_fingerprint=?
                """)) {
            statement.setString(1, before.fingerprint());
            try (var rows = statement.executeQuery()) {
                var tasks = new java.util.HashSet<String>();
                while (rows.next()) {
                    assertThat(tasks.add(rows.getString("task_id"))).isTrue();
                    assertThat(rows.getObject("run_id", java.util.UUID.class)).isEqualTo(run);
                    assertThat(rows.getString("state")).isEqualTo("SUCCEEDED");
                    assertThat(rows.getString("worker_id")).isIn("local-worker-1", "local-worker-2");
                    assertThat(rows.getTimestamp("drained_at")).isNotNull();
                    assertThat(rows.getTimestamp("sealed_at")).isNotNull();
                    assertThat(rows.getLong("output_file_count")).isEqualTo(outputs);
                    assertThat(rows.getLong("output_bytes")).isPositive();
                    org.slf4j.LoggerFactory.getLogger(IndependentPaimonCompactionE2ETest.class).info(
                            "Paimon COMPACT run={} task={} worker={} revision={} before={} after={}"
                                    + " request={} membership={}",
                            rows.getString("run_id"), rows.getString("task_id"), rows.getString("worker_id"),
                            after.revision(), before.snapshot(), after.snapshot(), after.requestSha256(),
                            after.membershipSha256());
                }
                assertThat(tasks).hasSize(groups);
            }
        }
    }

    private static void verifySdk(javax.sql.DataSource db, PaimonRetainedPublication publication, long... expected)
            throws Exception {
        var rows = Published.readAcceptedRows(db, publication).stream()
                .sorted(java.util.Comparator.comparingLong(row -> row.getLong("id"))).toList();
        assertThat(rows).hasSize(expected.length);
        for (int i = 0; i < expected.length; i++) {
            assertThat(rows.get(i).getLong("id")).isEqualTo(i + 1L);
            assertThat(rows.get(i).getLong("payload")).isEqualTo(expected[i]);
        }
    }

    private static void verifyRows(java.sql.Statement sql, String table, long snapshot, long... expected)
            throws Exception {
        try (var rows = sql.executeQuery("SELECT id, payload FROM " + table + " FOR VERSION AS OF "
                + snapshot + " ORDER BY id")) {
            for (int index = 0; index < expected.length; index++) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong("id")).isEqualTo(index + 1);
                assertThat(rows.getLong("payload")).isEqualTo(expected[index]);
            }
            assertThat(rows.next()).isFalse();
        }
    }
}
