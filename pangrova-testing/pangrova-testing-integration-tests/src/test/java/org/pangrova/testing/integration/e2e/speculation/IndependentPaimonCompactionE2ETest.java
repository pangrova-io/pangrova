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
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    interface CatalogScenario {
        void run(IndependentLocalProcesses processes, S3Client objects) throws Exception;
    }

    static void withVersionedCatalog(Path reports, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, false, scenario);
    }

    private static final String INDEX_ROOT = "s3://fixture-bucket/warehouse/indexes";

    private static void withVersionedCatalog(Path reports, boolean scalar, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, scalar, false, scenario);
    }

    static void withSequenceCatalog(Path reports, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports,false,true,IndependentPaimonFixedSequenceE2ETest.CREATE_SEQUENCE,scenario);
    }

    private static void withVersionedCatalog(Path reports, boolean scalar, boolean sequence, CatalogScenario scenario)
            throws Exception {
        withVersionedCatalog(reports, scalar, sequence, null, scenario);
    }

    static void withOriginalPartitionCatalog(Path reports,String sql,java.util.function.Consumer<IndependentLocalProcesses> setup,
            CatalogScenario scenario)throws Exception{
        withVersionedCatalog(reports,false,false,sql,null,setup,scenario);
    }

    static void withFirstReadCatalog(Path reports, String originalTableSql, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, false, false, java.util.Objects.requireNonNull(originalTableSql), scenario);
    }

    private static void withVersionedCatalog(Path reports, boolean scalar, boolean sequence, String firstReadSql,
            CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, scalar, sequence, firstReadSql, null, scenario);
    }

    @FunctionalInterface
    interface TakeoverScenario {
        void run(IndependentLocalProcesses processes, S3Client objects, Path barrier, List<ProcessWorkerHttpRelay> workers) throws Exception;
    }

    static void withSealedSequenceCatalog(Path reports, TakeoverScenario scenario) throws Exception {
        withSealedSequenceCatalog(reports,false,scenario);
    }

    static void withSealedSequenceCatalog(Path reports,boolean failedRetirement,TakeoverScenario scenario) throws Exception {
        var barrier = new java.util.concurrent.atomic.AtomicReference<Path>();
        var targets = List.of(new java.util.concurrent.atomic.AtomicReference<URI>(), new java.util.concurrent.atomic.AtomicReference<URI>());
        try (var first = new ProcessWorkerHttpRelay(targets.get(0)::get);
             var second = new ProcessWorkerHttpRelay(targets.get(1)::get)) {
            var workers = List.of(first, second);
            withVersionedCatalog(reports,false,true,IndependentPaimonFixedSequenceE2ETest.CREATE_SEQUENCE,barrier::set, processes -> {
                    if(failedRetirement) processes.qualifyUnsubmittedPaimon();
                    processes.reports().mapWorkerHttpPorts(worker -> {
                        int number = switch (worker.workerId()) {
                            case "local-worker-1" -> 0;
                            case "local-worker-2" -> 1;
                            default -> throw new IllegalStateException("Unexpected Paimon qualification Worker");
                        };
                        targets.get(number).set(URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                        return workers.get(number).port();
                    }); }, (processes, objects) -> scenario.run(processes, objects,
                            java.util.Objects.requireNonNull(barrier.get()), workers));
        }
    }

    private static void withVersionedCatalog(Path reports, boolean scalar, boolean sequence, String firstReadSql,
            java.util.function.Consumer<Path> barrier, CatalogScenario scenario) throws Exception {
        withVersionedCatalog(reports, scalar, sequence, firstReadSql, barrier, processes -> {}, scenario);
    }

    private static void withVersionedCatalog(Path reports, boolean scalar, boolean sequence, String firstReadSql,
            java.util.function.Consumer<Path> barrier, java.util.function.Consumer<IndependentLocalProcesses> install, CatalogScenario scenario) throws Exception {
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
                install.accept(processes);
                processes.allowCatalog("lake", "db");
                if (firstReadSql == null) processes.enablePaimonMinio();
                else processes.provisionPaimonFirstRead(PaimonQualificationCatalog.minio("lake", "warehouse", endpoint),
                        firstReadSql);
                processes.enableOrdinaryWriteReceipts();
                if (scalar) processes.configureScalarArtifacts(INDEX_ROOT);
                if (barrier != null) barrier.accept(processes.enableCoordinatorQualification(
                        PaimonSealedTakeoverFixtureMain.class, PaimonSealedTakeoverFixtureMain.DIRECTORY,
                        "paimon-sealed-takeover", ProcessMutationFaults.class, PaimonConfirmedPageReplay.class, PaimonLostSkipReply.class, PaimonUnsubmittedBoundary.class,PaimonOriginalCompactionReplies.class));
                processes.startCoordinatorAndFirstWorker();
                if (firstReadSql == null) IndependentPaimonDatasetSnapshotE2ETest.declarePaimonCatalog(processes, endpoint);
                else processes.verifyProvisionedPaimon();
                var signedInput = unqualifiedCreate(processes, reports, "lake");
                if (sequence) processes.enrollPaimonSequence("lake", signedInput, barrier != null);
                else processes.enrollPaimonCompaction("lake", signedInput);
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
            var serving = processes.paimon("lake");
            var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
            var layouts = new ArrayList<Oracle>();
            long previous;
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                var initial = serving.initial(key).orElseThrow();
                var add = "ALTER TABLE " + TABLE + " ADD COLUMN score BIGINT";
                org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                        () -> sql.execute(add + " DEFAULT 0"));
                assertThat(serving.initial(key)).contains(initial);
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
                sql.execute("INSERT INTO " + TABLE + " VALUES (1,30,31),(3,40,41)");
                var mixed = head(serving);
                long firstInput = verifyStatistics(sql, mixed, -1);
                var compacted = compactMow(sql, serving, mixed, 2);
                long firstOutput = verifyStatistics(sql, compacted, 3);
                sql.execute("INSERT INTO " + TABLE + " VALUES (2,50,51),(4,60,61)");
                var appended = head(serving);
                long secondInput = verifyStatistics(sql, appended, -1);
                var finalHead = compactMow(sql, serving, appended, 2);
                long secondOutput = verifyStatistics(sql, finalHead, 4);
                previous = appended.snapshot();
                var old = List.of(31L, 21L, 41L);
                var latest = List.of(31L, 51L, 41L, 61L);
                var expected = List.of(List.of(11L, 21L), old, old, latest, latest);
                var publications = List.of(first, mixed, compacted, appended, finalHead);
                requireImmutableSchemaReceipt(serving, first);
                var schema = originalSchema(serving, first, evolved.seed(), objects);
                // New reads must not resolve the mutable key, even on the first historical publication.
                var changed = objects.putObject(r -> r.bucket("fixture-bucket").key(schema.key()),
                        software.amazon.awssdk.core.sync.RequestBody.fromString("wrong schema"));
                assertThat(changed.versionId()).isNotBlank().isNotEqualTo(schema.version());
                for (int i = 0; i < publications.size(); i++) {
                    var publication = publications.get(i);
                    assertThat(publication.root()).isEqualTo(evolved.root());
                    assertThat(originalSchema(serving, publication, evolved.seed(), objects)).isEqualTo(schema);
                    var selected = serving.select(key, OptionalLong.of(publication.snapshot())).orElseThrow();
                    assertThat(selected.publication()).isEqualTo(publication);
                    assertThat(selected.seed()).isEqualTo(evolved.seed());
                    requirePublicSchema(serving, publication, initial.seed().fingerprint());
                    var snapshot = serving.snapshot(publication);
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
            var serving = processes.paimon("lake");
            var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
            var initial = serving.initial(key).orElseThrow();
            PaimonRetainedPublication mixed;
            Oracle old;
            Oracle current;
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                sql.execute("INSERT INTO " + TABLE + " VALUES (1,10),(2,20)");
                var first = head(serving);
                assertThat(first.root()).isEqualTo(initial.root());
                var original = originalSchema(serving, first, initial.seed(), objects);
                var add = "ALTER TABLE " + TABLE + " ADD COLUMN score BIGINT";
                org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                        () -> sql.execute(add + " DEFAULT 0"));
                assertThat(head(serving)).isEqualTo(first);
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
                var compact = compactMow(sql, serving, mixed, 2);
                var after = verifyStatistics(sql, compact, 3);
                assertThat(compact.root()).isEqualTo(mixed.root());
                assertThat(originalSchema(serving, compact, next, objects))
                        .isEqualTo(originalSchema(serving, mixed, next, objects));
                assertThat(originalSchema(serving, first, initial.seed(), objects)).isEqualTo(original);
                requirePublicSchema(serving, first, next.fingerprint());
                requirePublicSchema(serving, mixed, initial.seed().fingerprint());
                requireImmutableSchemaReceipt(serving, first);
                var prior = serving.select(key, OptionalLong.of(first.snapshot())).orElseThrow();
                assertThat(prior.seed()).isEqualTo(initial.seed());
                assertThat(prior.pendingAddition()).isEmpty();
                verifyRows(sql, TABLE, first.snapshot(), 10, 20);
                verifyAddedSchema(provenMirror(serving, objects, reports, first), first, true);
                old = verifyAddedSchema(provenMirror(serving, objects, reports, mixed), mixed, false);
                current = verifyAddedSchema(provenMirror(serving, objects, reports, compact), compact, false);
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

    private static SdkMirror provenMirror(ProcessPaimonCatalog serving, S3Client objects,
            Path reports, PaimonRetainedPublication publication) throws Exception {
        var snapshot = serving.snapshot(publication);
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

    private static void requireImmutableSchemaReceipt(ProcessPaimonCatalog serving,
            PaimonRetainedPublication publication) {
        var original = serving.original(publication);
        assertThatThrownBy(() -> original.members().clear()).isInstanceOf(UnsupportedOperationException.class);
        var request = original.request().original().requestWire();
        request[0] ^= 1;
        assertThat(serving.original(publication)).isEqualTo(original);
        assertThat(original.request().original().requestWire()).isNotEqualTo(request);
    }

    private static LookupFile originalSchema(ProcessPaimonCatalog serving, PaimonRetainedPublication publication,
            org.pangrova.protocol.catalog.PaimonInitialSchema seed, S3Client objects) throws Exception {
        var accepted = serving.original(publication);
        var receipts = accepted.members().stream().filter(entry -> entry.uri().equals(seed.objectUri())).toList();
        assertThat(receipts).hasSize(1);
        var member = receipts.get(0);
        assertThat(member.sha256()).isEqualTo(seed.sha256());
        assertThat(member.uri()).isEqualTo(org.pangrova.protocol.catalog.PaimonInitialSchema.expectedUri(
                publication.root().scope().tableRoot(), publication.root().schemaId()));
        assertThat(seed.fingerprint()).isEqualTo(publication.root().schemaFingerprint());
        var key = URI.create(seed.objectUri()).getRawPath().substring(1);
        var version = member.version();
        assertThat(version).isNotBlank().isNotEqualTo("null");
        var original = objects.getObjectAsBytes(r -> r.bucket("fixture-bucket").key(key).versionId(version));
        assertThat(original.response().versionId()).isEqualTo(version);
        assertThat(original.asByteArray()).isEqualTo(seed.wire());
        return new LookupFile(key, version);
    }

    private static void requirePublicSchema(ProcessPaimonCatalog serving, PaimonRetainedPublication publication,
            String prior) {
        var root = publication.root();
        var key = new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table()));
        var selected = serving.select(key, OptionalLong.of(publication.snapshot())).orElseThrow();
        assertThat(selected.publication()).isEqualTo(publication);
        assertThat(selected.seed().fingerprint()).isEqualTo(root.schemaFingerprint()).isNotEqualTo(prior);
        var changed = new PaimonRetainedPublication.Root(root.deployment(), root.tenant(), root.tableUuid(),
                root.branch(), root.schema(), root.table(), root.scope(), root.schemaId(), prior);
        var forged = new PaimonRetainedPublication(changed, publication.revision(), publication.snapshot(),
                publication.fingerprint(), publication.requestSha256(), publication.membershipSha256(),
                publication.memberCount());
        assertThatThrownBy(() -> serving.original(forged)).isInstanceOf(SecurityException.class);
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
        var serving = processes.paimon("lake");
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
        var old = lookupOracle(serving, objects, reports, first, serving.snapshot(first));
        var latest = lookupOracle(serving, objects, reports, current, serving.snapshot(current));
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

    private static void verifyLookupCompaction(IndependentLocalProcesses processes, ProcessPaimonCatalog serving,
            S3Client objects, Path reports, PaimonRetainedPublication pending, LookupOracle initial,
            SourceTableKey key) throws Exception {
        var report = Files.writeString(reports.resolve("lookup-source.txt"),
                pending.fingerprint() + " " + initial);
        processes.enrollPaimonLookup("lake", report, pending.root());
        PaimonRetainedPublication base;
        PaimonRetainedPublication updated;
        long baseBytes;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            assertThat(verifyStatistics(sql, pending, -1)).isEqualTo(initial.dataBytes());
            base = compactMow(sql, serving, pending, 2);
            baseBytes = verifyStatistics(sql, base, initial.rows().size());
            assertThat(serving.snapshot(base).changelogManifestList()).isNotNull();
            sql.execute("INSERT INTO " + TABLE + " VALUES (1, 5555)");
            var appended = head(serving);
            assertThat(appended.snapshot()).isGreaterThan(base.snapshot());
            verifyStatistics(sql, appended, -1);
            updated = compactMow(sql, serving, appended, 2);
        }
        var current = serving.select(key, OptionalLong.empty()).orElseThrow();
        assertThat(current.publication()).isEqualTo(updated);
        var snapshot = serving.snapshot(updated);
        assertThat(snapshot.changelogManifestList()).isNotNull();
        assertThat(snapshot.indexManifest()).isNotNull();
        var original = lookupOracle(serving, objects, reports, base, serving.snapshot(base));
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

    private static SdkMirror mirror(ProcessPaimonCatalog serving, S3Client objects, Path reports,
            PaimonRetainedPublication publication, org.apache.paimon.Snapshot snapshot) throws Exception {
        var warehouse = Files.createTempDirectory(reports, "lookup-");
        var table = warehouse.resolve("default.db/docs");
        var prefix = publication.root().scope().tableRoot() + "/";
        var data = new ArrayList<LookupFile>();
        var indexes = new ArrayList<LookupFile>();
        String manifest = snapshot.indexManifest() == null ? snapshot.deltaManifestList() : snapshot.indexManifest();
        LookupFile receipt = null;
        var observed = serving.original(publication);
        try {
            var receipts = observed.members();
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
        } finally {
            assertThat(serving.original(publication)).isEqualTo(observed);
        }
        Files.createDirectories(table.resolve("snapshot"));
        Files.writeString(table.resolve("snapshot/snapshot-" + snapshot.id()),
                org.apache.paimon.utils.JsonSerdeUtil.toJson(snapshot));
        var options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        assertThat(receipt).isNotNull();
        return new SdkMirror(options, List.copyOf(data), List.copyOf(indexes), receipt);
    }

    private static LookupOracle lookupOracle(ProcessPaimonCatalog serving, S3Client objects, Path reports,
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
            var serving = processes.paimon("lake");
            var config = serving.declaration().properties();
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
                verifyAppendRows(sql, serving, selected, 32);
            }
            var copy = provenMirror(serving, objects, reports, selected);
            Map<String, List<Long>> keys;
            try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(copy.options()))) {
                var table = (FileStoreTable) catalog.getTable(Identifier.create("default", "docs"));
                keys = PaimonScalarIndexAssertions.sdkKeys(table, selected.snapshot());
                assertThat(keys).hasSize(4);
            }
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                sql.execute("CREATE INDEX idx_append_id ON " + TABLE + " (id) USING BTREE FORCE");
            }
            var publication = PaimonScalarIndexAssertions.awaitPublication(serving, selected, root, keys);
            long pid = processes.coordinatorPid();
            processes.restartStageCoordinatorKeepingWorkers(() -> {});
            assertThat(processes.coordinatorPid()).isNotEqualTo(pid);
            assertThat(PaimonScalarIndexAssertions.awaitPublication(serving, selected, root, keys)).isEqualTo(publication);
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
                verifyAppendRows(sql, serving, initial, 16);
                sql.execute("DROP INDEX idx_append_id ON " + TABLE);
                verifyAppendRows(sql, serving, selected, 32);
            }
            PaimonScalarIndexAssertions.verifyReleased(serving, publication);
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
                processes.enablePaimonMinio();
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
        var serving = processes.paimon("lake");
        PaimonRetainedPublication before;
        Oracle initial;
        Oracle latest;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            // Each batch uses both buckets. Four files per bucket exceed the two-file group grant.
            for (int batch = 0; batch < 4; batch++) appendBatch(sql, batch);
            before = head(serving);
            verifyAppendRows(sql, serving, before, 64);
            initial = appendLayout(provenMirror(serving, objects, reports, before), before);
            // A mutable same-key replacement cannot satisfy the accepted manifest-list receipt.
            var replaced = objects.putObject(r -> r.bucket("fixture-bucket").key(initial.manifestKey()),
                    software.amazon.awssdk.core.sync.RequestBody.fromString("not an accepted manifest list"));
            assertThat(replaced.versionId()).isNotBlank().isNotEqualTo(initial.manifestVersion());
            long inputBytes = verifyAppendStatistics(sql, serving, before, initial, 8, 64);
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
            assertThat(serving.snapshot(rewritten).commitKind().name()).isEqualTo("COMPACT");
            verifyPublication(serving, before, rewritten, run, 1, 4);
            var compacted = appendLayout(provenMirror(serving, objects, reports, rewritten), rewritten);
            long outputBytes = verifyAppendStatistics(sql, serving, rewritten, compacted, 4, 64);
            verifyFixedBudget(serving, before, rewritten, run, inputBytes, outputBytes);
            assertThat(compacted.files()).doesNotContainAnyElementsOf(initial.files());
            verifyAppendRows(sql, serving, rewritten, 64);
            appendBatch(sql, 4);
            var finalHead = head(serving);
            assertThat(finalHead.snapshot()).isGreaterThan(rewritten.snapshot());
            verifyAppendRows(sql, serving, finalHead, 80);
            latest = appendLayout(provenMirror(serving, objects, reports, finalHead), finalHead);
            verifyAppendStatistics(sql, serving, finalHead, latest, 6, 80);
            assertThat(latest.files()).containsAll(compacted.files());
            verifyAppendRows(sql, serving, rewritten, 64);
            verifyAppendRows(sql, serving, before, 64);
            assertThat(head(serving)).isEqualTo(finalHead);
        }
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
        IndependentPaimonDatasetSnapshotE2ETest.verifyManifestRelations(processes,
                serving.select(key, OptionalLong.empty()).orElseThrow(), reports, before.snapshot(), initial, latest);
    }

    static Options exactMirror(ProcessPaimonCatalog catalog, S3Client objects, Path directory,
            PaimonRetainedPublication publication) throws Exception {
        return provenMirror(catalog, objects, directory, publication).options();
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

    private static long verifyAppendStatistics(java.sql.Statement sql, ProcessPaimonCatalog serving,
            PaimonRetainedPublication publication, Oracle layout, int files, long rows) throws Exception {
        long bytes = verifyStatistics(sql, publication, rows);
        requireLayout(layout, files, rows, bytes);
        var current = head(serving);
        assertThat(current).isEqualTo(publication);
        var members = serving.original(current).members().stream()
                .filter(member -> member.uri().endsWith(".parquet")).toList();
        assertThat(members).hasSize(files);
        assertThat(members.stream().mapToLong(file -> file.bytes()).sum()).isEqualTo(bytes);
        assertThat(serving.snapshot(current).totalRecordCount()).isEqualTo(rows);
        return bytes;
    }

    private static void verifyFixedBudget(ProcessPaimonCatalog serving, PaimonRetainedPublication before,
            PaimonRetainedPublication after, java.util.UUID run, long input, long output) throws Exception {
        var buckets = new ArrayList<Integer>();
        long read = 0;
        long written = 0;
        for (var page : serving.pages(before, after, run)) {
            var budget = page.plan().cursor().plan().budget();
            assertThat(budget.maxInputFilesPerGroup()).isEqualTo(2);
            assertThat(budget.maxInputBytesPerGroup()).isEqualTo(16L << 20);
            assertThat(budget.maxWorkingSetBytesPerGroup()).isEqualTo(512L << 20);
            assertThat(budget.maxOutputFilesPerGroup()).isEqualTo(8);
            assertThat(budget.maxOutputBytesPerGroup()).isEqualTo(16L << 20);
            for (int i = 0; i < page.groups().size(); i++) {
                var group = page.plan().groups().get(i);
                var result = page.groups().get(i).receipt();
                buckets.add(group.scope().bucket().orElseThrow());
                assertThat(group.inputFiles()).isEqualTo(2);
                assertThat(group.inputBytes()).isBetween(1L, budget.maxInputBytesPerGroup());
                assertThat(group.workingSetBytes()).isBetween(group.inputBytes(), budget.maxWorkingSetBytesPerGroup());
                assertThat(result.outputFiles()).isOne();
                assertThat(result.outputBytes()).isBetween(1L, budget.maxOutputBytesPerGroup());
                read = Math.addExact(read, group.inputBytes());
                written = Math.addExact(written, result.outputBytes());
            }
        }
        assertThat(buckets).containsExactlyInAnyOrder(0, 0, 1, 1);
        assertThat(read).isEqualTo(input);
        assertThat(written).isEqualTo(output);
    }

    private static void appendBatch(java.sql.Statement sql, int batch) throws java.sql.SQLException {
        var values = new java.util.StringJoiner(",");
        for (int id = 1; id <= 16; id++) values.add("(" + id + "," + (16 * batch + id) + ")");
        sql.execute("INSERT INTO " + TABLE + " VALUES " + values);
    }

    private static void verifyAppendRows(java.sql.Statement sql, ProcessPaimonCatalog serving,
            PaimonRetainedPublication publication, int expected) throws Exception {
        assertThat(serving.snapshot(publication).totalRecordCount()).isEqualTo((long) expected);
        var sdk = serving.rows(publication).stream()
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
        var serving = processes.paimon("lake");
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            var expected = new java.util.Random(161).longs(128, 1, Long.MAX_VALUE).toArray();
            var values = new java.util.StringJoiner(",");
            for (int i = 0; i < expected.length; i++) values.add("(" + (i + 1) + "," + expected[i] + ")");
            sql.execute("INSERT INTO " + TABLE + " VALUES " + values);
            var pending = head(serving);
            verifyStatistics(sql, pending, 0);
            verifySdk(serving, pending);
            verifyRows(sql, TABLE, pending.snapshot());
            var first = compactMow(sql, serving, pending, 1);
            verifyStatistics(sql, first, expected.length);
            verifySdk(serving, first, expected);
            verifyRows(sql, TABLE, first.snapshot(), expected);
            sql.execute("INSERT INTO " + TABLE + " VALUES (1, 30)");
            var second = head(serving);
            verifyStatistics(sql, second, expected.length);
            verifySdk(serving, second, expected);
            verifyRows(sql, TABLE, second.snapshot(), expected);
            var indexed = compactMow(sql, serving, second, 2);
            var indexedRun = serving.latestCompact(indexed);
            var updated = expected.clone();
            updated[0] = 30;
            verifyDeletionVector(serving, second, indexed, indexedRun);
            verifyStatistics(sql, indexed, updated.length);
            verifySdk(serving, indexed, updated);
            verifyRows(sql, TABLE, indexed.snapshot(), updated);
            var rewritten = compactMow(sql, serving, indexed, 2);
            verifyStatistics(sql, rewritten, updated.length);
            verifySdk(serving, rewritten, updated);
            verifyRows(sql, TABLE, rewritten.snapshot(), updated);
            verifyDeletionVector(serving, second, indexed, indexedRun);
            verifyRows(sql, TABLE, indexed.snapshot(), updated);
            verifySdk(serving, first, expected);
            verifyRows(sql, TABLE, first.snapshot(), expected);
            verifyRows(sql, TABLE, pending.snapshot());
        }
    }

    private static void verifyDeletionVector(ProcessPaimonCatalog serving, PaimonRetainedPublication before,
            PaimonRetainedPublication after, java.util.UUID run) throws Exception {
        assertThat(serving.snapshot(after).indexManifest()).isNotBlank();
        var groups = serving.pages(before, after, run).stream().flatMap(page -> page.groups().stream()).toList();
        assertThat(groups).hasSize(1);
        var fields = groups.get(0).receipt().receiptReference().split(":", 4);
        assertThat(fields).hasSize(4);
        assertThat(fields[0]).isEqualTo("PMR1");
        var wire = java.nio.ByteBuffer.wrap(java.util.Base64.getDecoder().decode(fields[3]));
        var codec = new org.apache.paimon.table.sink.CommitMessageSerializer();
        assertThat(wire.getInt()).isEqualTo(codec.getVersion());
        var payload = new byte[wire.remaining()];
        wire.get(payload);
        var message = (org.apache.paimon.table.sink.CommitMessageImpl) codec.deserialize(codec.getVersion(), payload);
        var indexes = message.compactIncrement().newIndexFiles();
        assertThat(indexes).hasSize(1);
        var index = indexes.get(0);
        var uri = after.root().scope().tableRoot() + "/index/" + index.fileName();
        assertThat(serving.original(after).members().stream().filter(item -> item.uri().equals(uri)))
                .singleElement().satisfies(object -> {
                    assertThat(object.version()).isNotBlank();
                    assertThat(object.bytes()).isEqualTo(index.fileSize());
                });
        assertThat(index.dvRanges().values()).singleElement().satisfies(vector -> {
            assertThat(vector.length()).isPositive();
            assertThat(vector.cardinality()).isEqualTo(1L);
        });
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

    private static PaimonRetainedPublication compactMow(java.sql.Statement sql,
            ProcessPaimonCatalog serving, PaimonRetainedPublication before, int files) throws Exception {
        try (var receipt = sql.executeQuery("COMPACT " + TABLE)) {
            assertThat(receipt.next()).isTrue();
            var run = java.util.UUID.fromString(receipt.getString("task_id"));
            assertThat(receipt.getLong("files_compacted")).isEqualTo(files);
            long outputs = receipt.getLong("files_produced");
            assertThat(outputs).isPositive();
            assertThat(receipt.next()).isFalse();
            var after = head(serving);
            assertThat(after.snapshot()).isGreaterThan(before.snapshot());
            var snapshot = serving.snapshot(after);
            assertThat(snapshot.id()).isEqualTo(after.snapshot());
            assertThat(snapshot.commitKind().name()).isEqualTo("COMPACT");
            verifyPublication(serving, before, after, run, outputs);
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
            sql.execute(create(catalogName).replace(".db.docs ", ".db.unauthorized "));
            refusal = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                    () -> sql.execute("INSERT INTO " + catalogName + ".db.unauthorized VALUES (1,11)"));
            assertThat(refusal.getMessage()).containsIgnoringCase("Paimon");
            var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "unauthorized"));
            assertThatThrownBy(() -> processes.sourceDeclaration(catalogName))
                    .isInstanceOf(java.io.IOException.class).hasMessageMatching("Exact catalog lookup failed (403|404)");
            var catalog = processes.originalPaimonInput(catalogName);
            assertThat(catalog.initial(key)).isPresent();
            assertThat(catalog.select(key, OptionalLong.empty())).isEmpty();
        }
        // Private launcher fixture only. This report is never used for production acceptance.
        return java.nio.file.Files.writeString(reports.resolve("unqualified-create.txt"), refusal.getMessage());
    }

    static java.util.UUID verifyRewrite(IndependentLocalProcesses processes, String catalogName, boolean mutations,
            CyclicBarrier ready) throws Exception {
        String table = catalogName + ".db.docs";
        processes.command(create(catalogName), FLIGHT);
        var serving = processes.paimon(catalogName);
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
            var snapshot = serving.snapshot(after);
            assertThat(snapshot.id()).isEqualTo(after.snapshot());
            assertThat(snapshot.commitKind().name()).isEqualTo("COMPACT");
            assertThat(snapshot.totalRecordCount()).isEqualTo(3);
            verifySdk(serving, first, 10, 20);
            verifySdk(serving, before, 30, 20, 40);
            verifySdk(serving, after, 30, 20, 40);
            verifyRows(sql, table, first.snapshot(), 10, 20);
            verifyRows(sql, table, before.snapshot(), 30, 20, 40);
            verifyRows(sql, table, after.snapshot(), 30, 20, 40);
            verifyPublication(serving, before, after, run, 1L);
            if (mutations) {
                verifyStatistics(sql, after, 3);
                verifyMutations(sql, serving, after);
            }
            return run;
        }
    }

    private static PaimonRetainedPublication head(ProcessPaimonCatalog serving) {
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
        return serving.select(key, OptionalLong.empty()).orElseThrow().publication();
    }

    private static void verifyMutations(java.sql.Statement sql, ProcessPaimonCatalog serving, PaimonRetainedPublication compacted) throws Exception {
        sql.execute("DELETE FROM " + TABLE + " WHERE id=3");
        var deleted = head(serving);
        assertThat(deleted.snapshot()).isGreaterThan(compacted.snapshot());
        verifyRows(sql, TABLE, deleted.snapshot(), 30, 20);
        verifySdk(serving, deleted, 30, 20);
        sql.execute("CREATE TABLE lake.db.changes (id BIGINT, payload BIGINT,"
                + " PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet','bucket'='1')");
        sql.execute("INSERT INTO lake.db.changes VALUES (2, 50), (3, 60)");
        sql.execute("MERGE INTO " + TABLE + " t USING lake.db.changes s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET payload = s.payload "
                + "WHEN NOT MATCHED THEN INSERT (id, payload) VALUES (s.id, s.payload)");
        var merged = head(serving);
        assertThat(merged.snapshot()).isGreaterThan(deleted.snapshot());
        verifyRows(sql, TABLE, merged.snapshot(), 30, 50, 60);
        verifySdk(serving, merged, 30, 50, 60);
        verifyRows(sql, TABLE, deleted.snapshot(), 30, 20);
        verifyRows(sql, TABLE, compacted.snapshot(), 30, 20, 40);
        org.slf4j.LoggerFactory.getLogger(IndependentPaimonCompactionE2ETest.class).info(
                "Paimon mutations delete={} deleteMembership={} merge={} mergeMembership={}",
                deleted.revision(), deleted.membershipSha256(), merged.revision(), merged.membershipSha256());
    }

    static void verifyPublication(ProcessPaimonCatalog serving, PaimonRetainedPublication before,
            PaimonRetainedPublication after, java.util.UUID run, long outputs) throws Exception {
        verifyPublication(serving, before, after, run, outputs, 1);
    }

    private static void verifyPublication(ProcessPaimonCatalog serving, PaimonRetainedPublication before,
            PaimonRetainedPublication after, java.util.UUID run, long outputs, int groups) throws Exception {
        var tasks = new java.util.HashSet<String>();
        for (var page : serving.pages(before, after, run)) {
            for (var stage : page.groups()) {
                assertThat(tasks.add(stage.task())).isTrue();
                assertThat(stage.worker()).isIn("local-worker-1", "local-worker-2");
                assertThat(stage.receipt().outputFiles()).isEqualTo(Math.toIntExact(outputs));
                assertThat(stage.receipt().outputBytes()).isPositive();
                org.slf4j.LoggerFactory.getLogger(IndependentPaimonCompactionE2ETest.class).info(
                        "Paimon COMPACT run={} task={} worker={} revision={} before={} after={} request={} membership={}",
                        run, stage.task(), stage.worker(), after.revision(), before.snapshot(), after.snapshot(),
                        after.requestSha256(), after.membershipSha256());
            }
        }
        assertThat(tasks).hasSize(groups);
    }

    private static void verifySdk(ProcessPaimonCatalog serving, PaimonRetainedPublication publication, long... expected)
            throws Exception {
        var rows = serving.rows(publication).stream()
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
