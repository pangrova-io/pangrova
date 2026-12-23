package org.pangrova.testing.integration.catalog;

import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.iceberg.IcebergReservedWritePlan;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.iceberg.IcebergWriteCandidate;
import org.pangrova.connector.iceberg.IcebergRetainedFileScan;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergRetainedSnapshots;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.connector.iceberg.IcebergReservedFileIO;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual SDK JDBC pointer, PG journal, physical slot receipts, retained manifests and Parquet. */
public class IcebergJdbcPublicationIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "docs");

    @TempDir Path directory;

    @Test
    void exactJdbcPointerS3() throws Exception {
        fixture(StorageType.S3);
    }

    @Test
    void retainedReadOnlyCapabilitiesFollowOriginalS3Publication() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire ->
                verifyRetainedReadOnlyCapabilities(MigratedPostgres.create(),
                        Files.createDirectory(directory.resolve("spool")), wire));
    }

    static void verifyRetainedReadOnlyCapabilities(DataSource db, Path spool, S3SdkWireFixture.Session wire)
            throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        String root = "s3://fixture-bucket/warehouse/db/docs";
        var winner = draft(root, spool, 7L);
        var first = IcebergWriteObjectAuthorityIntegrationTest.prepareInitial(db, StorageType.S3,
                wire.wire().endpoint(), wire::provider, "none").record(db, List.of(winner.fragment()));
        var base = initialize(db, first, wire::provider, spool);
        upload(first, winner, base.inventory(), wire::provider, spool);
        var published = write(first, base.metadata().metadataFileLocation(), wire::provider, spool);
        var plan = first.plan();
        IcebergCatalogPublication.Retained retained;
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            retained = JdbcIcebergRetainedSnapshots.load(connection, first.declaration(), plan.tenant(),
                    plan.controlTableId(), plan.tableUuid(), published.publishedVersion());
            connection.commit();
        }
        var expected = IcebergRetainedFileScan.plan(retained, first.declaration(), wire::provider);
        assertThat(expected).hasSize(1);
        var pointer = pointer(db);
        wire.wire().allowOrdinaryCurrentReads("warehouse/db/ordinary/");
        int mixedStart = wire.wire().requests().size();
        assertThat(IcebergServingReadFixture.splits(db, first, retained.snapshot(), false)).isEqualTo(expected);
        assertThat(pointer(db)).isEqualTo(pointer);
        var requests = wire.wire().requests();
        var enrolledReads = requests.subList(mixedStart, requests.size()).stream()
                .filter(r -> r.path().startsWith("/fixture-bucket/warehouse/db/docs/"))
                .filter(r -> "GET".equals(r.method()) || "HEAD".equals(r.method())).toList();
        assertThat(enrolledReads).isNotEmpty().allSatisfy(r ->
                assertThat(r.query()).startsWith("versionId=original-version"));
        assertThat(enrolledReads.stream().filter(r -> "GET".equals(r.method()))).isNotEmpty()
                .allSatisfy(r -> assertThat(r.rangeBytes()).isBetween(1L, 8L * 1024 * 1024));
    }

    @Test
    void originalS3SnapshotSplitSourceSurvivesEarlyCloseAndFullReopen() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire ->
                verifyRetainedBatches(MigratedPostgres.create(),
                        Files.createDirectory(directory.resolve("spool")), wire));
    }

    static void verifyRetainedBatches(DataSource db, Path spool, S3SdkWireFixture.Session wire) throws Exception {
        verifyRetainedBatches(db, spool, wire, 2);
    }

    @Test
    void exactMembershipExceedsOneJdbcFetchPage() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire ->
                verifyRetainedBatches(MigratedPostgres.create(),
                        Files.createDirectory(directory.resolve("spool")), wire, 257));
    }

    static void verifyRetainedBatches(DataSource db, Path spool, S3SdkWireFixture.Session wire,
            int fileCount) throws Exception {
        verifyRetainedBatches(db, spool, wire, fileCount, Optional.empty());
    }

    static void verifyRetainedBatches(DataSource db, Path spool, S3SdkWireFixture.Session wire,
            int fileCount, Optional<ActualNativeTaskFixture> nativeRuntime) throws Exception {
        verifyRetainedBatches(db, spool, wire, fileCount, nativeRuntime, false);
    }

    @Test
    void originalRetainedCompactionAtomicSdkPublicationAndReplay() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire ->
                verifyRetainedBatches(MigratedPostgres.create(),
                        Files.createDirectory(directory.resolve("spool")), wire, 2, Optional.empty(), true));
    }

    @Test
    void originalRetainedCompactionCompletesEmptyWorkerPlanAndReopensSameTerminal() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire ->
                verifyRetainedBatches(MigratedPostgres.create(),
                        Files.createDirectory(directory.resolve("spool")), wire, 1, Optional.empty(), true));
    }

    static void verifyRetainedBatches(DataSource db, Path spool, S3SdkWireFixture.Session wire,
            int fileCount, Optional<ActualNativeTaskFixture> nativeRuntime, boolean finishCompaction) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        String root = "s3://fixture-bucket/warehouse/db/docs";
        var drafts = new ArrayList<Draft>(fileCount);
        var values = new Long[fileCount];
        for (int i = 0; i < fileCount; i++) {
            values[i] = 7L + i * 2;
            drafts.add(draft(root, spool, values[i]));
        }
        var sortOrder = nativeRuntime.isPresent()
                ? SortOrder.builderFor(IcebergWriteObjectAuthorityIntegrationTest.SCHEMA).desc("id").build()
                : SortOrder.unsorted();
        var first = IcebergWriteObjectAuthorityIntegrationTest.prepareInitial(db, StorageType.S3,
                wire.wire().endpoint(), wire::provider, "none", sortOrder)
                .record(db, drafts.stream().map(Draft::fragment).toList());
        var base = initialize(db, first, wire::provider, spool);
        try (var io = fileIo(first, wire::provider, spool, base.inventory())) {
            for (var file : drafts) {
                try (var input = Files.newInputStream(file.path());
                     var output = io.newOutputFile(file.file().location()).create()) {
                    input.transferTo(output);
                }
            }
            io.freeze();
        }
        var published = write(first, base.metadata().metadataFileLocation(), wire::provider, spool);
        var plan = first.plan();
        IcebergCatalogPublication.Retained retained;
        var allocation = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
        long beforeLoad = allocation.getCurrentThreadAllocatedBytes();
        long loadStart = System.nanoTime();
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            retained = JdbcIcebergRetainedSnapshots.load(connection, first.declaration(), plan.tenant(),
                    plan.controlTableId(), plan.tableUuid(), published.publishedVersion());
            connection.commit();
        }
        long loadAllocated = allocation.getCurrentThreadAllocatedBytes() - beforeLoad;
        long loadMillis = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - loadStart);
        var expected = IcebergRetainedFileScan.plan(retained, first.declaration(), wire::provider);
        assertThat(expected).hasSize(fileCount);
        var originalPointer = pointer(db);
        int start = wire.wire().requests().size();
        var reopened = IcebergServingReadFixture.streamRetainedBatches(db, first, retained.snapshot(), fileCount > 1);
        assertThat(reopened).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(pointer(db)).isEqualTo(originalPointer);
        var requests = wire.wire().requests();
        var reads = requests.subList(start, requests.size()).stream()
                .filter(r -> r.path().startsWith("/fixture-bucket/warehouse/db/docs/"))
                .filter(r -> "GET".equals(r.method()) || "HEAD".equals(r.method())).toList();
        assertThat(reads).isNotEmpty().allSatisfy(r ->
                assertThat(r.query()).startsWith("versionId=original-version"));
        historicalRows(first, retained.members(), wire::provider, spool, retained.snapshot(), values);
        var finalSpool = finishCompaction ? Optional.of(Files.createDirectory(spool.resolve("compact-final")))
                : Optional.<Path>empty();
        var oldIndex = finishCompaction && fileCount == 2
                ? IcebergScalarIndexHold.acquire(db, first, retained.snapshot(), "prior", 2) : null;
        var rewrite = IcebergRetainedCompactionPlanningFixture.verify(db, first, retained, wire, fileCount,
                nativeRuntime, finalSpool);
        if (finishCompaction && fileCount > 1) {
            var compact = rewrite.orElseThrow();
            if (oldIndex != null) {
                var latest = IcebergScalarIndexHold.acquire(db, first, compact.terminal().snapshotId(), "next", 1);
                oldIndex.checkBoth(latest);
                oldIndex.release();
                latest.checkAlone();
                latest.release();
            }
            verifyCompactionPublication(db, first, retained, wire, spool, compact);
        } else {
            assertThat(rewrite).isEmpty();
            assertThat(pointer(db)).isEqualTo(originalPointer);
            if (fileCount <= 2) {
                historicalRows(first, retained.members(), wire::provider, spool, retained.snapshot(), values);
            }
        }
        org.slf4j.LoggerFactory.getLogger(IcebergJdbcPublicationIntegrationTest.class)
                .info("event=retained_connector_reopen inventory={} descriptors={} "
                        + "originalRevisionRequests={} verifiedRows={} jdbcLoadMillis={} "
                        + "jdbcLoadThreadAllocatedBytes={}",
                retained.members().size(), expected.size(), reads.size(), values.length, loadMillis, loadAllocated);
    }

    private static void verifyCompactionPublication(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            IcebergCatalogPublication.Retained parent, S3SdkWireFixture.Session wire, Path spool,
            IcebergRetainedCompactionWorkerFixture.FinalRun compact) throws Exception {
        var terminal = compact.terminal();
        assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(2);
        var selected = acceptedCompaction(db, first, terminal.snapshotId());
        assertThat(selected.digest()).isEqualTo(terminal.membershipDigest());
        assertThat(selected.sequence()).isEqualTo(Math.addExact(parent.sequence(), 1));
        assertThat(selected.members().keySet()).noneMatch(uri -> uri.endsWith(".iceberg"));
        var splits = IcebergRetainedFileScan.plan(selected, first.declaration(), wire::provider);
        assertThat(splits).hasSize(1);
        var history = acceptedCompaction(db, first, parent.snapshot());
        assertThat(history).isEqualTo(parent);
        rows(first, selected.members(), wire::provider, spool, 7L, 9L);
        retainedRows(first, history, wire, spool, 7L, 9L);
        var metadata = readMetadata(first, selected.members(), wire::provider, spool);
        assertThat(metadata.currentSnapshot().operation()).isEqualTo(org.apache.iceberg.DataOperations.REPLACE);
        assertThat(metadata.currentSnapshot().snapshotId()).isEqualTo(terminal.snapshotId());

        // A real later ordinary APPEND inherits the original committed stage member, without a new physical owner.
        var extra = draft(parent.plan().scope().tableRoot(), spool, 11L);
        var append = IcebergWriteObjectAuthorityIntegrationTest.nextWrite(db, first, metadata, wire::provider,
                List.of(extra.fragment()));
        upload(append, extra, selected.members(), wire::provider, spool);
        var after = write(append, selected.metadataUri(), wire::provider, spool);
        var current = acceptedCompaction(db, first, after.publishedVersion());
        rows(append, current.members(), wire::provider, spool, 7L, 9L, 11L);
        retainedRows(first, selected, wire, spool, 7L, 9L);
        retainedRows(first, history, wire, spool, 7L, 9L);
        assertThat(compact.replay()).isEqualTo(terminal);
        assertThat(pointer(db)).isEqualTo(current.metadataUri());
        assertThat(acceptedCompaction(db, first, terminal.snapshotId())).isEqualTo(selected);
    }

    /** Independent historical snapshot owner: never read unselected old files through the current membership. */
    private static void retainedRows(IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            IcebergCatalogPublication.Retained retained, S3SdkWireFixture.Session wire, Path spool,
            Long... expected) throws IOException {
        var files = IcebergRetainedFileScan.plan(retained, first.declaration(), wire::provider);
        var scope = retained.plan().scope();
        var route = IcebergReservedWritePlan.location(first.declaration(), scope.tableRoot());
        var exact = retained.forRead(first.declaration()).members();
        var schema = first.metadata().schema();
        var observed = new ArrayList<Long>();
        try (var provider = wire.provider()) {
            var accessor = provider.accessor(route.profile());
            for (var split : files) {
                var member = exact.get(split.getOpaqueLocation());
                var revision = member.revision();
                Path draft = Files.createTempFile(spool, "retained-exact-history-", ".parquet");
                try {
                    byte[] bytes;
                    try (var input = accessor.openRevisionRange(route, revision, 0, revision.sizeBytes())) {
                        bytes = input.readAllBytes();
                    }
                    assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(member.sha256());
                    Files.write(draft, bytes);
                    try (var rows = Parquet.read(org.apache.iceberg.Files.localInput(draft.toFile())).project(schema)
                            .createReaderFunc(t -> GenericParquetReaders.buildReader(schema, t)).<Record>build()) {
                        for (var row : rows) observed.add((Long) row.getField("id"));
                    }
                } finally {
                    Files.deleteIfExists(draft);
                }
            }
        }
        assertThat(observed).containsExactlyInAnyOrder(expected);
    }

    private static IcebergCatalogPublication.Retained acceptedCompaction(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, long snapshot) throws SQLException {
        var identity = first.plan();
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            var selected = JdbcIcebergRetainedSnapshots.load(connection, first.declaration(), identity.tenant(),
                    identity.controlTableId(), identity.tableUuid(), snapshot);
            connection.commit();
            return selected;
        }
    }

    @Test
    void exactJdbcPointerOss() throws Exception {
        fixture(StorageType.OSS);
    }

    @Test
    void officialOssGzipMetadataPublication() throws Exception {
        exerciseOfficialOssGzip(MigratedPostgres.create(), directory);
    }

    public static void exerciseOfficialOssGzip(DataSource db, Path directory) throws Exception {
        OssSdkWireFixture.exercise(directory, "iceberg-gzip", fixture -> {
            var wire = fixture.wire();
            exercise(db, StorageType.OSS, wire.endpoint(), fixture::provider,
                    Files.createDirectory(directory.resolve("spool")), "gzip");
            assertThat(wire.requests().stream().filter(request -> "PUT".equals(request.method()))
                    .filter(request -> request.path().endsWith(".gz.metadata.json"))).hasSize(3);
            assertThat(wire.requests()).allSatisfy(request -> {
                assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256").contains("cn-hangzhou");
                if ("PUT".equals(request.method())) return;
                assertThat(request.method()).isIn("GET", "HEAD");
                if ("GET".equals(request.method()) && request.query() != null
                        && request.query().startsWith("versioning")) return;
                assertThat(request.query()).startsWith("versionId=v");
            });
        });
    }

    /** Actual OSS provider receipts and original Iceberg retained metadata, without serving admission. */
    static void exerciseOfficialOssRetainedQualification(DataSource db, Path directory) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        OssSdkWireFixture.exerciseDefaultTrust(directory, "iceberg-retained-oss", fixture -> {
            var properties = new HashMap<>(Map.of("type", "jdbc", "warehouse", "oss://fixture-bucket/warehouse",
                    "native.storage.oss.endpoint", fixture.wire().endpoint(),
                    "native.storage.oss.region", "cn-hangzhou", "native.storage.oss.path-style-access", "true",
                    "native.storage.oss.tls-enabled", "true", "native.storage.oss.access-key", "fixture",
                    "native.storage.oss.secret-key", "fixture"));
            try (var connection = db.getConnection()) {
                properties.put("uri", connection.getMetaData().getURL().split("\\?", 2)[0]);
                properties.put("jdbc.user", connection.getMetaData().getUserName());
                properties.put("jdbc.schema-version", "V1");
                properties.put("jdbc.currentSchema", connection.getSchema());
                if (db instanceof org.postgresql.ds.PGSimpleDataSource pg && pg.getPassword() != null) {
                    properties.put("jdbc.password", pg.getPassword());
                }
            }
            var descriptor = new org.pangrova.metadata.api.catalog.CatalogDescriptor("lake",
                    org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "iceberg",
                    org.pangrova.metadata.api.enums.CatalogState.ACTIVE, properties, "", java.util.Set.of("tenant"));
            new org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository(db)
                    .saveCatalogDescriptor(descriptor);
            var declaration = new SourceCatalogDeclaration(
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lake", descriptor.incarnationId(), 1),
                    "iceberg", properties, java.util.Set.of("tenant"));
            verifyOssRetainedQualification(db, declaration, fixture,
                    Files.createDirectory(directory.resolve("spool")));
        });
    }

    private static void verifyOssRetainedQualification(DataSource db, SourceCatalogDeclaration declaration,
            OssSdkWireFixture.Session fixture, Path spool) throws Exception {
        var stores = (Supplier<ObjectStoreAccessorProvider>) fixture::provider;
        String root = declaration.properties().get("warehouse") + "/db/docs";
        var a = draft(root, spool, 7L);
        var first = IcebergWriteObjectAuthorityIntegrationTest.prepareRegistered(db, declaration, stores,
                        "gzip", org.apache.iceberg.SortOrder.unsorted(), "tenant", "alice")
                .record(db, List.of(a.fragment()));
        var base = initialize(db, first, stores, spool);
        upload(first, a, base.inventory(), stores, spool);
        var one = write(first, base.metadata().metadataFileLocation(), stores, spool);
        var original = inventory(first, Map.of());
        var metadata = readMetadata(first, original, stores, spool);
        var b = draft(root, spool, 9L);
        var second = IcebergWriteObjectAuthorityIntegrationTest.nextWrite(db, first, metadata, stores,
                List.of(b.fragment()));
        upload(second, b, original, stores, spool);
        var two = write(second, metadata.metadataFileLocation(), stores, spool);
        assertThat(two.publishedVersion()).isNotEqualTo(one.publishedVersion());

        IcebergCatalogPublication.Retained retained;
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            retained = JdbcIcebergRetainedSnapshots.load(connection, first.declaration(),
                    first.plan().tenant(), first.plan().controlTableId(), first.plan().tableUuid(), one.publishedVersion());
            connection.commit();
        }
        // A later table snapshot alone leaves this historical object key untouched. Put different valid Parquet
        // bytes at the same key, under a new provider version, so an accidental latest-object read cannot pass.
        var other = draft(root, spool, 77L);
        var location = java.net.URI.create(a.file().location());
        var key = location.getRawPath().substring(1);
        var prefix = java.net.URI.create(root).getRawPath().substring(1) + "/";
        assertThat(key).startsWith(prefix);
        String laterVersion;
        try (var provider = stores.get(); var changed = Files.newInputStream(other.path())) {
            var stat = provider.accessor(first.location().profile()).put(first.location(),
                    key.substring(prefix.length()), changed, Files.size(other.path()), "application/octet-stream");
            laterVersion = stat.immutableVersionId();
        }
        assertThat(laterVersion).isNotBlank().isNotEqualTo(original.get(a.file().location()).version());
        assertThat(fixture.wire().currentObjects()).anySatisfy(row -> {
            assertThat(row.path()).isEqualTo("/" + location.getHost() + "/" + key);
            assertThat(row.version()).isEqualTo(laterVersion);
        });

        var before = fixture.wire().requests().size();
        var expected = IcebergRetainedFileScan.plan(retained, first.declaration(), stores);
        var observed = IcebergServingReadFixture.acceptedRetainedSplits(db, first, retained.snapshot());
        assertThat(observed).isEqualTo(expected);
        var exact = observed.get(0);
        assertThat(exact.getOpaqueLocation()).isEqualTo(a.file().location());
        assertThat(ExactSourceReadContract.require(exact).versionId())
                .isEqualTo(original.get(a.file().location()).version());
        // Reopen the exact selected data file with the historical SDK schema; do not load the advanced JDBC pointer.
        try (var io = fileIo(first, stores, spool, retained.members());
             var records = Parquet.read(io.newInputFile(exact.getOpaqueLocation())).project(metadata.schema())
                     .createReaderFunc(schema -> GenericParquetReaders.buildReader(metadata.schema(), schema))
                     .<Record>build()) {
            var values = new ArrayList<Long>();
            for (var row : records) values.add((Long) row.getField("id"));
            assertThat(values).containsExactly(7L);
        }
        var reads = fixture.wire().requests().subList(before, fixture.wire().requests().size());
        assertThat(reads).isNotEmpty().allSatisfy(request -> {
            assertThat(request.method()).isIn("GET", "HEAD");
            assertThat(request.query()).startsWith("versionId=v").isNotEqualTo("versionId=" + laterVersion);
        });
    }

    @Test
    void officialOssWholeTableOverwritePublication() throws Exception {
        exerciseOfficialOssOverwrite(MigratedPostgres.create(), directory);
    }

    public static void exerciseOfficialOssOverwrite(DataSource db, Path directory) throws Exception {
        OssSdkWireFixture.exercise(directory, "iceberg-overwrite", fixture -> {
            var wire = fixture.wire();
            var spool = Files.createDirectory(directory.resolve("spool"));
            var history = exercise(db, StorageType.OSS, wire.endpoint(), fixture::provider, spool, "gzip");
            overwrite(db, history, fixture::provider, spool);
            assertThat(wire.requests().stream().filter(request -> "PUT".equals(request.method()))
                    .filter(request -> request.path().endsWith(".gz.metadata.json"))).hasSize(4);
            assertThat(wire.requests()).allSatisfy(request -> {
                assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256").contains("cn-hangzhou");
                if ("PUT".equals(request.method())) return;
                assertThat(request.method()).isIn("GET", "HEAD");
                if ("GET".equals(request.method()) && request.query() != null
                        && request.query().startsWith("versioning")) return;
                assertThat(request.query()).startsWith("versionId=v");
            });
        });
    }

    @Test
    void fileBackedS3WholeTableOverwritePublication() throws Exception {
        exerciseFileBackedOverwrite(MigratedPostgres.create(), directory);
    }

    public static void exerciseFileBackedOverwrite(DataSource db, Path directory) throws Exception {
        var fixture = new PaimonSdkObjectStoreFixture(StorageType.S3, Files.createDirectory(directory.resolve("objects")));
        var spool = Files.createDirectory(directory.resolve("spool"));
        var history = exercise(db, StorageType.S3, "https://storage.example.invalid", fixture::provider, spool, "none");
        overwrite(db, history, fixture::provider, spool);
    }

    @Test
    void officialS3RetainedCompactionAdmission() throws Exception {
        var db = MigratedPostgres.create();
        exerciseCompactionAdmission(db, directory, true);
        assertObjectOwners(db);
    }

    @Test
    void compactionObjectOwnerRegistryBackfillsActualPriorReceipts() throws Exception {
        var db = SharedPostgres.isolatedDataSource();
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("244").load().migrate();
        // Restore the original SDK write and admission through V244's own guarded transitions.
        try (var fixture = IcebergJdbcPublicationIntegrationTest.class.getResourceAsStream(
                "/iceberg/v244-original-publication.sql");
             var connection = db.getConnection();
             var statement = connection.createStatement()) {
            statement.execute(new String(java.util.Objects.requireNonNull(fixture).readAllBytes(),
                    java.nio.charset.StandardCharsets.UTF_8));
        }
        var originalPointer = pointer(db);
        var originalSlots = count(db, "write_commit_reserved_objects");
        var originalReceipts = count(db, "write_commit_receipts");
        var originalPublications = count(db, "iceberg_catalog_publications");
        var originalMembers = count(db, "iceberg_catalog_publication_members");
        var originalAdmissions = count(db, "iceberg_compaction_admissions");

        var upgraded = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("245").load();
        assertThat(upgraded.migrate().migrationsExecuted).isOne();
        upgraded.validate();
        assertObjectOwners(db);
        assertThat(pointer(db)).isEqualTo(originalPointer);
        assertThat(count(db, "write_commit_reserved_objects")).isEqualTo(originalSlots);
        assertThat(count(db, "write_commit_receipts")).isEqualTo(originalReceipts);
        assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(originalPublications);
        assertThat(count(db, "iceberg_catalog_publication_members")).isEqualTo(originalMembers);
        assertThat(count(db, "iceberg_compaction_admissions")).isEqualTo(originalAdmissions);
        assertThat(upgraded.migrate().migrationsExecuted).isZero();
    }

    private static void assertObjectOwners(DataSource db) throws SQLException {
        assertThat(count(db, "iceberg_object_owners")).isEqualTo(2L);
        try (var connection = db.getConnection();
             var statement = connection.createStatement();
             var rows = statement.executeQuery("""
                     SELECT NOT EXISTS (
                         SELECT 1 FROM write_commit_reserved_objects s
                         LEFT JOIN iceberg_object_owners o ON o.fingerprint=s.fingerprint
                         WHERE o.write_fingerprint IS DISTINCT FROM s.fingerprint
                            OR o.compaction_fingerprint IS NOT NULL
                     ), NOT EXISTS (
                         SELECT 1 FROM iceberg_compaction_admissions a
                         LEFT JOIN iceberg_object_owners o ON o.fingerprint=a.fingerprint
                         WHERE o.compaction_fingerprint IS DISTINCT FROM a.fingerprint
                            OR o.write_fingerprint IS NOT NULL
                     )
                     """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getBoolean(1)).isTrue();
            assertThat(rows.getBoolean(2)).isTrue();
            assertThat(rows.next()).isFalse();
        }
    }

    /** Actual same-PostgreSQL catalog, original SDK publication and current maintenance lease. */
    public static void exerciseCompactionAdmission(DataSource db, Path directory) throws Exception {
        exerciseCompactionAdmission(db, directory, false);
    }

    static void exerciseCompactionAdmission(DataSource db, Path directory, boolean verifyNoWork) throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture -> {
            PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
            var spool = Files.createDirectory(directory.resolve("spool"));
            var data = draft("s3://fixture-bucket/warehouse/db/docs", spool, 7L);
            var first = IcebergWriteObjectAuthorityIntegrationTest.prepareInitial(db, StorageType.S3,
                    fixture.wire().endpoint(), fixture::provider, "none").record(db, List.of(data.fragment()));
            var base = initialize(db, first, fixture::provider, spool);
            upload(first, data, base.inventory(), fixture::provider, spool);
            var published = write(first, base.metadata().metadataFileLocation(), fixture::provider, spool);
            var version = IcebergServingReadFixture.observeVersion(db, first);
            var originalPointer = pointer(db);
            var originalSlots = slots(db, first);
            var originalPublications = count(db, "iceberg_catalog_publications");
            var originalAdmissions = count(db, "iceberg_compaction_admissions");
            var originalObjects = fixture.wire().completedObjects();
            var originalRequests = fixture.wire().requests().size();
            var admission = IcebergServingReadFixture.prepareCompactionAdmission(db, first, version);
            assertThat(admission.parent().snapshot()).isEqualTo(published.publishedVersion());
            assertThat(admission.parent().metadataUri()).isEqualTo(originalPointer);
            assertThat(admission.plan().baseSnapshot()).isEqualTo(published.publishedVersion());
            assertThat(admission.parent().digest()).isEqualTo(java.util.HexFormat.of()
                    .formatHex(published.manifestSha256()));
            // A read-only preview does not record a maintenance admission. Durable preparation records it once,
            // using the same original input and persisted timestamp, and never changes the catalog head.
            assertThat(count(db, "iceberg_compaction_admissions")).isEqualTo(originalAdmissions);
            var recorded = IcebergServingReadFixture.admitCompactionAdmission(db, first, admission);
            assertThat(count(db, "iceberg_compaction_admissions")).isEqualTo(originalAdmissions + 1);
            try (var c = db.getConnection();
                 var read = c.prepareStatement("""
                         SELECT run_id,parent_fingerprint,actor,lease_holder,lease_epoch,version_before,admitted_at
                         FROM iceberg_compaction_admissions WHERE fingerprint=?
                         """)) {
                read.setString(1, admission.plan().fingerprint());
                try (var rows = read.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getObject(1, UUID.class)).isEqualTo(admission.run().runId());
                    assertThat(rows.getString(2)).isEqualTo(admission.parent().plan().fingerprint());
                    assertThat(rows.getString(3)).isEqualTo(admission.principal());
                    assertThat(rows.getString(4)).isEqualTo(admission.run().holder());
                    assertThat(rows.getLong(5)).isEqualTo(admission.run().epoch());
                    assertThat(rows.getString(6)).isEqualTo(admission.run().versionBefore());
                    assertThat(rows.getObject(7, java.time.OffsetDateTime.class).toInstant())
                            .isEqualTo(recorded.admittedAt());
                    assertThat(rows.next()).isFalse();
                }
            }
            assertThat(pointer(db)).isEqualTo(originalPointer);
            assertThat(slots(db, first)).isEqualTo(originalSlots);
            assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(originalPublications);
            assertThat(fixture.wire().completedObjects()).isEqualTo(originalObjects);
            assertThat(fixture.wire().requests()).hasSize(originalRequests);
            if (verifyNoWork) {
                assertThat(IcebergServingReadFixture.observeVersion(db, first, Optional.of(admission.run())))
                        .isEqualTo(version);
                assertThat(pointer(db)).isEqualTo(originalPointer);
                assertThat(slots(db, first)).isEqualTo(originalSlots);
                assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(originalPublications);
                assertThat(fixture.wire().completedObjects()).isEqualTo(originalObjects);
            }
        });
    }

    private void fixture(StorageType provider) throws Exception {
        var storage = new PaimonSdkObjectStoreFixture(provider, Files.createDirectory(directory.resolve("objects")));
        exercise(MigratedPostgres.create(), provider, "https://storage.example.invalid", storage::provider,
                Files.createDirectory(directory.resolve("spool")));
    }

    /** Independently usable with the real pinned OSS TLS provider fixture. */
    public static void exercise(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws Exception {
        exercise(db, provider, endpoint, stores, spool, TableProperties.METADATA_COMPRESSION_DEFAULT);
    }

    private static PublicationHistory exercise(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, String compression) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        String root = provider.name().toLowerCase(java.util.Locale.ROOT) + "://fixture-bucket/warehouse/db/docs";
        var firstData = draft(root, spool, 7L);
        var first = IcebergWriteObjectAuthorityIntegrationTest.prepareInitial(db, provider, endpoint, stores,
                compression).record(db, List.of(firstData.fragment()));
        var base = initialize(db, first, stores, spool);
        upload(first, firstData, base.inventory(), stores, spool);
        String baseUri = base.metadata().metadataFileLocation();
        var journal = new JdbcWriteCommitJournal(db);

        // Real database failure after the actual coordinator stages its winner-bound metadata and pointer.
        installFailure(db);
        long stagedSlots;
        try {
            assertThatThrownBy(() -> write(first, baseUri, stores, spool))
                    .hasMessageContaining("transaction is unconfirmed");
            assertThat(pointer(db)).isEqualTo(baseUri);
            assertThat(count(db, "iceberg_catalog_publications")).isZero();
            assertThat(count(db, "iceberg_catalog_publication_members")).isZero();
            assertThat(journal.getEntry(first.plan().executionId()).orElseThrow().state())
                    .isEqualTo(WriteCommitState.PENDING);
            stagedSlots = slots(db, first);
            assertThat(stagedSlots).isEqualTo(5);
        } finally {
            removeFailure(db);
        }

        if (provider == StorageType.S3) IcebergServingReadFixture.verifyUnpublishedRewriteLock(db, first);
        var firstResult = write(first, baseUri, stores, spool);
        String firstUri = pointer(db);
        assertThat(slots(db, first)).isEqualTo(stagedSlots); // deterministic verified candidate, no second PUT
        var firstInventory = inventory(first, Map.of());
        var firstMetadata = readMetadata(first, firstInventory, stores, spool);
        assertThat(firstResult.publishedVersion()).isEqualTo(firstMetadata.currentSnapshot().snapshotId());
        assertThat(firstUri).isEqualTo(firstMetadata.metadataFileLocation())
                .endsWith(TableMetadataParser.getFileExtension(compression));
        assertThat(count(db, "iceberg_catalog_publication_members")).isEqualTo(4);
        assertThat(journal.getReceipt(first.plan().executionId()).orElseThrow().publication()).isEqualTo(firstResult);
        assertThat(write(first, baseUri, stores, spool)).isEqualTo(firstResult);
        rows(first, firstInventory, stores, spool, 7L);

        // The actual original journal winners and exact physical receipts, not caller-authored data descriptors,
        // define the append. A legitimate missing worker result cannot enter the SDK stage.
        var missingData = draft(root, spool, 99L);
        var missing = IcebergWriteObjectAuthorityIntegrationTest.nextWrite(db, first, firstMetadata, stores,
                List.of(missingData.fragment()));
        assertThatThrownBy(() -> write(missing, firstUri, stores, spool))
                .hasMessageContaining("winner has no admitted exact physical receipt");
        assertThat(slots(db, missing)).isZero();
        assertThat(journal.getReceipt(missing.plan().executionId())).isEmpty();

        // Two real original intents on the same retained parent. Only the current parent can publish.
        var secondData = draft(root, spool, 9L);
        var competingData = draft(root, spool, 11L);
        var second = IcebergWriteObjectAuthorityIntegrationTest.nextWrite(db, first, firstMetadata, stores,
                List.of(secondData.fragment()));
        var competing = IcebergWriteObjectAuthorityIntegrationTest.nextWrite(db, first, firstMetadata, stores,
                List.of(competingData.fragment()));
        upload(second, secondData, firstInventory, stores, spool);
        upload(competing, competingData, firstInventory, stores, spool);
        var secondResult = write(second, firstUri, stores, spool);
        String secondUri = pointer(db);
        var secondInventory = inventory(second, firstInventory);
        var secondMetadata = readMetadata(second, secondInventory, stores, spool);
        assertThat(secondResult.publishedVersion()).isEqualTo(secondMetadata.currentSnapshot().snapshotId());
        assertThat(secondUri).isEqualTo(secondMetadata.metadataFileLocation())
                .endsWith(TableMetadataParser.getFileExtension(compression));
        assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(2);
        assertThat(count(db, "iceberg_catalog_publication_members")).isEqualTo(10);
        assertThat(journal.getReceipt(second.plan().executionId()).orElseThrow().publication()).isEqualTo(secondResult);
        assertThatThrownBy(() -> write(competing, firstUri, stores, spool))
                .hasMessageContaining("Stale Iceberg SDK catalog pointer");
        assertThat(journal.getEntry(competing.plan().executionId()).orElseThrow().state())
                .isEqualTo(WriteCommitState.PENDING);
        assertThat(journal.getReceipt(competing.plan().executionId())).isEmpty();
        assertThat(slots(db, competing)).isEqualTo(1);
        assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(2);
        if (provider == StorageType.S3) {
            exactHistoricalSplits(db, first, firstResult.publishedVersion(), firstData,
                    firstInventory.get(firstData.file().location()), stores);
        }
        rows(second, secondInventory, stores, spool, 7L, 9L);
        historicalRows(second, secondInventory, stores, spool, firstMetadata.currentSnapshot().snapshotId(), 7L);
        assertThat(write(first, baseUri, stores, spool)).isEqualTo(firstResult);
        assertThat(pointer(db)).isEqualTo(secondUri);
        var mismatched = new IcebergCatalogPublication.Request(baseUri, secondUri);
        assertThatThrownBy(() -> first.authority().publishIceberg(first.owner(), first.plan(), mismatched))
                .hasMessageContaining("replay differs");
        assertThat(pointer(db)).isEqualTo(secondUri);
        return new PublicationHistory(first, firstResult, firstMetadata, second, secondResult, secondMetadata,
                secondInventory, root, baseUri);
    }

    private static void exactHistoricalSplits(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            long snapshot, Draft data, CatalogObjectMembership.Receipt original,
            Supplier<ObjectStoreAccessorProvider> stores) throws Exception {
        var identity = first.plan();
        IcebergCatalogPublication.Retained retained;
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            retained = JdbcIcebergRetainedSnapshots.load(c, first.declaration(), identity.tenant(),
                    identity.controlTableId(), identity.tableUuid(), snapshot);
            assertThatThrownBy(() -> JdbcIcebergRetainedSnapshots.load(c, first.declaration(), identity.tenant(),
                    identity.controlTableId(), UUID.randomUUID(), snapshot)).hasMessageContaining("No accepted");
            c.commit();
        }
        assertThat(retained.members()).hasSize(4);
        var splits = IcebergRetainedFileScan.plan(retained, first.declaration(), stores);
        assertThat(splits).singleElement().satisfies(split -> {
            assertThat(split.getOpaqueLocation()).isEqualTo(data.file().location());
            assertThat(split.getSourceSnapshot()).isEqualTo(Long.toString(snapshot));
            assertThat(split.getSourceId()).isEqualTo("lake.db.docs");
            assertThat(split.getCatalog().getCatalogIncarnationId()).isEqualTo(identity.deployment().incarnation());
            assertThat(split.getIcebergExactTableRoot()).isEqualTo(identity.scope().tableRoot());
            assertThat(ExactSourceReadContract.require(split).versionId()).isEqualTo(original.version());
            assertThat(ExactSourceReadContract.require(split).scopeSha256()).isEqualTo(original.namespaceId());
        });
        var stale = new IcebergCatalogPublication.Retained(identity, retained.metadataUri(), snapshot,
                retained.sequence() + 1, retained.digest(), retained.members());
        assertThatThrownBy(() -> IcebergRetainedFileScan.plan(stale, first.declaration(), stores))
                .hasMessageContaining("differs from the committed snapshot");
    }

    /** One physical split with a deterministic sequence, large enough for a multipart Arrow export. */
    public static long publishSequenceForSql(DataSource db, SourceCatalogDeclaration catalog,
            String tenant, String principal, Supplier<ObjectStoreAccessorProvider> stores, Path spool, int count)
            throws Exception {
        var data = draft(catalog.properties().get("warehouse") + "/db/docs", spool, 0, count);
        var first = IcebergWriteObjectAuthorityIntegrationTest.prepareRegistered(db, catalog, stores,
                        "none", org.apache.iceberg.SortOrder.unsorted(), tenant, principal)
                .record(db, List.of(data.fragment()), tenant, principal);
        var base = initialize(db, first, stores, spool);
        upload(first, data, base.inventory(), stores, spool);
        return write(first, base.metadata().metadataFileLocation(), stores, spool).publishedVersion();
    }

    public record SqlSnapshots(long first, long second, String firstKey, String secondKey) {}

    /** Publish two real Worker winner Parquet files to the catalog already owned by the SQL Coordinator. */
    public static SqlSnapshots publishForSql(DataSource db, SourceCatalogDeclaration catalog,
            String tenant, String principal, Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws Exception {
        String root = catalog.properties().get("warehouse") + "/db/docs";
        var a = draft(root, spool, 7L);
        var first = IcebergWriteObjectAuthorityIntegrationTest.prepareRegistered(db, catalog, stores,
                        "none", org.apache.iceberg.SortOrder.unsorted(), tenant, principal)
                .record(db, List.of(a.fragment()), tenant, principal);
        var base = initialize(db, first, stores, spool);
        upload(first, a, base.inventory(), stores, spool);
        var one = write(first, base.metadata().metadataFileLocation(), stores, spool);
        var original = inventory(first, Map.of());
        var metadata = readMetadata(first, original, stores, spool);
        var b = draft(root, spool, 9L);
        var second = IcebergWriteObjectAuthorityIntegrationTest.nextWrite(db, first, metadata, stores,
                List.of(b.fragment()));
        upload(second, b, original, stores, spool);
        var two = write(second, metadata.metadataFileLocation(), stores, spool);
        var accepted = inventory(second, original);
        historicalRows(second, accepted, stores, spool, one.publishedVersion(), 7L);
        rows(second, accepted, stores, spool, 7L, 9L);
        return new SqlSnapshots(one.publishedVersion(), two.publishedVersion(),
                java.net.URI.create(a.file().location()).getRawPath().substring(1),
                java.net.URI.create(b.file().location()).getRawPath().substring(1));
    }

    static void exactHistoricalSplitsAfterReplacement(DataSource db, Path spool, S3SdkWireFixture.Session wire)
            throws Exception {
        var history = exercise(db, StorageType.S3, wire.wire().endpoint(), wire::provider, spool, "none");
        var first = history.first();
        var plan = first.plan();
        IcebergCatalogPublication.Retained retained;
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            retained = JdbcIcebergRetainedSnapshots.load(c, first.declaration(), plan.tenant(), plan.controlTableId(),
                    plan.tableUuid(), history.firstResult().publishedVersion());
            c.commit();
        }
        // Five live files in one partition meet the official minimum for a small-file rewrite.
        var extra = List.of(draft(history.root(), spool, 11), draft(history.root(), spool, 12),
                draft(history.root(), spool, 13));
        var third = IcebergWriteObjectAuthorityIntegrationTest.nextWrite(db, history.second(), history.secondMetadata(),
                wire::provider, extra.stream().map(Draft::fragment).toList());
        for (var member : extra) upload(third, member, history.inventory(), wire::provider, spool);
        write(third, history.secondMetadata().metadataFileLocation(), wire::provider, spool);
        var currentMetadata = pointer(db);
        IcebergServingReadFixture.verifyMaintenanceLease(db, first);
        var before = IcebergRetainedFileScan.plan(retained, first.declaration(), wire::provider);
        try (var owner = wire.provider()) {
            var store = owner.accessor(first.location().profile());
            for (var row : wire.wire().currentObjects()) {
                byte[] other = new byte[Math.toIntExact(row.bytes())];
                String prefix = java.net.URI.create(plan.scope().tableRoot()).getRawPath().substring(1) + "/";
                assertThat(row.key()).startsWith(prefix);
                var newer = store.put(first.location(), row.key().substring(prefix.length()),
                        new java.io.ByteArrayInputStream(other), other.length, "application/octet-stream");
                assertThat(newer.immutableVersionId()).isNotEqualTo(row.version());
            }
        }
        assertThat(IcebergRetainedFileScan.plan(retained, first.declaration(), wire::provider)).isEqualTo(before);
        var serving = IcebergServingReadFixture.splits(db, first, retained.snapshot());
        assertThat(serving).isEqualTo(before);
        assertThat(pointer(db)).isEqualTo(currentMetadata);
        assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(3);
    }

    private record PublicationHistory(IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            org.pangrova.connector.api.commit.NativeWriteFinalization firstResult, TableMetadata firstMetadata,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture second,
            org.pangrova.connector.api.commit.NativeWriteFinalization secondResult, TableMetadata secondMetadata,
            Map<String, CatalogObjectMembership.Receipt> inventory, String root, String initialBase) {}

    private static void overwrite(DataSource db, PublicationHistory history,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws Exception {
        var parent = history.secondMetadata();
        String base = parent.metadataFileLocation();
        long priorMembers = count(db, "iceberg_catalog_publication_members");
        var firstMembers = memberUris(db, history.first());
        var secondMembers = memberUris(db, history.second());
        var data = draft(history.root(), spool, 77L);
        var other = draft(history.root(), spool, 88L);
        var original = IcebergWriteObjectAuthorityIntegrationTest.nextOverwrite(db, history.second(), parent, stores,
                List.of(data.overwriteFragment(parent, parent.currentSnapshot().snapshotId())));
        var competing = IcebergWriteObjectAuthorityIntegrationTest.nextOverwrite(db, history.second(), parent, stores,
                List.of(other.overwriteFragment(parent, parent.currentSnapshot().snapshotId())));
        upload(original, data, history.inventory(), stores, spool);
        upload(competing, other, history.inventory(), stores, spool);
        var wrongBase = IcebergWriteObjectAuthorityIntegrationTest.nextOverwrite(db, history.second(), parent, stores,
                List.of(data.overwriteFragment(parent, history.firstMetadata().currentSnapshot().snapshotId())));
        assertThatThrownBy(() -> write(wrongBase, base, stores, spool))
                .hasMessageContaining("overwrite fragment differs from its base or scope");
        assertThat(slots(db, wrongBase)).isZero();
        var empty = IcebergWriteObjectAuthorityIntegrationTest.nextOverwrite(db, history.second(), parent, stores,
                List.of(Draft.emptyOverwriteFragment(parent)));
        assertThatThrownBy(() -> write(empty, base, stores, spool))
                .hasMessageContaining("nonempty original Parquet winners");
        assertThat(slots(db, empty)).isZero();
        var journal = new JdbcWriteCommitJournal(db);
        long stagedSlots;
        installFailure(db);
        try {
            assertThatThrownBy(() -> write(original, base, stores, spool)).hasMessageContaining("transaction is unconfirmed");
            assertThat(pointer(db)).isEqualTo(base);
            assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(2);
            assertThat(count(db, "iceberg_catalog_publication_members")).isEqualTo(priorMembers);
            assertThat(journal.getEntry(original.plan().executionId()).orElseThrow().state())
                    .isEqualTo(WriteCommitState.PENDING);
            stagedSlots = slots(db, original);
            assertThat(stagedSlots).isGreaterThan(2);
        } finally {
            removeFailure(db);
        }
        var accepted = write(original, base, stores, spool);
        String nextUri = pointer(db);
        assertThat(nextUri).isNotEqualTo(base);
        assertThat(slots(db, original)).isEqualTo(stagedSlots);
        var members = inventory(original, history.inventory());
        var next = readMetadata(original, members, stores, spool);
        assertThat(next.currentSnapshot().operation()).isEqualTo(DataOperations.OVERWRITE);
        assertThat(next.currentSnapshot().parentId()).isEqualTo(parent.currentSnapshot().snapshotId());
        assertThat(next.currentSnapshot().snapshotId()).isEqualTo(accepted.publishedVersion());
        assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(3);
        assertThat(count(db, "iceberg_catalog_publication_members")).isGreaterThan(priorMembers);
        assertThat(memberUris(db, history.first())).isEqualTo(firstMembers);
        assertThat(memberUris(db, history.second())).isEqualTo(secondMembers);
        assertThat(memberUris(db, original).stream().filter(uri -> uri.contains("/data/")))
                .containsExactly(data.file().location());
        assertThat(journal.getReceipt(original.plan().executionId()).orElseThrow().publication()).isEqualTo(accepted);
        rows(original, members, stores, spool, 77L);
        historicalRows(original, members, stores, spool, history.firstMetadata().currentSnapshot().snapshotId(), 7L);
        historicalRows(original, members, stores, spool, parent.currentSnapshot().snapshotId(), 7L, 9L);
        assertThatThrownBy(() -> write(competing, base, stores, spool)).hasMessageContaining("Stale Iceberg SDK catalog pointer");
        assertThat(slots(db, competing)).isEqualTo(1);
        assertThat(journal.getReceipt(competing.plan().executionId())).isEmpty();
        assertThat(write(original, base, stores, spool)).isEqualTo(accepted);
        assertThat(write(history.first(), history.initialBase(), stores, spool)).isEqualTo(history.firstResult());
        assertThat(write(history.second(), history.firstMetadata().metadataFileLocation(), stores, spool))
                .isEqualTo(history.secondResult());
        assertThat(pointer(db)).isEqualTo(nextUri);
    }

    private record Draft(Path path, DataFile file) {
        byte[] fragment() {
            return ("[" + ContentFileParser.toJson(file, IcebergWriteObjectAuthorityIntegrationTest.SPEC) + "]")
                    .getBytes(StandardCharsets.UTF_8);
        }

        byte[] overwriteFragment(TableMetadata parent, long base) throws IOException {
            var root = overwriteFragmentHeader(parent, base);
            root.putArray("dataFiles").add(CanonicalJsonMapper.readTree(ContentFileParser.toJson(file, parent.spec())));
            return CanonicalJsonMapper.writeValueAsBytes(root);
        }

        static byte[] emptyOverwriteFragment(TableMetadata parent) throws IOException {
            var root = overwriteFragmentHeader(parent, parent.currentSnapshot().snapshotId());
            root.putArray("dataFiles");
            return CanonicalJsonMapper.writeValueAsBytes(root);
        }

        private static com.fasterxml.jackson.databind.node.ObjectNode overwriteFragmentHeader(TableMetadata parent,
                long base) {
            var root = CanonicalJsonMapper.createObjectNode();
            root.put("operation", "OVERWRITE");
            root.put("baseSnapshotId", base);
            root.put("partitionSpecJson", PartitionSpecParser.toJson(parent.spec()));
            return root;
        }
    }

    private static Draft draft(String root, Path spool, long value) throws IOException {
        return draft(root, spool, value, 1);
    }

    private static Draft draft(String root, Path spool, long value, int count) throws IOException {
        var local = spool.resolve("worker-" + UUID.randomUUID() + ".parquet");
        var spec = IcebergWriteObjectAuthorityIntegrationTest.SPEC;
        var schema = IcebergWriteObjectAuthorityIntegrationTest.SCHEMA;
        DataWriter<Record> writer = Parquet.writeData(org.apache.iceberg.Files.localOutput(local.toFile()))
                .schema(schema).withSpec(spec).createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var row = GenericRecord.create(schema);
            for (int index = 0; index < count; index++) {
                row.setField("id", value + index);
                writer.write(row);
            }
        }
        var data = DataFiles.builder(spec).copy(writer.toDataFile())
                .withPath(root + "/data/" + UUID.randomUUID() + ".parquet").build();
        assertThat(data.fileSizeInBytes()).isEqualTo(Files.size(local));
        return new Draft(local, data);
    }

    private static void upload(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture, Draft data,
            Map<String, CatalogObjectMembership.Receipt> admitted,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws IOException {
        try (var io = fileIo(fixture, stores, spool, admitted);
             var input = Files.newInputStream(data.path())) {
            try (var output = io.newOutputFile(data.file().location()).create()) {
                input.transferTo(output);
            }
            io.freeze();
        }
    }

    private static org.pangrova.connector.api.commit.NativeWriteFinalization write(
            IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture, String baseUri,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws IOException {
        return fixture.authority().writeIceberg(fixture.owner(), fixture.plan(), baseUri,
                (intent, declaration, authority, base, admitted) ->
                    IcebergWriteCandidate.prepare(IcebergWriteIntentFixtures.originalIntent(intent),
                            declaration, authority, base, admitted, stores.get(), spool, limits()));
    }

    private static Map<String, CatalogObjectMembership.Receipt> inventory(
            IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Map<String, CatalogObjectMembership.Receipt> parent) throws IOException {
        var result = new HashMap<>(parent);
        var authority = fixture.authority().bind(fixture.owner(), fixture.plan());
        UUID after = null;
        while (true) {
            var page = authority.recoverPage(after, 2);
            if (page.isEmpty()) return Map.copyOf(result);
            for (var record : page) {
                assertThat(record.state()).isEqualTo(CatalogWriteObjectState.VERIFIED);
                var slot = record.slot();
                assertThat(result.put(slot.uri(), slot.verified(record.original().orElseThrow(), slot.sha256())))
                        .isNull();
            }
            after = page.get(page.size() - 1).slot().id();
        }
    }

    private static TableMetadata readMetadata(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Map<String, CatalogObjectMembership.Receipt> members, Supplier<ObjectStoreAccessorProvider> stores,
            Path spool) throws IOException {
        try (var io = fileIo(fixture, stores, spool, members); var catalog = catalog(fixture, io)) {
            return ((HasTableOperations) catalog.loadTable(TABLE)).operations().current();
        }
    }

    private static List<String> memberUris(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture)
            throws SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT r.uri FROM iceberg_catalog_publication_members m
                JOIN write_commit_reserved_objects r ON r.reservation=m.reservation
                WHERE m.fingerprint=? ORDER BY r.uri
                """)) {
            statement.setString(1, fixture.plan().fingerprint());
            try (var rows = statement.executeQuery()) {
                var uris = new ArrayList<String>();
                while (rows.next()) uris.add(rows.getString(1));
                return List.copyOf(uris);
            }
        }
    }

    private static long slots(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture)
            throws SQLException {
        try (var c = db.getConnection(); var statement = c.prepareStatement(
                "SELECT count(*) FROM write_commit_reserved_objects WHERE fingerprint=?")) {
            statement.setString(1, fixture.plan().fingerprint());
            try (var row = statement.executeQuery()) {
                row.next();
                return row.getLong(1);
            }
        }
    }

    private record Staged(TableMetadata metadata, Map<String, CatalogObjectMembership.Receipt> inventory) {}

    private static Staged initialize(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws IOException {
        try (var io = fileIo(fixture, stores, spool, Map.of())) {
            String root = fixture.plan().scope().tableRoot();
            String uri = root + "/metadata/00000-" + UUID.randomUUID()
                    + TableMetadataParser.getFileExtension(fixture.metadata().property(
                            TableProperties.METADATA_COMPRESSION, TableProperties.METADATA_COMPRESSION_DEFAULT));
            // Original empty metadata PUT and version read-back enter the same durable slot ledger before SDK registration.
            TableMetadataParser.write(fixture.metadata(), io.newOutputFile(uri));
            try (var catalog = catalog(fixture, io)) {
                catalog.registerTable(TABLE, uri);
                var table = catalog.loadTable(TABLE);
                var metadata = ((HasTableOperations) table).operations().current();
                assertThat(metadata.metadataFileLocation()).isEqualTo(uri);
                assertThat(metadata.currentSnapshot()).isNull();
                assertThat(pointer(db, fixture.declaration().deployment().catalog())).isEqualTo(uri);
                return new Staged(metadata, io.freeze());
            } catch (SQLException failure) {
                throw new IOException(failure);
            }
        }
    }

    private static IcebergReservedFileIO fileIo(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool,
            Map<String, CatalogObjectMembership.Receipt> admitted) {
        return IcebergReservedFileIO.open(fixture.authority().bind(fixture.owner(), fixture.plan()), fixture.location(),
                stores.get(), spool, limits(), admitted);
    }

    private static IcebergReservedFileIO.Limits limits() {
        return new IcebergReservedFileIO.Limits(8 * 1024 * 1024, 16 * 1024 * 1024, 4096, 4);
    }

    private static JdbcCatalog catalog(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture, FileIO io) {
        var catalog = new JdbcCatalog(ignored -> io, null, true);
        catalog.initialize(fixture.declaration().deployment().catalog(), fixture.declaration().properties());
        return catalog;
    }

    private static void rows(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Map<String, CatalogObjectMembership.Receipt> members,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, Long... expected) throws IOException {
        historicalRows(fixture, members, stores, spool, null, expected);
    }

    private static void historicalRows(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Map<String, CatalogObjectMembership.Receipt> members, Supplier<ObjectStoreAccessorProvider> stores,
            Path spool, Long snapshot, Long... expected) throws IOException {
        try (var io = fileIo(fixture, stores, spool, members); var catalog = catalog(fixture, io)) {
            var table = catalog.loadTable(TABLE);
            var found = new ArrayList<Long>();
            var scan = table.newScan();
            if (snapshot != null) scan = scan.useSnapshot(snapshot);
            try (var tasks = scan.planFiles()) {
                for (var task : tasks) {
                    assertThat(task.deletes()).isEmpty();
                    try (var records = Parquet.read(io.newInputFile(task.file().location()))
                            .project(table.schema())
                            .createReaderFunc(schema -> GenericParquetReaders.buildReader(table.schema(), schema))
                            .<Record>build()) {
                        for (var row : records) found.add((Long) row.getField("id"));
                    }
                }
            }
            assertThat(found).containsExactlyInAnyOrder(expected);
        }
    }

    private static String pointer(DataSource db) throws SQLException {
        return pointer(db, "lake");
    }

    private static String pointer(DataSource db, String catalog) throws SQLException {
        try (var c = db.getConnection(); var read = c.prepareStatement("""
                SELECT metadata_location FROM iceberg_tables WHERE catalog_name=?
                AND table_namespace='db' AND table_name='docs' AND iceberg_type='TABLE'
                """)) {
            read.setString(1, catalog);
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("SDK table is missing");
                String pointer = row.getString(1);
                assertThat(row.next()).isFalse();
                return pointer;
            }
        }
    }

    private static long count(DataSource db, String table) throws SQLException {
        try (var c = db.getConnection(); var read = c.prepareStatement("SELECT count(*) FROM " + table);
             var row = read.executeQuery()) {
            row.next();
            return row.getLong(1);
        }
    }

    private static void installFailure(DataSource db) throws SQLException {
        try (var c = db.getConnection(); var s = c.createStatement()) {
            s.execute("""
                    CREATE FUNCTION test_reject_iceberg_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.state='COMMITTED' THEN RAISE EXCEPTION 'test transaction rollback'; END IF;
                        RETURN NEW;
                    END;
                    $$
                    """);
            s.execute("""
                    CREATE TRIGGER test_reject_iceberg_commit BEFORE UPDATE ON write_commit_journal
                    FOR EACH ROW EXECUTE FUNCTION test_reject_iceberg_commit()
                    """);
        }
    }

    private static void removeFailure(DataSource db) throws SQLException {
        try (var c = db.getConnection(); var s = c.createStatement()) {
            s.execute("DROP TRIGGER test_reject_iceberg_commit ON write_commit_journal");
            s.execute("DROP FUNCTION test_reject_iceberg_commit()");
        }
    }

}
