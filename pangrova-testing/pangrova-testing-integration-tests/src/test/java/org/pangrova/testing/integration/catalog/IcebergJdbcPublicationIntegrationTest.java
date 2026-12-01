package org.pangrova.testing.integration.catalog;

import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.iceberg.IcebergAppendCandidate;
import org.pangrova.connector.iceberg.IcebergReservedFileIO;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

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

    private static void exercise(DataSource db, StorageType provider, String endpoint,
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
            assertThatThrownBy(() -> append(first, baseUri, stores, spool))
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

        var firstResult = append(first, baseUri, stores, spool);
        String firstUri = pointer(db);
        assertThat(slots(db, first)).isEqualTo(stagedSlots); // deterministic verified candidate, no second PUT
        var firstInventory = inventory(first, Map.of());
        var firstMetadata = readMetadata(first, firstInventory, stores, spool);
        assertThat(firstResult.publishedVersion()).isEqualTo(firstMetadata.currentSnapshot().snapshotId());
        assertThat(firstUri).isEqualTo(firstMetadata.metadataFileLocation())
                .endsWith(TableMetadataParser.getFileExtension(compression));
        assertThat(count(db, "iceberg_catalog_publication_members")).isEqualTo(4);
        assertThat(journal.getReceipt(first.plan().executionId()).orElseThrow().publication()).isEqualTo(firstResult);
        assertThat(append(first, baseUri, stores, spool)).isEqualTo(firstResult);
        rows(first, firstInventory, stores, spool, 7L);

        // The actual original journal winners and exact physical receipts, not caller-authored data descriptors,
        // define the append. A legitimate missing worker result cannot enter the SDK stage.
        var missingData = draft(root, spool, 99L);
        var missing = IcebergWriteObjectAuthorityIntegrationTest.nextWrite(db, first, firstMetadata, stores,
                List.of(missingData.fragment()));
        assertThatThrownBy(() -> append(missing, firstUri, stores, spool))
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
        var secondResult = append(second, firstUri, stores, spool);
        String secondUri = pointer(db);
        var secondInventory = inventory(second, firstInventory);
        var secondMetadata = readMetadata(second, secondInventory, stores, spool);
        assertThat(secondResult.publishedVersion()).isEqualTo(secondMetadata.currentSnapshot().snapshotId());
        assertThat(secondUri).isEqualTo(secondMetadata.metadataFileLocation())
                .endsWith(TableMetadataParser.getFileExtension(compression));
        assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(2);
        assertThat(count(db, "iceberg_catalog_publication_members")).isEqualTo(10);
        assertThat(journal.getReceipt(second.plan().executionId()).orElseThrow().publication()).isEqualTo(secondResult);
        assertThatThrownBy(() -> append(competing, firstUri, stores, spool))
                .hasMessageContaining("Stale Iceberg SDK catalog pointer");
        assertThat(journal.getEntry(competing.plan().executionId()).orElseThrow().state())
                .isEqualTo(WriteCommitState.PENDING);
        assertThat(journal.getReceipt(competing.plan().executionId())).isEmpty();
        assertThat(slots(db, competing)).isEqualTo(1);
        assertThat(count(db, "iceberg_catalog_publications")).isEqualTo(2);
        rows(second, secondInventory, stores, spool, 7L, 9L);
        historicalRows(second, secondInventory, stores, spool, firstMetadata.currentSnapshot().snapshotId(), 7L);
        assertThat(append(first, baseUri, stores, spool)).isEqualTo(firstResult);
        assertThat(pointer(db)).isEqualTo(secondUri);
        var mismatched = new IcebergCatalogPublication.Request(baseUri, secondUri);
        assertThatThrownBy(() -> first.authority().publishIceberg(first.owner(), first.plan(), mismatched))
                .hasMessageContaining("replay differs");
        assertThat(pointer(db)).isEqualTo(secondUri);
    }

    private record Draft(Path path, DataFile file) {
        byte[] fragment() {
            return ("[" + ContentFileParser.toJson(file, IcebergWriteObjectAuthorityIntegrationTest.SPEC) + "]")
                    .getBytes(StandardCharsets.UTF_8);
        }
    }

    private static Draft draft(String root, Path spool, long value) throws IOException {
        var local = spool.resolve("worker-" + UUID.randomUUID() + ".parquet");
        var spec = IcebergWriteObjectAuthorityIntegrationTest.SPEC;
        var schema = IcebergWriteObjectAuthorityIntegrationTest.SCHEMA;
        DataWriter<Record> writer = Parquet.writeData(org.apache.iceberg.Files.localOutput(local.toFile()))
                .schema(schema).withSpec(spec).createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var row = GenericRecord.create(schema);
            row.setField("id", value);
            writer.write(row);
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

    private static org.pangrova.connector.api.commit.NativeWriteFinalization append(
            IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture, String baseUri,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws IOException {
        return fixture.authority().appendIceberg(fixture.owner(), fixture.plan(), baseUri,
                (intent, declaration, authority, base, admitted) ->
                    IcebergAppendCandidate.prepare(intent, declaration, authority, base, admitted, stores.get(),
                            spool, limits()));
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
                assertThat(record.state()).isEqualTo(CatalogWriteObjectReservation.State.VERIFIED);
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
                assertThat(pointer(db)).isEqualTo(uri);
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
        try (var c = db.getConnection(); var read = c.prepareStatement("""
                SELECT metadata_location FROM iceberg_tables WHERE catalog_name='lake'
                AND table_namespace='db' AND table_name='docs' AND iceberg_type='TABLE'
                """); var row = read.executeQuery()) {
            if (!row.next()) throw new IllegalStateException("SDK table is missing");
            return row.getString(1);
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
