package org.pangrova.testing.integration.catalog;

import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import com.google.protobuf.ByteString;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergReservedFileIO;
import org.pangrova.connector.iceberg.IcebergPublicationProof;
import org.pangrova.connector.iceberg.IcebergReservedWritePlan;
import org.pangrova.connector.iceberg.enums.IcebergOverwriteScope;
import org.pangrova.connector.iceberg.handle.IcebergDeclarationProperties;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcWriteCommitObjectAuthority;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual managed table, original journal, execution/authorization fences, migrated PG and SDK output. */
public class IcebergWriteObjectAuthorityIntegrationTest {
    private static final String HASH = "f".repeat(64);
    static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).build();

    @TempDir Path directory;

    @Test
    void managedIcebergS3ReceiptAuthority() throws Exception {
        exerciseFixture(StorageType.S3);
    }

    @Test
    void managedIcebergOssReceiptAuthority() throws Exception {
        exerciseFixture(StorageType.OSS);
    }

    private void exerciseFixture(StorageType provider) throws Exception {
        var storage = new PaimonSdkObjectStoreFixture(provider, Files.createDirectory(directory.resolve("objects")));
        exercise(MigratedPostgres.create(), provider, "https://storage.example.invalid",
                storage::provider, Files.createDirectory(directory.resolve("spool")));
        assertThat(storage.puts()).isGreaterThan(3);
        assertThat(storage.ranges()).isGreaterThan(3);
    }

    /** The same SDK and DB scenario can be driven by an independently owned real TLS provider fixture. */
    public static void exercise(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        var fixture = setup(db, provider, endpoint);
        var plan = fixture.plan();
        var location = fixture.location();
        var authority = fixture.authority().bind(fixture.owner(), plan);
        var journal = new JdbcWriteCommitJournal(db);

        var inventory = writeSdk(fixture, authority, stores, spool);
        assertDurableInventory(db, plan, inventory);
        assertThatThrownBy(() -> authority.reserve(plan.scope().tableRoot() + "/metadata/version-hint.text", 0, HASH))
                .hasMessageContaining("immutable Iceberg v2 SDK output layout");

        // A durable original submission may be observed after the logical gate;
        // a new physical submission may not enter once that gate closes.
        var pending = authority.reserve(plan.scope().tableRoot() + "/metadata/pending.avro", 1, HASH);
        var unknown = authority.reserve(plan.scope().tableRoot() + "/metadata/unknown.avro", 1, HASH);
        authority.start(unknown);
        assertThatThrownBy(() -> authority.start(unknown)).hasMessageContaining("do not resubmit");
        byte[] bytes = new byte[]{2, 4, 6};
        var late = authority.reserve(plan.scope().tableRoot() + "/metadata/late.avro", bytes.length,
                Sha256Digests.sha256Hex(bytes));
        authority.start(late);
        ExactObjectRevision original;
        try (var store = stores.get()) {
            original = store.accessor(location.profile()).putReservedRevision(location, relative(plan, late.uri()),
                    new ByteArrayInputStream(bytes), bytes.length, "application/octet-stream");
        }
        assertThat(journal.tryBeginPublication(fixture.intent(), fixture.owner().fencingToken())).isTrue();
        assertThatThrownBy(() -> authority.start(pending)).hasMessageContaining("sealed");
        assertThatThrownBy(() -> authority.reserve(plan.scope().tableRoot() + "/metadata/too-late.avro", 1, HASH))
                .hasMessageContaining("sealed");

        var anchorStore = new JdbcExecutionAnchorStore(db);
        assertThat(anchorStore.yield(fixture.owner())).isTrue();
        var recovery = anchorStore.tryAcquire(plan.executionId(), "recovery-node", "recovery-process",
                Duration.ofMinutes(10)).orElseThrow();
        assertThat(recovery.fencingToken()).isGreaterThan(fixture.owner().fencingToken());
        assertThatThrownBy(() -> authority.acknowledge(late, original))
                .isInstanceOf(org.pangrova.query.api.exception.ExecutionOwnerLostException.class);

        var current = fixture.authority().bind(recovery, plan);
        current.acknowledge(late, original);
        var recovered = recoverSlots(current);
        var recordedLate = recovered.stream().filter(recorded -> recorded.slot().uri().equals(late.uri()))
                .findFirst().orElseThrow();
        assertThat(recordedLate.state()).isEqualTo(CatalogWriteObjectState.ACKNOWLEDGED);
        assertThat(recordedLate.original()).contains(original);
        var proven = IcebergReservedFileIO.recoverAcknowledged(current, recordedLate.slot(), location, stores.get());
        assertThat(proven.version()).isEqualTo(original.versionId());
        assertThat(IcebergReservedFileIO.recoverAcknowledged(current, recordedLate.slot(), location, stores.get()))
                .isEqualTo(proven);
        var recordedUnknown = recovered.stream().filter(recorded -> recorded.slot().uri().equals(unknown.uri()))
                .findFirst().orElseThrow();
        assertThat(recordedUnknown.state()).isEqualTo(CatalogWriteObjectState.STARTED);
        assertThat(recordedUnknown.original()).isEmpty();
        assertThatThrownBy(() -> IcebergReservedFileIO.recoverAcknowledged(current, recordedUnknown.slot(),
                location, stores.get())).hasMessageContaining("acknowledgement is unknown");
        assertThatThrownBy(() -> deleteRedo(db, plan.executionId()))
                .hasMessageContaining("Physical write receipt uncertainty retains original redo");
        assertThat(journal.getEntry(plan.executionId())).isPresent();
        assertThat(journal.getReceipt(plan.executionId())).isEmpty();
        assertPendingReceipt(db, plan);
        assertThat(state(db, unknown.id())).isEqualTo("STARTED");
        assertThat(state(db, pending.id())).isEqualTo("RESERVED");
        assertThat(state(db, late.id())).isEqualTo("VERIFIED");
    }

    private static List<CatalogWriteObjectReservation.Recorded> recoverSlots(CatalogWriteObjectReservation.Authority current)
            throws IOException {
        var result = new ArrayList<CatalogWriteObjectReservation.Recorded>();
        UUID after = null;
        while (true) {
            var page = current.recoverPage(after, 2);
            if (page.isEmpty()) break;
            result.addAll(page);
            after = page.get(page.size() - 1).slot().id();
        }
        assertThat(result).hasSize(7);
        return List.copyOf(result);
    }

    private static void assertPendingReceipt(DataSource db, CatalogWriteObjectReservation.Plan plan) throws SQLException {
        try (var c = db.getConnection(); var read = c.prepareStatement(
                "SELECT state FROM write_commit_receipts WHERE query_id=? AND commit_fingerprint=?")) {
            read.setString(1, plan.executionId());
            read.setString(2, plan.fingerprint());
            try (var rows = read.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("PENDING");
            }
        }
    }

    private static Map<String, CatalogObjectMembership.Receipt> writeSdk(Fixture fixture,
            CatalogWriteObjectReservation.Authority authority, Supplier<ObjectStoreAccessorProvider> stores,
            Path spool) throws IOException {
        var plan = fixture.plan();
        String root = plan.scope().tableRoot();
        try (var io = IcebergReservedFileIO.open(authority, fixture.location(), stores.get(), spool,
                new IcebergReservedFileIO.Limits(1024 * 1024, 2 * 1024 * 1024, 256, 4), Map.of())) {
            var ops = new SdkOperations(io, fixture.metadata());
            var table = new BaseTable(ops, "managed-private-iceberg");
            String dataUri = root + "/data/part.parquet";
            DataWriter<Record> writer = Parquet.writeData(io.newOutputFile(dataUri)).schema(SCHEMA)
                    .withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
            try (writer) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("id", 7L);
                writer.write(row);
            }
            table.newFastAppend().appendFile(writer.toDataFile()).commit();
            var snapshot = table.currentSnapshot();
            var required = new ArrayList<CatalogObjectMembership.Required>();
            required.add(new CatalogObjectMembership.Required(dataUri, writer.toDataFile().fileSizeInBytes()));
            required.add(new CatalogObjectMembership.Required(ops.metadataUri, -1));
            required.add(new CatalogObjectMembership.Required(snapshot.manifestListLocation(), -1));
            for (var manifest : snapshot.allManifests(io)) {
                required.add(new CatalogObjectMembership.Required(manifest.path(), manifest.length()));
            }
            required.sort(Comparator.comparing(CatalogObjectMembership.Required::uri));
            var inventory = io.freeze();
            var receipts = required.stream().map(item -> inventory.get(item.uri())).toList();
            var membership = CatalogObjectMembership.verify(plan.scope(), required.iterator(), receipts.iterator());
            assertThat(membership.digest(plan.scope())).isEqualTo(
                    CatalogObjectMembership.retained(plan.scope(), receipts.iterator()).digest(plan.scope()));
            // No claim of catalog visibility; this is only verified staged physical membership.
            assertThat(inventory).hasSize(4);
            return inventory;
        }
    }

    private static Fixture setup(DataSource db, StorageType provider, String endpoint) throws SQLException {
        return setup(db, provider, endpoint, null);
    }

    static Fixture setup(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores) throws SQLException {
        return setup(db, provider, endpoint, stores, List.of(new byte[]{42}));
    }

    static Fixture setup(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, List<byte[]> winners) throws SQLException {
        return prepareInitial(db, provider, endpoint, stores).record(db, winners);
    }

    static Planned prepareInitial(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores) throws SQLException {
        return prepareInitial(db, provider, endpoint, stores, TableProperties.METADATA_COMPRESSION_DEFAULT);
    }

    static Planned prepareInitial(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, String metadataCompression) throws SQLException {
        return prepareInitial(db, provider, endpoint, stores, metadataCompression, SortOrder.unsorted());
    }

    static Planned prepareInitial(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, String metadataCompression, SortOrder sortOrder)
            throws SQLException {
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        String warehouse = scheme + "://fixture-bucket/warehouse";
        String prefix = "native.storage." + scheme + ".";
        var properties = new java.util.HashMap<>(Map.of("type", "jdbc", "warehouse", warehouse,
                prefix + "endpoint", endpoint,
                prefix + "region", provider == StorageType.OSS ? "cn-hangzhou" : "us-west-1",
                prefix + "path-style-access", "true"));
        properties.put(prefix + "tls-enabled",
                Boolean.toString("https".equals(java.net.URI.create(endpoint).getScheme())));
        properties.put(prefix + "access-key", "${ENV:ICEBERG_TEST_ACCESS_KEY}");
        properties.put(prefix + "secret-key", "${ENV:ICEBERG_TEST_SECRET_KEY}");
        if (stores != null) {
            try (var c = db.getConnection()) {
                properties.put("uri", c.getMetaData().getURL().split("\\?", 2)[0]);
                properties.put("jdbc.user", c.getMetaData().getUserName());
                properties.put("jdbc.schema-version", "V1");
                properties.put("jdbc.currentSchema", c.getSchema());
                if (db instanceof org.postgresql.ds.PGSimpleDataSource pg && pg.getPassword() != null) {
                    properties.put("jdbc.password", pg.getPassword());
                }
            }
        }
        var desc = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(desc);
        var deployment = new SourceCatalogDeployment("lake", desc.incarnationId(), 1);
        var declaration = new SourceCatalogDeclaration(deployment, "iceberg", properties, Set.of("tenant"));
        return prepareRegistered(db, declaration, stores, metadataCompression, sortOrder);
    }

    static Planned prepareRegistered(DataSource db, SourceCatalogDeclaration declaration,
            Supplier<ObjectStoreAccessorProvider> stores, String metadataCompression) throws SQLException {
        return prepareRegistered(db, declaration, stores, metadataCompression, SortOrder.unsorted());
    }

    private static Planned prepareRegistered(DataSource db, SourceCatalogDeclaration declaration,
            Supplier<ObjectStoreAccessorProvider> stores, String metadataCompression, SortOrder sortOrder)
            throws SQLException {
        String root = declaration.properties().get("warehouse") + "/db/docs";
        var location = IcebergReservedWritePlan.location(declaration, root);
        var tableProperties = new java.util.HashMap<>(Map.of(TableProperties.FORMAT_VERSION, "2",
                TableProperties.MANIFEST_MERGE_ENABLED, "false"));
        if (!TableProperties.METADATA_COMPRESSION_DEFAULT.equals(metadataCompression)) {
            tableProperties.put(TableProperties.METADATA_COMPRESSION, metadataCompression);
        }
        var metadata = TableMetadata.newTableMetadata(SCHEMA, SPEC, sortOrder, root, tableProperties);
        UUID tableId = UUID.randomUUID();
        UUID tableUuid = UUID.fromString(metadata.uuid());
        registerTable(db, declaration, tableId, tableUuid, root);
        return prepare(db, declaration, tableId, metadata, location, stores);
    }

    static Fixture nextWrite(DataSource db, Fixture previous, TableMetadata metadata,
            Supplier<ObjectStoreAccessorProvider> stores, List<byte[]> winners) throws SQLException {
        return prepare(db, previous.declaration(), previous.plan().controlTableId(), metadata, previous.location(),
                stores).record(db, winners, previous.plan().tenant(), previous.intent().principal());
    }

    static Fixture nextOverwrite(DataSource db, Fixture previous, TableMetadata metadata,
            Supplier<ObjectStoreAccessorProvider> stores, List<byte[]> winners) throws SQLException {
        return planOverwrite(db, previous, metadata, stores).record(db, winners);
    }

    static Planned planInitialAppend(DataSource db, SourceCatalogDeclaration declaration, UUID controlTable,
            TableMetadata metadata, Supplier<ObjectStoreAccessorProvider> stores) throws SQLException {
        var location = IcebergReservedWritePlan.location(declaration, metadata.location());
        return prepare(db, declaration, controlTable, metadata, location, stores);
    }

    static Planned planAppend(DataSource db, Fixture previous, TableMetadata metadata,
            Supplier<ObjectStoreAccessorProvider> stores) throws SQLException {
        return prepare(db, previous.declaration(), previous.plan().controlTableId(), metadata, previous.location(),
                stores, "INSERT", IcebergOverwriteScope.NONE);
    }

    static Planned planOverwrite(DataSource db, Fixture previous, TableMetadata metadata,
            Supplier<ObjectStoreAccessorProvider> stores) throws SQLException {
        return prepare(db, previous.declaration(), previous.plan().controlTableId(), metadata, previous.location(),
                stores, "OVERWRITE", IcebergOverwriteScope.WHOLE_TABLE);
    }

    private static Planned prepare(DataSource db, SourceCatalogDeclaration declaration, UUID tableId,
            TableMetadata metadata, ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores)
            throws SQLException {
        return prepare(db, declaration, tableId, metadata, location, stores, "INSERT", IcebergOverwriteScope.NONE);
    }

    private static Planned prepare(DataSource db, SourceCatalogDeclaration declaration, UUID tableId,
            TableMetadata metadata, ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores,
            String writeMode, IcebergOverwriteScope scope) throws SQLException {
        var deployment = declaration.deployment();
        String execution = UUID.randomUUID().toString();
        var owner = new JdbcExecutionAnchorStore(db).tryAcquire(execution, "node", "process",
                Duration.ofMinutes(10)).orElseThrow();
        byte[] binding = output(declaration, metadata, writeMode, scope);
        var target = new QualifiedTableName("lake", "db", "docs");
        var auth = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(new DeferredAuthorizationScope.TablePermission(target, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                        new WriteDeclarationSnapshot(target, HASH, HASH, false), List.of()))));
        var fence = new JdbcExecutionTransactionFence();
        var models = new JdbcCurrentModelAuthority();
        var tables = new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections());
        var security = stores == null
                ? new JdbcWriteCommitObjectAuthority.Security(fence, models, tables, IcebergReservedWritePlan::verify)
                : new JdbcWriteCommitObjectAuthority.Security(fence, models, tables, IcebergReservedWritePlan::verify,
                    (intent, current, original, request, admitted) ->
                        IcebergPublicationProof.verify(intent, current, original, request, admitted, stores.get()));
        return new Planned(owner, metadata, location, tableId, declaration, writeMode, binding, auth,
                new JdbcWriteCommitObjectAuthority(db, deployment, security));
    }

    record Planned(ExecutionAnchor owner, TableMetadata metadata, ObjectLocation location, UUID tableId,
            SourceCatalogDeclaration declaration, String writeMode, byte[] binding,
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt auth,
            JdbcWriteCommitObjectAuthority authority) {
        Fixture record(DataSource db, List<byte[]> winners) {
            return record(db, winners, "tenant", "alice");
        }

        Fixture record(DataSource db, List<byte[]> winners, String tenant, String principal) {
            String execution = owner.executionId();
            long base = metadata.currentSnapshot() == null ? -1 : metadata.currentSnapshot().snapshotId();
            var fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(execution, tenant,
                    "lake", "db.docs", writeMode, base, binding, principal, auth, null), winners);
            var entry = new WriteCommitEntry(execution, "lake", "db.docs", WriteCommitState.PENDING,
                    System.currentTimeMillis(), winners, writeMode, fingerprint, tenant, principal, auth, base,
                    binding, fingerprint, owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(),
                    null, null, null);
            new JdbcWriteCommitJournal(db).recordIntent(entry);
            var plan = new CatalogWriteObjectReservation.Plan(execution, fingerprint, declaration.deployment(),
                    tenant, "db", "docs", tableId, UUID.fromString(metadata.uuid()), base,
                    location.profile().type(), new CatalogObjectMembership.Scope(location.revisionScopeSha256(),
                            metadata.location()));
            return new Fixture(owner, entry, metadata, location, plan, authority, declaration);
        }
    }

    private static void registerTable(DataSource db, SourceCatalogDeclaration declaration, UUID tableId,
            UUID tableUuid, String root) throws SQLException {
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            try (var insert = c.prepareStatement("""
                    INSERT INTO table_control_registry
                    (table_id,catalog_name,schema_name,table_name,format,format_table_uuid,format_location,
                     ownership_mode,state,provenance,catalog_incarnation_id,catalog_revision)
                    VALUES(?,'lake','db','docs','ICEBERG',?,?,'MANAGED','ACTIVE','CREATED',?,1)
                    """)) {
                insert.setObject(1, tableId);
                insert.setString(2, tableUuid.toString());
                insert.setString(3, root);
                insert.setString(4, declaration.deployment().incarnation());
                insert.executeUpdate();
            }
            try (var insert = c.prepareStatement("""
                    INSERT INTO table_control_name_reservation(catalog_name,schema_name,table_name,table_id)
                    VALUES('lake','db','docs',?)
                    """)) {
                insert.setObject(1, tableId);
                insert.executeUpdate();
            }
            c.commit();
        }
    }

    private static byte[] output(SourceCatalogDeclaration declaration, TableMetadata metadata,
            String writeMode, IcebergOverwriteScope scope) {
        var handle = new IcebergOutputTableHandle("db", "docs", metadata.uuid(), metadata.location(),
                SchemaParser.toJson(metadata.schema()), PartitionSpecParser.toJson(metadata.spec()), 2,
                metadata.currentSnapshot() == null ? -1 : metadata.currentSnapshot().snapshotId(), writeMode,
                scope, Map.of(), IcebergDeclarationProperties.capture(metadata.properties()));
        var codec = new IcebergOutputHandleCodec();
        byte[] payload = codec.serialize(handle);
        var deployment = declaration.deployment();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider("iceberg").setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration));
        return WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder().setCatalog(catalog)
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setTypeUrl(codec.typeUrl())
                        .setCodecVersion(codec.codecVersion()).setPayload(ByteString.copyFrom(payload))
                        .setPayloadChecksum(ProtocolChecksums.sha256(payload))
                        .addAllWriteColumnNames(codec.writeColumnNames(handle)))).build().toByteArray();
    }

    private static void assertDurableInventory(DataSource db, CatalogWriteObjectReservation.Plan plan,
            Map<String, CatalogObjectMembership.Receipt> inventory) throws SQLException {
        try (var c = db.getConnection(); var read = c.prepareStatement(
                "SELECT * FROM write_commit_reserved_objects WHERE fingerprint=?")) {
            read.setString(1, plan.fingerprint());
            try (var rows = read.executeQuery()) {
                int count = 0;
                while (rows.next()) {
                    var receipt = inventory.get(rows.getString("uri"));
                    assertThat(rows.getString("state")).isEqualTo("VERIFIED");
                    assertThat(rows.getString("object_version")).isEqualTo(receipt.version());
                    assertThat(rows.getLong("bytes")).isEqualTo(receipt.bytes());
                    assertThat(HexFormat.of().formatHex(rows.getBytes("sha256"))).isEqualTo(receipt.sha256());
                    assertThat(rows.getObject("control_table_id", UUID.class)).isEqualTo(plan.controlTableId());
                    count++;
                }
                assertThat(count).isEqualTo(inventory.size());
            }
        }
    }

    private static String state(DataSource db, UUID slot) throws SQLException {
        try (var c = db.getConnection(); var read = c.prepareStatement(
                "SELECT state FROM write_commit_reserved_objects WHERE reservation=?")) {
            read.setObject(1, slot);
            try (var rows = read.executeQuery()) {
                if (!rows.next()) throw new AssertionError("Missing durable slot");
                return rows.getString(1);
            }
        }
    }

    private static void deleteRedo(DataSource db, String execution) throws SQLException {
        try (var c = db.getConnection(); var delete = c.prepareStatement(
                "DELETE FROM write_commit_journal WHERE query_id=?")) {
            delete.setString(1, execution);
            delete.executeUpdate();
        }
    }

    private static String relative(CatalogWriteObjectReservation.Plan plan, String uri) {
        return uri.substring(plan.scope().tableRoot().length() + 1);
    }

    record Fixture(ExecutionAnchor owner, WriteCommitEntry intent, TableMetadata metadata,
            ObjectLocation location, CatalogWriteObjectReservation.Plan plan, JdbcWriteCommitObjectAuthority authority,
            SourceCatalogDeclaration declaration) {}

    /** Official SDK metadata authoring hook, deliberately no external catalog pointer publication. */
    private static final class SdkOperations implements TableOperations {
        private final FileIO io;
        private TableMetadata current;
        private String metadataUri;

        private SdkOperations(FileIO io, TableMetadata current) {
            this.io = io;
            this.current = current;
        }

        @Override public TableMetadata current() { return current; }
        @Override public TableMetadata refresh() { return current; }
        @Override public FileIO io() { return io; }
        @Override public LocationProvider locationProvider() {
            return LocationProviders.locationsFor(current.location(), current.properties());
        }
        @Override public String metadataFileLocation(String name) { return current.location() + "/metadata/" + name; }
        @Override public void commit(TableMetadata base, TableMetadata updated) {
            if (base != current) throw new IllegalStateException("SDK staged metadata advanced");
            metadataUri = metadataFileLocation(UUID.randomUUID() + ".metadata.json");
            TableMetadataParser.write(updated, io.newOutputFile(metadataUri));
            current = updated;
        }
    }
}
