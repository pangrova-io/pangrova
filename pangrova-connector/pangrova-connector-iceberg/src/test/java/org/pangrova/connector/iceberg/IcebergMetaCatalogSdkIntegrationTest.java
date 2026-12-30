package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.exceptions.ServiceUnavailableException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.types.enums.PangrovaType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Local SDK fixture qualification of the production Iceberg connector on the
 * Meta-managed catalog path. The factory creates the official SDK catalog and
 * TableOperations implementation; the authority fixture stores only bounded
 * namespace/table bindings and the current/previous metadata-location pointer
 * with exact CAS. Native metadata JSON, manifests, snapshots and Parquet data
 * remain in the warehouse, not in the authority fixture.
 *
 * <p>This is not a live external REST/SDK catalog deployment. The server-side
 * state machine qualification plus the Java client TLS protocol test cover the
 * remaining wire boundary.</p>
 */
class IcebergMetaCatalogSdkIntegrationTest {
    private static final String CATALOG = "lake";
    private static final String NAMESPACE = "raw";
    private static final TableIdentifier TABLE = TableIdentifier.of(NAMESPACE, "events");
    private static final String ACTOR_PRINCIPAL = "alice";

    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return ACTOR_PRINCIPAL; }
        @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
        @Override public Optional<String> getSchema() { return Optional.of(NAMESPACE); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant-a"); }
    };

    private static final Schema INITIAL_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

    @TempDir Path warehouse;

    @Test
    void metaTypeRequiresAuthorityAndExternalCatalogNeverUsesIt() {
        var factory = new IcebergConnectorFactory();
        var config = Map.of("type", "meta", "warehouse", warehouse.toUri().toString());
        assertThatThrownBy(() -> factory.create(CATALOG, config, () -> Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("verified internal Meta managed catalog authority");
        assertThatThrownBy(() -> factory.create(CATALOG, config, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("verified internal Meta managed catalog authority");
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3", "oss"})
    void scopedStorageRequiresTheExplicitMetaAuthorityAndRejectsAnotherBackend(String scheme) {
        String prefix = "native.storage." + scheme + ".";
        String other = "s3".equals(scheme) ? "oss" : "s3";
        var config = new java.util.HashMap<>(Map.of("type", "meta", "warehouse", scheme + "://bucket/warehouse",
                prefix + "endpoint", "https://storage.example.com", prefix + "region",
                "oss".equals(scheme) ? "cn-hangzhou" : "us-east-1",
                prefix + "path-style-access", "true", prefix + "tls-enabled", "true",
                prefix + "access-key", "fixture", prefix + "secret-key", "fixture-secret"));
        var factory = new IcebergConnectorFactory();
        factory.validateConfiguration(config);
        assertThatThrownBy(() -> factory.create(CATALOG, config, () -> Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("verified internal Meta");
        assertThatThrownBy(() -> IcebergScopedFileIO.create(config))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("JDBC");
        var authority = new FixtureAuthority();
        var connector = factory.create(CATALOG, config, context(authority));
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            assertThat(authority.namespace(NAMESPACE)).isPresent();
        } finally {
            connector.shutdown();
        }
        for (String key : List.of("uri", "native.storage." + other + ".endpoint", "io-impl", "jdbc.user")) {
            var mixed = new java.util.HashMap<>(config);
            mixed.put(key, "other");
            assertThatThrownBy(() -> factory.create(CATALOG, mixed, context(authority)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        config.remove("type");
        assertThatThrownBy(() -> factory.create(CATALOG, config, context(authority)))
                .isInstanceOf(IllegalArgumentException.class);
        config.put("type", "meta");
        config.put("warehouse", other + "://bucket/warehouse");
        assertThatThrownBy(() -> factory.create(CATALOG, config, context(authority)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void namespacePatchCannotUseAnotherNamespacesRevision() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of("owner", "source"));
            metadata.createSchema(SESSION, "foreign", Map.of("owner", "other"));
            authority.wrongNamespace = true;
            assertThatThrownBy(() -> metadata.alterSchemaProperties(
                    SESSION, NAMESPACE, Map.of("next", "three"), List.of("owner")))
                    .isInstanceOf(ServiceUnavailableException.class);
            assertThat(authority.namespace(NAMESPACE).orElseThrow().revision()).isEqualTo(1);
            assertThat(authority.namespace("foreign").orElseThrow().revision()).isEqualTo(1);
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void namespacePatchReportsTheBoundReceiptWithoutReadingANewerRevision() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of("old", "one"));
            int reads = authority.namespaceReads;
            var mutation = metadata.alterSchemaProperties(
                    SESSION, NAMESPACE, Map.of("old", "two"), List.of("old", "missing"));
            assertThat(mutation.updated()).containsExactly("old");
            assertThat(mutation.removed()).isEmpty();
            assertThat(mutation.missing()).containsExactly("missing");
            assertThat(authority.namespaceReads).isEqualTo(reads + 1);
            assertThat(authority.namespace(NAMESPACE).orElseThrow().properties()).containsEntry("old", "two");

            authority.staleNamespaceAck = true;
            assertThatThrownBy(() -> metadata.alterSchemaProperties(
                    SESSION, NAMESPACE, Map.of("new", "three"), List.of("old")))
                    .isInstanceOf(ServiceUnavailableException.class);
            assertThat(authority.namespace(NAMESPACE).orElseThrow().revision()).isEqualTo(3);
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void namespacePatchUsesOneRevisionForUpdatesAndRemovalsEvenOnLostAck() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of("old", "one"));
            var applied = metadata.alterSchemaProperties(
                    SESSION, NAMESPACE, Map.of("new", "two"), List.of("old", "missing"));
            assertThat(applied.updated()).containsExactly("new");
            assertThat(applied.removed()).containsExactly("old");
            assertThat(applied.missing()).containsExactly("missing");
            assertThat(authority.namespace(NAMESPACE).orElseThrow().revision()).isEqualTo(2);
            assertThat(metadata.schemaProperties(SESSION, NAMESPACE)).contains(Map.of("new", "two"));

            authority.loseNamespaceUpdateAck = true;
            assertThatThrownBy(() -> metadata.alterSchemaProperties(
                    SESSION, NAMESPACE, Map.of("next", "three"), List.of("new")))
                    .isInstanceOf(ServiceUnavailableException.class);
            assertThat(metadata.schemaProperties(SESSION, NAMESPACE)).contains(Map.of("next", "three"));
            assertThat(authority.namespace(NAMESPACE).orElseThrow().revision()).isEqualTo(3);
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void lostNamespacePropertyAcknowledgementsDoNotReplayUpdatesOrRemovals() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of("owner", "data"));
            authority.loseNamespaceUpdateAck = true;
            assertThatThrownBy(() -> metadata.alterSchemaProperties(
                    SESSION, NAMESPACE, Map.of("owner", "platform"), List.of()))
                    .isInstanceOf(ServiceUnavailableException.class);
            assertThat(authority.namespace(NAMESPACE).orElseThrow().revision()).isEqualTo(2);
            assertThat(metadata.schemaProperties(SESSION, NAMESPACE)).contains(Map.of("owner", "platform"));

            assertThatThrownBy(() -> metadata.alterSchemaProperties(
                    SESSION, NAMESPACE, Map.of(), List.of("owner")))
                    .isInstanceOf(ServiceUnavailableException.class);
            assertThat(authority.namespace(NAMESPACE).orElseThrow().revision()).isEqualTo(3);
            assertThat(metadata.schemaProperties(SESSION, NAMESPACE)).contains(Map.of());
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void lostTableAcknowledgementPreservesTheCommittedSnapshotAndManifests() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var catalog = metadata.catalog();
            IcebergCatalogSessionScope.run(SESSION, () -> {
                authority.loseTableAck = true;
                assertThatThrownBy(() -> catalog.createTable(TABLE, INITIAL_SCHEMA))
                        .isInstanceOf(CommitStateUnknownException.class)
                        .hasMessageContaining("create table");
                var table = catalog.loadTable(TABLE);
                var record = GenericRecord.create(table.schema()).copy(Map.of("id", 7L, "name", "seven"));
                assertThatThrownBy(() -> append(table, record))
                        .hasCauseInstanceOf(CommitStateUnknownException.class);

                var reloaded = catalog.loadTable(TABLE);
                var snapshot = reloaded.currentSnapshot();
                assertThat(snapshot).isNotNull();
                assertThat(reloaded.io().newInputFile(snapshot.manifestListLocation()).exists()).isTrue();
                assertThat(snapshot.allManifests(reloaded.io())).isNotEmpty().allSatisfy(manifest ->
                        assertThat(reloaded.io().newInputFile(manifest.path()).exists()).isTrue());
                assertThat(readIds(reloaded, OptionalLong.empty())).containsExactly(7L);
                assertThat(authority.table(NAMESPACE, TABLE.name()).orElseThrow().headRevision()).isEqualTo(2);

                authority.loseTableAck = false;
                authority.denyTableCommit = true;
                assertThatThrownBy(() -> reloaded.updateProperties().set("denied", "yes").commit())
                        .isInstanceOf(NotAuthorizedException.class)
                        .hasMessageContaining("permission revoked");
                assertThat(authority.table(NAMESPACE, TABLE.name()).orElseThrow().headRevision()).isEqualTo(2);
            });
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void lostCreateAckReopensOriginalEmptyTableAcrossCatalogRestartBeforeFirstAppend() throws Exception {
        var authority = new FixtureAuthority();
        var first = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) first.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            authority.loseTableAck = true;
            IcebergCatalogSessionScope.run(SESSION, () -> assertThatThrownBy(() ->
                    metadata.catalog().createTable(TABLE, INITIAL_SCHEMA))
                    .isInstanceOf(CommitStateUnknownException.class));
        } finally {
            first.shutdown();
        }
        var initial = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
        var original = warehouseBytes();
        assertThat(original).hasSize(1);
        assertThat(initial.headRevision()).isOne();
        authority.loseTableAck = false;
        var reopened = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) reopened.getMetadata(SESSION);
            var catalog = metadata.catalog();
            var name = new SchemaTableName(NAMESPACE, TABLE.name());
            var originalHandle = metadata.getTableHandle(SESSION, name);
            IcebergCatalogSessionScope.run(SESSION, () -> {
                var table = catalog.loadTable(TABLE);
                assertThat(table.currentSnapshot()).isNull();
            });
            assertThat(warehouseBytes()).isEqualTo(original);
            IcebergCatalogSessionScope.run(SESSION, () -> {
                var table = catalog.loadTable(TABLE);
                append(table, GenericRecord.create(table.schema()).copy(Map.of("id", 7L, "name", "seven")));
                assertThat(readIds(catalog.loadTable(TABLE), OptionalLong.empty())).containsExactly(7L);
            });
            var current = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
            assertThat(current.headRevision()).isEqualTo(2);
            assertThat(current.tableUuid()).isEqualTo(initial.tableUuid());
            assertThat(current.previousMetadataLocation()).isEqualTo(initial.metadataLocation());
            assertThat(warehouseBytes()).containsAllEntriesOf(original);
            assertThat(metadata.bindRead(SESSION, originalHandle).snapshotId()).isEmpty();
            assertThat(metadata.bindRead(SESSION, metadata.getTableHandle(SESSION, name)).snapshotId()).isPresent();
            assertThatThrownBy(() -> metadata.beginInsert(SESSION, originalHandle))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("exact current accepted snapshot");
            IcebergCatalogSessionScope.run(SESSION, () -> {
                assertThat(catalog.dropTable(TABLE, false)).isTrue();
                catalog.createTable(TABLE, INITIAL_SCHEMA);
            });
            assertThatThrownBy(() -> metadata.bindRead(SESSION, originalHandle))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("identity changed");
        } finally {
            reopened.shutdown();
        }
    }

    @Test
    void mismatchedAppliedReceiptsDoNotProveCreationOrCommit() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var catalog = metadata.catalog();
            IcebergCatalogSessionScope.run(SESSION, () -> {
                authority.wrongTableAck = true;
                assertThatThrownBy(() -> catalog.createTable(TABLE, INITIAL_SCHEMA))
                        .isInstanceOf(CommitStateUnknownException.class);
                var table = catalog.loadTable(TABLE);
                assertThatThrownBy(() -> table.updateProperties().set("verified", "yes").commit())
                        .isInstanceOf(CommitStateUnknownException.class);
                assertThat(catalog.loadTable(TABLE).properties()).containsEntry("verified", "yes");
                assertThat(authority.table(NAMESPACE, TABLE.name()).orElseThrow().headRevision()).isEqualTo(2);
                return null;
            });
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void authoritativeBindingMustMatchTheActualMetadataBeforePublication() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var catalog = metadata.catalog();
            var table = IcebergCatalogSessionScope.run(SESSION, () -> catalog.createTable(TABLE, INITIAL_SCHEMA));
            var key = FixtureAuthority.key(NAMESPACE, TABLE.name());
            var selected = authority.tbl.get(key);
            var before = warehouseBytes();
            for (int changed = 0; changed < 3; changed++) {
                var forged = new FixtureAuthority.TableRecord(NAMESPACE, TABLE.name(),
                        changed == 0 ? java.util.UUID.randomUUID().toString() : selected.tableUuid(),
                        changed == 1 ? selected.location() + "-other" : selected.location(),
                        selected.metadataLocation(), null,
                        changed == 2 ? (selected.formatVersion() == 1 ? 2 : 1) : selected.formatVersion());
                authority.tbl.put(key, forged);
                assertThatThrownBy(() -> IcebergCatalogSessionScope.run(SESSION, () -> catalog.loadTable(TABLE)))
                        .isInstanceOf(ServiceUnavailableException.class);
                assertThatThrownBy(() -> IcebergCatalogSessionScope.run(SESSION, table::refresh))
                        .isInstanceOf(ServiceUnavailableException.class);
                authority.tbl.put(key, selected);
                IcebergCatalogSessionScope.run(SESSION, table::refresh);
            }
            assertThat(warehouseBytes()).isEqualTo(before);
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void rejectedLocationChangeLeavesNoMetadataFileAndPreservesHead() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var table = IcebergCatalogSessionScope.run(SESSION,
                    () -> metadata.catalog().createTable(TABLE, INITIAL_SCHEMA));
            var selected = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
            var before = warehouseBytes();
            String elsewhere = warehouse.resolve("another-root").toUri().toString();
            assertThatThrownBy(() -> IcebergCatalogSessionScope.run(SESSION,
                    () -> table.updateLocation().setLocation(elsewhere).commit()))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThat(authority.table(NAMESPACE, TABLE.name())).contains(selected);
            assertThat(warehouseBytes()).isEqualTo(before);
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void managedCatalogRejectsSdkMetadataDeletionBeforeWritingOrPublishing() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var catalog = metadata.catalog();
            var initial = warehouseBytes();
            assertThatThrownBy(() -> IcebergCatalogSessionScope.run(SESSION, () -> catalog.buildTable(TABLE, INITIAL_SCHEMA)
                    .withProperty(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true").create()))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED);
            assertThat(authority.table(NAMESPACE, TABLE.name())).isEmpty();
            assertThat(warehouseBytes()).isEqualTo(initial);
            var table = IcebergCatalogSessionScope.run(SESSION, () -> catalog.buildTable(TABLE, INITIAL_SCHEMA)
                    .withProperty(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "false")
                    .withProperty(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1").create());
            var first = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
            IcebergCatalogSessionScope.run(SESSION, () ->
                    table.updateProperties().set("test.version", "2").commit());
            var current = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
            var before = warehouseBytes();
            assertThatThrownBy(() -> IcebergCatalogSessionScope.run(SESSION, () -> table.updateProperties()
                    .set(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true").commit()))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED);
            assertThat(authority.table(NAMESPACE, TABLE.name())).contains(current);
            assertThat(warehouseBytes()).isEqualTo(before);
            IcebergCatalogSessionScope.run(SESSION, () ->
                    table.updateProperties().set("test.version", "3").commit());
            assertThat(table.io().newInputFile(first.metadataLocation()).exists()).isTrue();
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void registrationCannotAdoptAMetadataDeletionPolicy() throws Exception {
        try (var external = new HadoopCatalog(new Configuration(), warehouse.resolve("external").toString())) {
            external.createNamespace(Namespace.of(NAMESPACE));
            var adopted = external.buildTable(TABLE, INITIAL_SCHEMA)
                    .withProperty(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true").create();
            var location = metadataLocation(adopted);
            var authority = new FixtureAuthority();
            var connector = createConnector(authority);
            try {
                var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
                metadata.createSchema(SESSION, NAMESPACE, Map.of());
                var bytes = warehouseBytes();
                assertThatThrownBy(() -> IcebergCatalogSessionScope.run(SESSION,
                        () -> metadata.catalog().registerTable(TABLE, location)))
                        .isInstanceOf(UnsupportedOperationException.class)
                        .hasMessageContaining(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED);
                assertThat(authority.table(NAMESPACE, TABLE.name())).isEmpty();
                assertThat(warehouseBytes()).isEqualTo(bytes);
                adopted.updateProperties().remove(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED).commit();
                adopted.refresh();
                var safe = metadataLocation(adopted);
                IcebergCatalogSessionScope.run(SESSION, () -> {
                    var registered = metadata.catalog().registerTable(TABLE, safe);
                    assertThatThrownBy(registered::expireSnapshots).isInstanceOf(UnsupportedOperationException.class);
                    assertThat(metadataLocation(registered)).isEqualTo(safe);
                });
            } finally {
                connector.shutdown();
            }
        }
    }

    @Test
    void managedExpirationRejectsPhysicalCleanupAndKeepsTheOriginalVersionReadable() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var catalog = metadata.catalog();
            var table = IcebergCatalogSessionScope.run(SESSION, () -> {
                var created = catalog.createTable(TABLE, INITIAL_SCHEMA);
                append(created, GenericRecord.create(created.schema()).copy(Map.of("id", 41L, "name", "old")));
                return created;
            });
            var original = metadataLocation(table);
            long first = table.currentSnapshot().snapshotId();
            IcebergCatalogSessionScope.run(SESSION, () -> {
                append(table, GenericRecord.create(table.schema()).copy(Map.of("id", 42L, "name", "new")));
                table.refresh();
            });
            var before = warehouseBytes();
            var current = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
            var attempted = new ArrayList<String>();
            IcebergCatalogSessionScope.run(SESSION, () -> {
                var reloaded = catalog.loadTable(TABLE);
                assertThatThrownBy(reloaded::expireSnapshots).isInstanceOf(UnsupportedOperationException.class);
                assertThatThrownBy(() -> table.expireSnapshots().expireSnapshotId(first).commit())
                        .isInstanceOf(UnsupportedOperationException.class);
                assertThatThrownBy(() -> table.expireSnapshots().expireSnapshotId(first)
                        .deleteWith(attempted::add).commit()).isInstanceOf(UnsupportedOperationException.class);
                assertThatThrownBy(() -> table.newTransaction().expireSnapshots().expireSnapshotId(first)
                        .deleteWith(attempted::add).commit()).isInstanceOf(UnsupportedOperationException.class);
                assertThatThrownBy(() -> table.newTransaction().table().expireSnapshots().expireSnapshotId(first)
                        .deleteWith(attempted::add).commit()).isInstanceOf(UnsupportedOperationException.class);
            });
            assertThat(attempted).isEmpty();
            assertThat(authority.table(NAMESPACE, TABLE.name())).contains(current);
            assertThat(warehouseBytes()).isEqualTo(before);
            IcebergCatalogSessionScope.run(SESSION, () -> {
                assertThat(IcebergSnapshotExpiration.commit(catalog, table, 1,
                        Instant.now().plusSeconds(60).toEpochMilli())).isEqualTo(1);
                table.refresh();
                assertThat(table.snapshot(first)).isNull();
                assertThat(readIds(table, OptionalLong.empty())).containsExactlyInAnyOrder(41L, 42L);
            });
            assertThat(warehouseBytes()).containsAllEntriesOf(before);
            var retained = new BaseTable(new StaticTableOperations(original, table.io()), "original");
            assertThat(readIds(retained, OptionalLong.of(first))).containsExactly(41L);
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void managedManifestRewriteKeepsOldFilesAndInvalidatesPreparedExpiration() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var catalog = metadata.catalog();
            var table = IcebergCatalogSessionScope.run(SESSION, () -> {
                var created = catalog.buildTable(TABLE, INITIAL_SCHEMA)
                        .withProperty(TableProperties.MANIFEST_MERGE_ENABLED, "false").create();
                append(created, GenericRecord.create(created.schema()).copy(Map.of("id", 7L, "name", "first")));
                append(created, GenericRecord.create(created.schema()).copy(Map.of("id", 8L, "name", "second")));
                created.refresh();
                return created;
            });
            var original = metadataLocation(table);
            long snapshot = table.currentSnapshot().snapshotId();
            var bytes = warehouseBytes();
            var prepared = IcebergCatalogSessionScope.run(SESSION, () -> IcebergSnapshotExpiration.prepare(
                    catalog, table, 1, Instant.now().plusSeconds(60).toEpochMilli()));
            var result = IcebergCatalogSessionScope.run(SESSION, () -> IcebergManifestRewrite.execute(table));
            assertThat(result.counts().orElseThrow().replaced()).isEqualTo(2);
            assertThat(result.snapshotId()).isPresent();
            var after = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
            assertThatThrownBy(() -> IcebergCatalogSessionScope.run(SESSION, prepared::commit))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact maintenance");
            assertThat(authority.table(NAMESPACE, TABLE.name())).contains(after);
            assertThat(warehouseBytes()).containsAllEntriesOf(bytes);
            var retained = new BaseTable(new StaticTableOperations(original, table.io()), "original");
            assertThat(readIds(retained, OptionalLong.of(snapshot))).containsExactlyInAnyOrder(7L, 8L);
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void externalCatalogStillPurgesOnOrdinaryDrop() throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of(NAMESPACE));
            var table = catalog.createTable(TABLE, INITIAL_SCHEMA);
            var original = metadataLocation(table);
            var metadata = new IcebergMetadata(catalog, CATALOG);
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName(NAMESPACE, TABLE.name()));
            assertThat(metadata.supportsAutomaticMaterializationRetirement()).isTrue();
            assertThat(table.io().newInputFile(original).exists()).isTrue();
            metadata.dropTable(SESSION, handle);
            assertThat(catalog.tableExists(TABLE)).isFalse();
            assertThat(table.io().newInputFile(original).exists()).isFalse();
        }
    }

    @Test
    void concurrentHeadChangeAndLostDropAcknowledgementNeverPurgeFiles() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            IcebergCatalogSessionScope.run(SESSION, () -> metadata.catalog().createTable(TABLE, INITIAL_SCHEMA));
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName(NAMESPACE, TABLE.name()));
            var original = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
            var bytes = warehouseBytes();
            authority.advanceBeforeDrop = true;
            assertThatThrownBy(() -> metadata.dropTable(SESSION, handle))
                    .isInstanceOf(CommitFailedException.class)
                    .hasMessageContaining("compare-and-set conflict");
            assertThat(authority.table(NAMESPACE, TABLE.name()).orElseThrow().headRevision())
                    .isEqualTo(original.headRevision() + 1);
            assertThat(warehouseBytes()).isEqualTo(bytes);
            authority.advanceBeforeDrop = false;
            authority.loseDropAck = true;
            var current = metadata.getTableHandle(SESSION, new SchemaTableName(NAMESPACE, TABLE.name()));
            assertThatThrownBy(() -> metadata.dropTable(SESSION, current))
                    .isInstanceOf(ServiceUnavailableException.class);
            assertThat(authority.table(NAMESPACE, TABLE.name())).isEmpty();
            assertThat(warehouseBytes()).isEqualTo(bytes);
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void dropUnbindsOnlyTheSelectedTableAndKeepsTheOriginalSnapshotReadable() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var catalog = metadata.catalog();
            var original = IcebergCatalogSessionScope.run(SESSION, () -> {
                var table = catalog.createTable(TABLE, INITIAL_SCHEMA);
                append(table, GenericRecord.create(table.schema()).copy(Map.of("id", 13L, "name", "original")));
                return table;
            });
            var pointer = metadataLocation(original);
            long snapshot = original.currentSnapshot().snapshotId();
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName(NAMESPACE, TABLE.name()));
            var bytes = warehouseBytes();
            metadata.dropTable(SESSION, handle);
            assertThat(authority.table(NAMESPACE, TABLE.name())).isEmpty();
            assertThat(warehouseBytes()).isEqualTo(bytes);
            IcebergCatalogSessionScope.run(SESSION, () -> catalog.createTable(TABLE, INITIAL_SCHEMA));
            var replacement = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
            assertThat(replacement.tableUuid()).isNotEqualTo(original.uuid().toString());
            assertThat(replacement.location()).isNotEqualTo(original.location());
            assertThatThrownBy(() -> metadata.dropTable(SESSION, handle))
                    .isInstanceOf(CommitFailedException.class);
            assertThat(authority.table(NAMESPACE, TABLE.name())).contains(replacement);
            var retained = new BaseTable(new StaticTableOperations(pointer, original.io()), "original");
            assertThat(retained.uuid()).isEqualTo(original.uuid());
            assertThat(readIds(retained, OptionalLong.of(snapshot))).containsExactly(13L);
        } finally {
            connector.shutdown();
        }
    }

    private Map<Path, String> warehouseBytes() throws java.io.IOException {
        var result = new LinkedHashMap<Path, String>();
        try (var files = Files.walk(warehouse)) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                result.put(file, org.pangrova.common.crypto.Sha256Digests.sha256Hex(Files.readAllBytes(file)));
            }
        }
        return result;
    }

    @Test
    void staleHandleCannotDropAReplacementOrANewerHead() {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var catalog = metadata.catalog();
            IcebergCatalogSessionScope.run(SESSION, () -> {
                var table = catalog.createTable(TABLE, INITIAL_SCHEMA);
                var handle = metadata.getTableHandle(SESSION, new SchemaTableName(NAMESPACE, TABLE.name()));
                table.updateProperties().set("version", "two").commit();
                var current = authority.table(NAMESPACE, TABLE.name());
                assertThatThrownBy(() -> metadata.dropTable(SESSION, handle))
                        .isInstanceOf(CommitFailedException.class);
                assertThat(authority.table(NAMESPACE, TABLE.name())).isEqualTo(current);
                assertThat(catalog.dropTable(TABLE, false)).isTrue();
                assertThat(catalog.dropTable(TABLE, false)).isFalse();
                var next = catalog.createTable(TABLE, INITIAL_SCHEMA);
                assertThatThrownBy(() -> metadata.dropTable(SESSION, handle))
                        .isInstanceOf(CommitFailedException.class);
                assertThat(catalog.loadTable(TABLE).uuid()).isEqualTo(next.uuid());
            });
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void managedPurgeAndAutomaticPhysicalRetirementAreUnsupportedBeforeUnbinding() {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var catalog = metadata.catalog();
            IcebergCatalogSessionScope.run(SESSION, () -> {
                var table = catalog.createTable(TABLE, INITIAL_SCHEMA);
                var current = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
                assertThatThrownBy(() -> catalog.dropTable(TABLE, true))
                        .isInstanceOf(UnsupportedOperationException.class);
                assertThatThrownBy(() -> catalog.dropTable(TABLE)).isInstanceOf(UnsupportedOperationException.class);
                assertThat(metadata.supportsAutomaticMaterializationRetirement()).isFalse();
                var handle = metadata.getTableHandle(SESSION, new SchemaTableName(NAMESPACE, TABLE.name()));
                var allocation = org.pangrova.connector.iceberg.handle.IcebergTableIdentity.of(
                        ((HasTableOperations) table).operations().current());
                assertThatThrownBy(() -> metadata.retireMaterializationOutput(
                        SESSION, handle, allocation, OptionalLong.empty()))
                        .isInstanceOf(UnsupportedOperationException.class);
                assertThat(authority.table(NAMESPACE, TABLE.name())).contains(current);
                assertThat(table.io().newInputFile(current.metadataLocation()).exists()).isTrue();
            });
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void officialSdkCreateWriteCommitEvolutionRetentionRenameAndConflict() throws Exception {
        var authority = new FixtureAuthority();
        var connector = createConnector(authority);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            assertThat(metadata.catalog()).isInstanceOf(MetaIcebergCatalog.class);
            assertThat(metadata.listSchemaNames(SESSION)).isEmpty();

            metadata.createSchema(SESSION, NAMESPACE, Map.of("owner", "data"));
            assertThat(metadata.listSchemaNames(SESSION)).containsExactly(NAMESPACE);
            assertThat(metadata.schemaProperties(SESSION, NAMESPACE)).contains(Map.of("owner", "data"));
            var namespaceBefore = authority.namespace(NAMESPACE).orElseThrow();
            assertThat(namespaceBefore.revision()).isEqualTo(1);

            var declaration = new ConnectorTableMetadata(new SchemaTableName(NAMESPACE, TABLE.name()),
                    List.of("id", "name"),
                    List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                            new ConnectorTableMetadata.Column("name", PangrovaType.VARCHAR)),
                    Map.of("format-version", "2"));
            metadata.createTable(SESSION, declaration);

            var created = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
            assertThat(created.headRevision()).isEqualTo(1);
            assertThat(created.formatVersion()).isEqualTo(2);
            assertThat(created.tableUuid()).isNotBlank();
            String prefix = warehouse.toUri().toString().replaceAll("/$", "")
                    + "/" + NAMESPACE + "/" + TABLE.name() + "-";
            assertThat(created.location()).startsWith(prefix);
            assertThat(UUID.fromString(created.location().substring(prefix.length())).version()).isEqualTo(4);
            assertThat(created.previousMetadataLocation()).isNull();
            assertThat(Path.of(java.net.URI.create(created.metadataLocation()))).exists();
            assertThat(authority.storedFieldCount()).isEqualTo(8);
            assertThat(metadata.listTables(SESSION, Optional.of(NAMESPACE)))
                    .containsExactly(new SchemaTableName(NAMESPACE, TABLE.name()));

            var catalog = metadata.catalog();
            IcebergCatalogSessionScope.run(SESSION, () -> {
                var table = catalog.loadTable(TABLE);
                assertThat(table.schema().asStruct().fields()).extracting(Types.NestedField::name)
                        .containsExactly("id", "name");
                append(table, GenericRecord.create(table.schema()).copy(Map.of("id", 1L, "name", "one")));
                table.refresh();
                long firstSnapshot = table.currentSnapshot().snapshotId();
                var afterAppend = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
                assertThat(afterAppend.headRevision()).isEqualTo(2);
                assertThat(afterAppend.metadataLocation()).isEqualTo(metadataLocation(table));
                assertThat(afterAppend.previousMetadataLocation()).isEqualTo(created.metadataLocation());
                assertThat(Path.of(java.net.URI.create(afterAppend.metadataLocation()))).exists();
                assertThat(table.history()).hasSize(1);
                assertThat(readIds(table, OptionalLong.empty())).containsExactly(1L);

                table.updateSchema().addColumn("note", Types.StringType.get()).commit();
                table.refresh();
                assertThat(table.schema().findField("note").type()).isEqualTo(Types.StringType.get());
                assertThat(table.schemas()).hasSizeGreaterThan(1);
                var afterEvolution = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
                assertThat(afterEvolution.headRevision()).isEqualTo(3);
                assertThat(afterEvolution.previousMetadataLocation()).isEqualTo(afterAppend.metadataLocation());
                assertThat(Path.of(java.net.URI.create(afterEvolution.metadataLocation()))).exists();
                var evolved = GenericRecord.create(table.schema());
                evolved.setField("id", 2L);
                evolved.setField("name", "two");
                evolved.setField("note", "kept");
                append(table, evolved);
                table.refresh();
                assertThat(table.history()).hasSize(2);
                assertThat(readIds(table, OptionalLong.empty())).containsExactlyInAnyOrder(1L, 2L);
                assertThat(readIds(table, OptionalLong.of(firstSnapshot))).containsExactly(1L);

                table.manageSnapshots().createTag("v1", firstSnapshot).commit();
                table.refresh();
                assertThat(table.refs()).containsKey("v1");
                assertThat(table.history()).hasSize(2);
                table.manageSnapshots().removeTag("v1").commit();
                table.refresh();
                assertThat(table.refs()).doesNotContainKey("v1");
                assertThat(IcebergSnapshotExpiration.commit(catalog, table, 1,
                        Instant.now().plusSeconds(60).toEpochMilli())).isEqualTo(1);
                table.refresh();
                assertThat(table.history()).hasSize(1);
                assertThat(table.currentSnapshot()).isNotNull();
                long retained = table.currentSnapshot().snapshotId();
                assertThat(readIds(table, OptionalLong.of(retained))).containsExactlyInAnyOrder(1L, 2L);
                assertThat(authority.table(NAMESPACE, TABLE.name()).orElseThrow().headRevision()).isEqualTo(7);
            });

            var splitHandle = metadata.getTableHandle(SESSION, new SchemaTableName(NAMESPACE, TABLE.name()));
            assertThat(splitHandle).isNotNull();
            var splitSource = connector.getSplitManager().getSplits(ConnectorTransactionHandle.empty(),
                    SESSION, splitHandle, DynamicFilter.ALL, Constraint.EMPTY);
            try {
                assertThat(splitSource.getNextBatch(100)).isNotEmpty();
            } finally {
                splitSource.close();
            }

            metadata.createSchema(SESSION, "archive", Map.of());
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName(NAMESPACE, TABLE.name()));
            assertThat(handle).isNotNull();
            var beforeRename = authority.table(NAMESPACE, TABLE.name()).orElseThrow();
            metadata.renameTable(SESSION, handle, "archive", "events_v2");
            assertThat(metadata.getTableHandle(SESSION, new SchemaTableName(NAMESPACE, TABLE.name()))).isNull();
            assertThat(authority.table(NAMESPACE, TABLE.name())).isEmpty();
            var renamed = authority.table("archive", "events_v2").orElseThrow();
            assertThat(renamed.tableUuid()).isEqualTo(created.tableUuid());
            assertThat(renamed.metadataLocation()).isEqualTo(beforeRename.metadataLocation());
            assertThat(renamed.headRevision()).isGreaterThan(7);
            IcebergCatalogSessionScope.run(SESSION, () -> {
                var renamedTable = metadata.catalog().loadTable(TableIdentifier.of("archive", "events_v2"));
                assertThat(renamedTable.uuid().toString()).isEqualTo(created.tableUuid());
                renamedTable.updateProperties().set("renamed", "true").commit();
                renamedTable.refresh();
                assertThat(renamedTable.properties()).containsEntry("renamed", "true");
                assertThat(readIds(renamedTable, OptionalLong.empty())).containsExactlyInAnyOrder(1L, 2L);
            });

            metadata.createTable(SESSION, new ConnectorTableMetadata(
                    new SchemaTableName("archive", "conflict"),
                    List.of("id"), List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                    Map.of("format-version", "2", "commit.retry.num-retries", "0")));
            var conflictId = TableIdentifier.of("archive", "conflict");
            IcebergCatalogSessionScope.run(SESSION, () -> {
                var table = metadata.catalog().loadTable(conflictId);
                var beforeConflict = authority.table("archive", "conflict").orElseThrow();
                authority.conflictNextTableCommits = 1;
                assertThatThrownBy(() -> table.updateProperties().set("loser", "stale").commit())
                        .isInstanceOf(CommitFailedException.class);
                assertThat(authority.observedConflicts).isEqualTo(1);
                assertThat(authority.table("archive", "conflict").orElseThrow().metadataLocation())
                        .isEqualTo(beforeConflict.metadataLocation());
                table.refresh();
                assertThat(table.properties()).doesNotContainKey("loser");
                table.updateProperties().set("loser", "retried").commit();
                table.refresh();
                assertThat(table.properties()).containsEntry("loser", "retried");
            });

            assertThatThrownBy(() -> metadata.dropSchema(SESSION, "archive"))
                    .isInstanceOf(org.pangrova.connector.api.exception.SchemaNotEmptyException.class);
            var conflictHandle = metadata.getTableHandle(SESSION,
                    new SchemaTableName("archive", "conflict"));
            metadata.dropTable(SESSION, conflictHandle);
            assertThat(authority.table("archive", "conflict")).isEmpty();
            var renamedHandle = metadata.getTableHandle(SESSION,
                    new SchemaTableName("archive", "events_v2"));
            metadata.dropTable(SESSION, renamedHandle);
            assertThat(authority.table("archive", "events_v2")).isEmpty();
            metadata.dropSchema(SESSION, "archive");
            assertThat(authority.namespace("archive")).isEmpty();
            IcebergCatalogSessionScope.run(SESSION, () ->
                    assertThatThrownBy(() -> metadata.catalog().loadTable(conflictId))
                            .isInstanceOf(NoSuchTableException.class));

            authority.deny = true;
            assertThatThrownBy(() -> metadata.listSchemaNames(SESSION))
                    .isInstanceOf(NotAuthorizedException.class);
            assertThatThrownBy(() -> metadata.createSchema(SESSION, "denied", Map.of()))
                    .isInstanceOf(NotAuthorizedException.class);
        } finally {
            connector.shutdown();
        }
    }

    @Test
    void ordinaryOriginalOwnerReceivesTheOnlyNativeEmptyOutputBeforeCatalogCas() throws Exception {
        class OriginalOwner extends FixtureAuthority implements ManagedTableCatalogAuthority.OriginalCreate {
            int outputs;

            @Override
            public boolean requiresOrdinaryOrigin(Actor actor, String ns, String name, String root, int format) {
                return format == 2;
            }

            @Override
            public Receipt createOrdinaryTable(Actor actor, String ns, String name, String uuid, String root,
                                                String uri, byte[] bytes, java.util.Map<Integer,String> fields) {
                try {
                    var path = Path.of(java.net.URI.create(uri));
                    // The plugin must not first write through its own FileIO.
                    assertThat(Files.exists(path)).isFalse();
                    var parsed = IcebergPublicationMetadata.read(new org.apache.iceberg.inmemory.InMemoryInputFile(uri, bytes));
                    assertThat(parsed.uuid()).isEqualTo(uuid);
                    assertThat(fields).isEqualTo(parsed.schema().columns().stream().collect(java.util.stream.Collectors.toMap(
                            org.apache.iceberg.types.Types.NestedField::fieldId,org.apache.iceberg.types.Types.NestedField::name)));
                    assertThat(parsed.location()).isEqualTo(root);
                    assertThat(parsed.schema().columns()).extracting(org.apache.iceberg.types.Types.NestedField::name)
                            .containsExactlyElementsOf(INITIAL_SCHEMA.columns().stream().map(org.apache.iceberg.types.Types.NestedField::name).toList());
                    IcebergPublicationMetadata.requireInitial(parsed);
                    Files.createDirectories(path.getParent());
                    Files.write(path, bytes, java.nio.file.StandardOpenOption.CREATE_NEW);
                    outputs++;
                    return super.createTable(actor, ns, name, uuid, root, uri, 2);
                } catch (java.io.IOException exception) {
                    throw new java.io.UncheckedIOException(exception);
                }
            }

            @Override
            public Receipt createTable(Actor actor, String ns, String name, String uuid, String root,
                                       String uri, int format) {
                throw new AssertionError("URI-only CREATE bypassed the original SDK output");
            }
        }
        var owner = new OriginalOwner();
        var connector = createConnector(owner);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, NAMESPACE, Map.of());
            var table = IcebergCatalogSessionScope.run(SESSION, () -> metadata.catalog()
                    .buildTable(TABLE, INITIAL_SCHEMA).withProperty("format-version", "2").create());
            assertThat(table.currentSnapshot()).isNull();
            assertThat(owner.outputs).isOne();
        } finally {
            connector.shutdown();
        }
    }

    private Connector createConnector(FixtureAuthority authority) {
        return new IcebergConnectorFactory().create(CATALOG,
                Map.of("type", "meta", "warehouse", warehouse.toUri().toString()), context(authority));
    }

    private static ConnectorContext context(FixtureAuthority authority) {
        return new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
                return Optional.empty();
            }
            @Override public Optional<ManagedTableCatalogAuthority> managedTableCatalogAuthority() {
                return Optional.of(authority);
            }
        };
    }

    private static List<Long> readIds(Table table, OptionalLong snapshot) {
        var ids = new ArrayList<Long>();
        var builder = IcebergGenerics.read(table);
        if (snapshot.isPresent()) builder.useSnapshot(snapshot.getAsLong());
        try (var rows = builder.build()) {
            for (Record row : rows) ids.add((Long) row.getField("id"));
        } catch (Exception failure) {
            throw new RuntimeException("Cannot read local Iceberg fixture rows", failure);
        }
        return ids;
    }

    private static void append(Table table, Record record) {
        try {
            var writer = Parquet.writeData(table.io().newOutputFile(
                            table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                    .forTable(table).schema(table.schema()).withSpec(table.spec())
                    .createWriterFunc(GenericParquetWriter::create).build();
            try (writer) {
                writer.write(record);
            }
            table.newAppend().appendFile(writer.toDataFile()).commit();
            table.refresh();
        } catch (Exception failure) {
            throw new RuntimeException("Cannot append local Iceberg fixture data", failure);
        }
    }

    private static String metadataLocation(Table table) {
        return ((HasTableOperations) table).operations().current().metadataFileLocation();
    }

    /** Local test authority fixture; deliberately stores only names and current/previous pointers. */
    private static class FixtureAuthority implements ManagedTableCatalogAuthority {
        private final Map<String, Long> namespaceRevisions = new LinkedHashMap<>();
        private final Map<String, Long> headRevisions = new LinkedHashMap<>();
        private final Map<String, String> tabledUuid = new LinkedHashMap<>();
        volatile boolean deny;
        volatile boolean loseTableAck;
        volatile boolean wrongTableAck;
        volatile boolean advanceBeforeDrop;
        volatile boolean loseDropAck;
        volatile boolean loseNamespaceUpdateAck;
        volatile boolean denyTableCommit;
        volatile int conflictNextTableCommits;
        int observedConflicts;

        private record NsRecord(String name, Map<String, String> properties) {}
        private record TableRecord(String namespace, String table, String tableUuid,
                                   String location, String metadataLocation,
                                   String previousMetadataLocation, int formatVersion) {}

        private final Map<String, NsRecord> ns = new LinkedHashMap<>();
        private final Map<String, TableRecord> tbl = new LinkedHashMap<>();

        synchronized Optional<ManagedTableCatalogAuthority.Namespace> namespace(String name) {
            var record = ns.get(name);
            return record == null ? Optional.empty() : Optional.of(new ManagedTableCatalogAuthority.Namespace(
                    record.name(), record.properties(), namespaceRevisions.get(name)));
        }

        synchronized Optional<ManagedTableCatalogAuthority.Table> table(String namespace, String table) {
            var record = tbl.get(key(namespace, table));
            return record == null ? Optional.empty() : Optional.of(new ManagedTableCatalogAuthority.Table(
                    record.namespace(), record.table(), record.tableUuid(), record.location(),
                    record.metadataLocation(), record.previousMetadataLocation(),
                    record.formatVersion(), headRevisions.get(key(namespace, table))));
        }

        synchronized int storedFieldCount() {
            return ManagedTableCatalogAuthority.Table.class.getRecordComponents().length;
        }

        @Override public synchronized ManagedTableCatalogAuthority.Observation listNamespaces(Actor actor) {
            check(actor);
            return new ManagedTableCatalogAuthority.Observation(true, new ArrayList<>(mappedNamespaces()), List.of());
        }

        private boolean wrongNamespace;
        private boolean staleNamespaceAck;
        private int namespaceReads;

        @Override public synchronized ManagedTableCatalogAuthority.Observation namespace(Actor actor, String namespace) {
            check(actor);
            namespaceReads++;
            var record = ns.get(wrongNamespace ? "foreign" : namespace);
            if (record == null) return new ManagedTableCatalogAuthority.Observation(false, List.of(), List.of());
            return new ManagedTableCatalogAuthority.Observation(true,
                    List.of(new ManagedTableCatalogAuthority.Namespace(record.name(), record.properties(),
                            namespaceRevisions.get(namespace))), List.of());
        }

        @Override public synchronized ManagedTableCatalogAuthority.Observation listTables(Actor actor, String namespace) {
            check(actor);
            if (!ns.containsKey(namespace)) {
                return new ManagedTableCatalogAuthority.Observation(false, List.of(), List.of());
            }
            var out = new ArrayList<ManagedTableCatalogAuthority.Table>();
            for (var entry : new ArrayList<>(tbl.values())) {
                if (entry.namespace().equals(namespace)) {
                    out.add(new ManagedTableCatalogAuthority.Table(entry.namespace(), entry.table(),
                            entry.tableUuid(), entry.location(), entry.metadataLocation(),
                            entry.previousMetadataLocation(), entry.formatVersion(),
                            headRevisions.get(key(namespace, entry.table()))));
                }
            }
            return new ManagedTableCatalogAuthority.Observation(true, List.of(), out);
        }

        @Override public synchronized ManagedTableCatalogAuthority.Observation table(Actor actor, String namespace,
                                                                             String table) {
            check(actor);
            return table(namespace, table)
                    .map(value -> new ManagedTableCatalogAuthority.Observation(true, List.of(), List.of(value)))
                    .orElseGet(() -> new ManagedTableCatalogAuthority.Observation(false, List.of(), List.of()));
        }

        @Override public synchronized ManagedTableCatalogAuthority.Receipt createNamespace(Actor actor, String namespace,
                                                              Map<String, String> properties) {
            check(actor);
            if (ns.containsKey(namespace)) return ManagedTableCatalogAuthority.Receipt.conflict("namespace exists");
            ns.put(namespace, new NsRecord(namespace, Map.copyOf(properties)));
            namespaceRevisions.put(namespace, 1L);
            return new ManagedTableCatalogAuthority.Receipt(ManagedTableCatalogAuthority.Outcome.APPLIED, 1, 0, null, "applied");
        }

        @Override public synchronized ManagedTableCatalogAuthority.Receipt alterNamespace(Actor actor, String namespace, long expectedRevision,
                                                            Map<String, String> updates, List<String> removals) {
            check(actor);
            var record = ns.get(namespace);
            if (record == null || namespaceRevisions.get(namespace) != expectedRevision) {
                return ManagedTableCatalogAuthority.Receipt.conflict("namespace revision");
            }
            var merged = new LinkedHashMap<>(record.properties());
            for (String removal : removals) merged.remove(removal);
            merged.putAll(updates);
            long next = expectedRevision + 1;
            ns.put(namespace, new NsRecord(namespace, Map.copyOf(merged)));
            namespaceRevisions.put(namespace, next);
            if (staleNamespaceAck) return new Receipt(Outcome.APPLIED, expectedRevision, 0, null, "stale");
            if (loseNamespaceUpdateAck) return Receipt.unknown("namespace update acknowledgement lost");
            return new ManagedTableCatalogAuthority.Receipt(ManagedTableCatalogAuthority.Outcome.APPLIED, next, 0, null, "applied");
        }

        @Override public synchronized ManagedTableCatalogAuthority.Receipt dropNamespace(Actor actor, String namespace, long expectedRevision) {
            check(actor);
            if (!ns.containsKey(namespace) || namespaceRevisions.get(namespace) != expectedRevision
                    || tbl.values().stream().anyMatch(value -> value.namespace().equals(namespace))) {
                return ManagedTableCatalogAuthority.Receipt.conflict("namespace revision or non-empty");
            }
            long revision = expectedRevision;
            ns.remove(namespace);
            namespaceRevisions.remove(namespace);
            return new ManagedTableCatalogAuthority.Receipt(ManagedTableCatalogAuthority.Outcome.APPLIED, revision, 0, null, "applied");
        }

        @Override public synchronized ManagedTableCatalogAuthority.Receipt createTable(Actor actor, String namespace, String table,
                                                          String tableUuid, String location, String metadataLocation,
                                                          int formatVersion) {
            check(actor);
            if (!ns.containsKey(namespace) || tbl.containsKey(key(namespace, table))) {
                return ManagedTableCatalogAuthority.Receipt.conflict("namespace or table");
            }
            String key = key(namespace, table);
            tbl.put(key, new TableRecord(namespace, table, tableUuid, location, metadataLocation,
                    null, formatVersion));
            headRevisions.put(key, 1L);
            if (loseTableAck) return Receipt.unknown("creation acknowledgement lost");
            if (wrongTableAck) {
                return new Receipt(Outcome.APPLIED, namespaceRevisions.get(namespace),
                        1, metadataLocation + "-wrong", "invalid receipt");
            }
            return new ManagedTableCatalogAuthority.Receipt(ManagedTableCatalogAuthority.Outcome.APPLIED, namespaceRevisions.get(namespace), 1,
                    metadataLocation, "applied");
        }

        @Override public synchronized ManagedTableCatalogAuthority.Receipt commitTable(Actor actor, String namespace, String table,
                                                          String tableUuid, long expectedHeadRevision,
                                                          String expectedMetadataLocation, int formatVersion,
                                                          String nextMetadataLocation) {
            check(actor);
            if (denyTableCommit) return Receipt.denied("permission revoked");
            String key = key(namespace, table);
            var record = tbl.get(key);
            if (conflictNextTableCommits > 0) {
                conflictNextTableCommits--;
                observedConflicts++;
                return ManagedTableCatalogAuthority.Receipt.conflict("injected concurrent pointer advance");
            }
            if (record == null || !record.tableUuid().equals(tableUuid)
                    || headRevisions.get(key) != expectedHeadRevision
                    || !record.metadataLocation().equals(expectedMetadataLocation)) {
                return ManagedTableCatalogAuthority.Receipt.conflict("table pointer");
            }
            long next = expectedHeadRevision + 1;
            tbl.put(key, new TableRecord(namespace, table, tableUuid, record.location(),
                    nextMetadataLocation, record.metadataLocation(), formatVersion));
            headRevisions.put(key, next);
            if (loseTableAck) return Receipt.unknown("commit acknowledgement lost");
            if (wrongTableAck) {
                return new Receipt(Outcome.APPLIED, namespaceRevisions.get(namespace),
                        expectedHeadRevision, nextMetadataLocation, "invalid receipt");
            }
            return new ManagedTableCatalogAuthority.Receipt(ManagedTableCatalogAuthority.Outcome.APPLIED, namespaceRevisions.get(namespace), next,
                    nextMetadataLocation, "applied");
        }

        @Override public synchronized ManagedTableCatalogAuthority.Receipt renameTable(Actor actor,
                String namespace, String table, String tableUuid,
                  long expectedHeadRevision, String expectedMetadataLocation,
                                                          String newNamespace, String newTable) {
            check(actor);
            String oldKey = key(namespace, table);
            String newKey = key(newNamespace, newTable);
            var record = tbl.get(oldKey);
            if (record == null || !record.tableUuid().equals(tableUuid)
                    || !ns.containsKey(newNamespace) || tbl.containsKey(newKey)
                    || headRevisions.get(oldKey) != expectedHeadRevision
                    || !record.metadataLocation().equals(expectedMetadataLocation)) {
                return ManagedTableCatalogAuthority.Receipt.conflict("rename");
            }
            long next = expectedHeadRevision + 1;
            tbl.remove(oldKey);
            headRevisions.remove(oldKey);
            tbl.put(newKey, new TableRecord(newNamespace, newTable, record.tableUuid(), record.location(),
                    record.metadataLocation(), record.previousMetadataLocation(), record.formatVersion()));
            headRevisions.put(newKey, next);
            return new ManagedTableCatalogAuthority.Receipt(ManagedTableCatalogAuthority.Outcome.APPLIED,
                    Math.max(namespaceRevisions.get(namespace), namespaceRevisions.get(newNamespace)),
                    next, record.metadataLocation(), "applied");
        }

        @Override public synchronized ManagedTableCatalogAuthority.Receipt dropTable(Actor actor,
                String namespace, String table, String tableUuid,
                long expectedHeadRevision, String expectedMetadataLocation) {
            check(actor);
            String key = key(namespace, table);
            if (advanceBeforeDrop) {
                headRevisions.computeIfPresent(key, (ignored, revision) -> revision + 1);
            }
            var record = tbl.get(key);
            if (record == null || !record.tableUuid().equals(tableUuid)
                    || headRevisions.get(key) != expectedHeadRevision
                    || !record.metadataLocation().equals(expectedMetadataLocation)) {
                return ManagedTableCatalogAuthority.Receipt.conflict("drop table");
            }
            tbl.remove(key);
            headRevisions.remove(key);
            if (loseDropAck) return Receipt.unknown("drop acknowledgement lost");
            return new ManagedTableCatalogAuthority.Receipt(ManagedTableCatalogAuthority.Outcome.APPLIED, namespaceRevisions.get(namespace),
                    expectedHeadRevision, null, "applied");
        }

        private void check(Actor actor) {
            if (deny) throw new SecurityException("denied");
            if (actor == null || !"tenant-a".equals(actor.tenant())
                    || !ACTOR_PRINCIPAL.equals(actor.principal())) {
                throw new SecurityException("actor mismatch");
            }
        }

        private List<ManagedTableCatalogAuthority.Namespace> mappedNamespaces() {
            var out = new ArrayList<ManagedTableCatalogAuthority.Namespace>();
            for (var entry : ns.entrySet()) {
                out.add(new ManagedTableCatalogAuthority.Namespace(entry.getValue().name(),
                        entry.getValue().properties(), namespaceRevisions.get(entry.getKey())));
            }
            return out;
        }

        private static String key(String namespace, String table) {
            return namespace + '\0' + table;
        }
    }
}
