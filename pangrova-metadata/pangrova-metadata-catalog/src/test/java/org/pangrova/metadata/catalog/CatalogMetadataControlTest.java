package org.pangrova.metadata.catalog;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.exception.MetadataException;
import org.pangrova.metadata.api.exception.TableNotFoundException;
import org.pangrova.common.enums.PangrovaErrorCode;

import org.pangrova.metadata.testinfra.TestCatalogRegistry;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.metadata.api.resolution.ResolvedTable;
import org.pangrova.metadata.api.session.MetadataSessionContext;

import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.table.config.TableControlSettings;
import org.pangrova.persistence.table.memory.control.InMemoryTableControlStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.governance.runtime.classification.ColumnTagService;
import org.pangrova.governance.api.classification.TagChangedEvent;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.metadata.event.MetadataEventDispatcher;
import org.pangrova.metadata.api.object.ColumnMetadata;
import org.pangrova.metadata.api.object.ColumnType;
import org.pangrova.metadata.api.object.QualifiedTableRef;
import org.pangrova.metadata.api.object.TableMetadata;
import org.pangrova.metadata.schema.SchemaEvolutionValidator;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogMetadataControlTest {

    private CatalogMetadata service;
    private TestCatalogRegistry registry;
    private MetadataEventDispatcher dispatcher;
    private MutableConnectorMetadata connectorMetadata;

    @BeforeEach
    void setUp() {
        connectorMetadata = new MutableConnectorMetadata();
        dispatcher = new MetadataEventDispatcher();
        ConnectorHandleFactory factory = descriptor ->
                new ConnectorCatalogHandle(descriptor, new TestConnector(connectorMetadata));
        registry = new TestCatalogRegistry(memoryTableStores(), new TestCatalogDeployments(), factory, null, dispatcher);
        registry.register(new CatalogDescriptor(
                "cat", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));
        registry.initialize();
        service = new CatalogMetadata(
                registry, new TieredMetadataCache(), dispatcher,
                new SchemaEvolutionValidator(), 1_000L, Duration.ofMinutes(5));
    }

    @AfterEach
    void tearDown() {
        registry.shutdown();
        dispatcher.shutdown();
    }

    @Test
    void restoresConfiguredStatisticsWhenRestoringTableControl() {
        var configuredControl = registry.tableControl();
        var configuredStatistics = registry.tableStatistics();
        var override = new TableControlService(new InMemoryTableControlStore(),
                registry::requireCurrentCatalogIdentity, new TableControlSettings(true, true, Set.of()));

        registry.setTableControlService(override);
        assertThat(registry.tableStatistics()).isNotSameAs(configuredStatistics);

        registry.setTableControlService(configuredControl);
        assertThat(registry.tableStatistics()).isSameAs(configuredStatistics);
    }

    @Test
    void cachedReadsRejectARecreatedCatalogEvenWhenThePhysicalTableIsUnchanged() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        service.resolveTable(session(), ref("orders"));
        registry.unregister("cat");
        registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));

        assertThatThrownBy(() -> service.resolveTable(session(), ref("orders")))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                .hasMessageContaining("catalog deployment");
    }

    @Test
    void observedTableCacheIsScopedToItsCatalogDeployment() {
        connectorMetadata.create(new SchemaTableName("db", "external"), "first");
        assertThat(service.resolveTable(session(), ref("external")).versionToken()).contains("first:snapshot-1");
        registry.unregister("cat");
        registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));
        connectorMetadata.create(new SchemaTableName("db", "external"), "second");

        assertThat(service.resolveTable(session(), ref("external")).versionToken()).contains("second:snapshot-1");
    }

    @Test
    void resolutionRejectsAnOwnershipChangeDuringConnectorIo() {
        connectorMetadata.create(new SchemaTableName("db", "external"), "external");
        connectorMetadata.afterDeclaration = () -> {
            connectorMetadata.afterDeclaration = () -> {};
            registry.tableControl().registrations().adopt("cat", "db", "external", "alice",
                    Optional.of(new TableIdentity("ICEBERG", "external", "s3://bucket/db.external", "schema")),
                    Optional.of(TableVersionToken.of("ICEBERG", "external", "snapshot-1")));
        };

        assertThatThrownBy(() -> service.resolveTable(session(), ref("external")))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                .hasMessageContaining("ownership changed");
        assertThat(service.resolveTable(session(), ref("external")).ownershipMode()).isEqualTo(OwnershipMode.LINKED);
    }

    @Test
    void shadowDropRejectsARecreatedCatalogBeforeDeletingThePhysicalTable() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        var captured = registry.tableControl().find("cat", "db", "orders").orElseThrow();
        assertThat(registry.tableControl().enforcing()).isFalse();
        registry.unregister("cat");
        registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));

        assertThatThrownBy(() -> service.dropTable(session(), ref("orders")))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                .hasMessageContaining("catalog deployment");
        assertThat(connectorMetadata.tables).containsKey("db.orders");
        assertThat(registry.tableControl().find("cat", "db", "orders")).contains(captured);
    }

    @Test
    void cachedReadsCannotBypassAnIncompleteRename() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        service.resolveTable(session(), ref("orders"));
        var control = registry.tableControl();
        var expected = control.find("cat", "db", "orders").orElseThrow();
        var pending = control.renames().begin(expected, "db", "orders");

        assertThatThrownBy(() -> service.resolveTable(session(), ref("orders")))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                .hasMessageContaining("rename is incomplete");
        var handle = connectorMetadata.getTableHandle(null, new SchemaTableName("db", "orders"));
        control.renames().complete(pending, connectorMetadata.getTableIdentity(null, handle),
                connectorMetadata.observeVersion(null, handle));
        assertThat(service.resolveTable(session(), ref("orders")).tableId()).contains(expected.tableId());
    }

    @Test
    void dropCannotDeleteARecreatedTableWithTheOldOwnership() {
        registry.setTableControlService(new org.pangrova.table.ownership.TableControlService(
                new org.pangrova.persistence.table.memory.control.InMemoryTableControlStore(), registry::requireCurrentCatalogIdentity,
                new org.pangrova.table.config.TableControlSettings(true, true, Set.of())));
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        connectorMetadata.create(new SchemaTableName("db", "orders"), "replacement");

        assertThatThrownBy(() -> service.dropTable(session(), ref("orders")))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                .hasMessageContaining("identity");
        assertThat(connectorMetadata.tables).containsKey("db.orders");
        assertThat(registry.tableControl().find("cat", "db", "orders").orElseThrow().state())
                .isEqualTo(org.pangrova.table.api.enums.TableControlState.QUARANTINED);
    }

    @Test
    void catalogVisibleTableWithoutControlRecordIsObserved() {
        connectorMetadata.create(new SchemaTableName("db", "external"), "uuid-ext");

        ResolvedTable resolved = service.resolveTable(session(), ref("external"));

        assertThat(resolved.ownershipMode()).isEqualTo(OwnershipMode.OBSERVED);
        assertThat(resolved.tableId()).isEmpty();
        assertThat(resolved.versionToken()).contains("uuid-ext:snapshot-1");
    }

    @Test
    void cachedObservedResolutionIsInvalidatedAfterAdopt() {
        connectorMetadata.create(new SchemaTableName("db", "external"), "uuid-ext");
        assertThat(service.resolveTable(session(), ref("external")).ownershipMode())
                .isEqualTo(OwnershipMode.OBSERVED);
        var adopted = registry.tableControl().registrations().adopt("cat", "db", "external", "alice",
                Optional.of(new TableIdentity("ICEBERG", "uuid-ext", "s3://bucket/db.external", "schema")),
                Optional.of(TableVersionToken.of("ICEBERG", "uuid-ext", "snapshot-1")));

        ResolvedTable resolved = service.resolveTable(session(), ref("external"));
        assertThat(resolved.ownershipMode()).isEqualTo(OwnershipMode.LINKED);
        assertThat(resolved.tableId()).contains(adopted.tableId());
    }

    @Test
    void cachedResolutionCannotSurviveRetirementAndReregistrationWithTheSameVersion() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        ResolvedTable previous = service.resolveTable(session(), ref("orders"));
        registry.tableControl().registrations().markDropped(registry.tableControl().find("cat", "db", "orders").orElseThrow());
        var replacement = registry.tableControl().registrations().registerCreated("cat", "db", "orders", "alice",
                Optional.of(new TableIdentity("ICEBERG", "uuid-orders", "s3://bucket/db.orders", "schema")),
                Optional.of(TableVersionToken.of("ICEBERG", "uuid-orders", "snapshot-1"))).orElseThrow();

        ResolvedTable resolved = service.resolveTable(session(), ref("orders"));
        assertThat(resolved.controlRevision()).isEqualTo(previous.controlRevision());
        assertThat(resolved.versionToken()).isEqualTo(previous.versionToken());
        assertThat(resolved.tableId()).contains(replacement.tableId()).isNotEqualTo(previous.tableId());
    }

    @Test
    void controlledResolutionUsesTheRegistryVersionNotTheLiveConnectorVersion() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        connectorMetadata.setVersion("db.orders", "snapshot-9");

        assertThat(service.resolveTable(session(), ref("orders")).versionToken())
                .contains("uuid-orders:snapshot-1");
    }

    @Test
    void createTableRegistersManagedOwnershipAndVersion() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));

        ResolvedTable resolved = service.resolveTable(session(), ref("orders"));

        assertThat(resolved.ownershipMode()).isEqualTo(OwnershipMode.MANAGED);
        assertThat(resolved.tableId()).isPresent();
        assertThat(resolved.versionToken()).contains("uuid-orders:snapshot-1");
        assertThat(registry.tableControl().find("cat", "db", "orders")).get()
                .satisfies(record -> {
                    assertThat(record.ownerPrincipal()).isEqualTo("alice");
                    assertThat(record.formatTableUuid()).isEqualTo("uuid-orders");
                    assertThat(record.metadataRevision()).isEqualTo(1L);
                });
    }

    @Test
    void controlledResolutionCacheIsInvalidatedWhenTheObservedVersionChanges() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        assertThat(service.resolveTable(session(), ref("orders")).versionToken())
                .contains("uuid-orders:snapshot-1");

        registry.tableControl().registrations().registerCreated("cat", "db", "orders", "alice",
                Optional.of(new TableIdentity(
                        "ICEBERG", "uuid-orders", "s3://bucket/db.orders", "schema")),
                Optional.of(TableVersionToken.of("ICEBERG", "uuid-orders", "snapshot-2")));

        assertThat(service.resolveTable(session(), ref("orders")).versionToken())
                .contains("uuid-orders:snapshot-2");
    }

    @Test
    void dropTableReportsInitialAbsenceWithoutCallingConnectorMutation() {
        assertThatThrownBy(() -> service.dropTable(session(), ref("missing")))
                .isInstanceOf(TableNotFoundException.class);
        assertThat(connectorMetadata.dropCalls).isZero();
    }

    @Test
    void dropTableDoesNotReportInitialAbsenceAfterConnectorMutationStarts() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        connectorMetadata.dropFailure = new TableNotFoundException("Connector outcome unavailable");

        assertThatThrownBy(() -> service.dropTable(session(), ref("orders")))
                .isNotInstanceOf(TableNotFoundException.class)
                .isInstanceOfSatisfying(MetadataException.class, failure ->
                        assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.METADATA_METASTORE_ERROR));
        assertThat(connectorMetadata.dropCalls).isOne();
        assertThat(registry.tableControl().find("cat", "db", "orders")).isPresent();
    }

    @Test
    void dropTableRetiresTheControlRecord() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));

        service.dropTable(session(), ref("orders"));

        assertThat(registry.tableControl().find("cat", "db", "orders")).isEmpty();
        assertThat(connectorMetadata.tables).doesNotContainKey("db.orders");
    }

    @Test
    void persistedColumnTagsAreReplayedIntoGovernanceListeners() {
        service.createTable(session(), ref("external"), new TableMetadata("cat", "db", "external",
                List.of(new ColumnMetadata("email", ColumnType.of("VARCHAR"), true, "", Map.of())),
                Map.of(), List.of(), Map.of(), null, null));
        service.setTag(session(), ref("external"), "email", "pii_type", "PII_EMAIL");
        var reopened = new CatalogMetadata(registry, new TieredMetadataCache(), dispatcher,
                new SchemaEvolutionValidator());
        ColumnTagService tagService = reopened.columnTags().columnTagEvents();
        List<TagChangedEvent> events = new java.util.ArrayList<>();
        tagService.addListener(events::add);

        assertThat(reopened.columnTags().replayColumnTags()).isEqualTo(1);

        assertThat(events).singleElement().satisfies(event -> {
            assertThat(event.catalog()).isEqualTo("cat");
            assertThat(event.schema()).isEqualTo("db");
            assertThat(event.table()).isEqualTo("external");
            assertThat(event.columnName()).isEqualTo("email");
            assertThat(event.tagKey()).isEqualTo("pii_type");
            assertThat(event.newValue()).isEqualTo("PII_EMAIL");
        });
        assertThat(tagService.getTags("cat", "db", "external", "email"))
                .containsEntry("pii_type", "PII_EMAIL");
    }

    @Test
    void clearingTableTagsRemovesOnlyThatTablesTags() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        service.createTable(session(), ref("other"), tableMetadata("other"));
        service.setTag(session(), ref("orders"), "id", "classification", "sensitive");
        service.setTag(session(), ref("other"), "id", "classification", "internal");
        var tableId = registry.tableControl().find("cat", "db", "orders").orElseThrow().tableId();
        assertThat(service.clearTableTags(session(), tableId)).isEqualTo(1);
        assertThat(service.listTags(session(), ref("orders"), "id")).isEmpty();
        assertThat(service.listTags(session(), ref("other"), "id"))
                .containsEntry("classification", "internal");
    }

    @Test
    void tagApiResolvesCanonicalColumnsAndChecksTypesWithoutDdlPrechecks() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        declareColumns("orders", List.of(new ConnectorTableMetadata.Column("email",
                org.pangrova.types.enums.PangrovaType.VARCHAR)));
        service.setTag(session(), ref("orders"), "EMAIL", "pii_type", "PII_EMAIL");
        assertThat(service.listTags(session(), ref("orders"), "email"))
                .containsExactly(Map.entry("pii_type", "PII_EMAIL"));
        assertThat(service.listTags(session(), ref("orders"), "EMAIL"))
                .isEqualTo(service.listTags(session(), ref("orders"), "email"));
        assertThat(connectorMetadata.lastSession.getUser()).isEqualTo("alice");
        assertThat(connectorMetadata.lastSession.getProperties()).containsEntry("tenant_id", "default");
        service.unsetTag(session(), ref("orders"), "EMAIL", "pii_type");
        assertThat(service.listTags(session(), ref("orders"), "email")).isEmpty();

        declareColumns("orders", List.of(new ConnectorTableMetadata.Column("id",
                org.pangrova.types.enums.PangrovaType.BIGINT)));
        assertThatThrownBy(() -> service.setTag(session(), ref("orders"), "ID", "pii_type", "PII_EMAIL"))
                .hasMessageContaining("VARCHAR");
        assertThatThrownBy(() -> service.setTag(session(), ref("orders"), "missing", "classification", "private"))
                .hasMessageContaining("Column not found");
        assertThat(registry.tableGovernance().assignmentsFor("cat", "db", "orders")).isEmpty();
    }

    @Test
    void ambiguousCaseFoldedTagTargetIsRejectedWhileExactNamesRemainDistinct() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        declareColumns("orders", List.of(
                new ConnectorTableMetadata.Column("Email", org.pangrova.types.enums.PangrovaType.VARCHAR),
                new ConnectorTableMetadata.Column("email", org.pangrova.types.enums.PangrovaType.VARCHAR)));
        assertThatThrownBy(() -> service.setTag(session(), ref("orders"), "EMAIL", "pii_type", "PII_EMAIL"))
                .hasMessageContaining("ambiguous");
        service.setTag(session(), ref("orders"), "Email", "pii_type", "PII_EMAIL");
        assertThat(service.listTags(session(), ref("orders"), "email")).isEmpty();
        assertThat(service.listTags(session(), ref("orders"), "Email"))
                .containsEntry("pii_type", "PII_EMAIL");
    }

    @Test
    void tagApiRejectsUntypedPiiAndUnavailableSchemaEvidence() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        connectorMetadata.tables.put("db.orders", new ConnectorTableMetadata(
                new SchemaTableName("db", "orders"), List.of("id"), Map.of()));
        assertThatThrownBy(() -> service.setTag(session(), ref("orders"), "id", "pii_type", "PII_EMAIL"))
                .hasMessageContaining("declared type");
        connectorMetadata.schemaFingerprint = "";
        assertThatThrownBy(() -> service.setTag(session(), ref("orders"), "id", "classification", "private"))
                .hasMessageContaining("schema evidence");
        assertThat(registry.tableGovernance().assignmentsFor("cat", "db", "orders")).isEmpty();
    }

    @Test
    void tagApiQuarantinesExternalReplacementDuringColumnResolution() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        var original = registry.tableControl().find("cat", "db", "orders").orElseThrow();
        connectorMetadata.afterDeclaration = () -> connectorMetadata.create(
                new SchemaTableName("db", "orders"), "replacement");
        assertThatThrownBy(() -> service.setTag(session(), ref("orders"), "id", "classification", "private"))
                .hasMessageContaining("identity");
        assertThat(registry.tableControl().findById(original.tableId()).orElseThrow().state())
                .isEqualTo(org.pangrova.table.api.enums.TableControlState.QUARANTINED);
        assertThat(registry.tableGovernance().assignmentsFor(original.tableId())).isEmpty();
    }

    @Test
    void tagApiCannotRetargetAControlOwnerReplacedDuringResolution() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        var control = registry.tableControl();
        var original = control.find("cat", "db", "orders").orElseThrow();
        connectorMetadata.afterDeclaration = () -> {
            control.registrations().markDropped(original);
            control.registrations().registerCreated("cat", "db", "orders", "alice", Optional.of(new TableIdentity(
                    "ICEBERG", "uuid-orders", "s3://bucket/db.orders", "schema")), Optional.empty());
        };
        assertThatThrownBy(() -> service.setTag(session(), ref("orders"), "id", "classification", "private"))
                .hasMessageContaining("ownership");
        var replacement = control.find("cat", "db", "orders").orElseThrow();
        assertThat(replacement.tableId()).isNotEqualTo(original.tableId());
        assertThat(registry.tableGovernance().assignmentsFor(replacement.tableId())).isEmpty();
        assertThat(registry.tableGovernance().assignmentsFor(original.tableId())).isEmpty();
    }

    @Test
    void tagApiRejectsSchemaChangeDuringColumnResolution() {
        service.createTable(session(), ref("orders"), tableMetadata("orders"));
        connectorMetadata.afterDeclaration = () -> connectorMetadata.schemaFingerprint = "another-schema";
        assertThatThrownBy(() -> service.setTag(session(), ref("orders"), "id", "classification", "private"))
                .hasMessageContaining("schema evidence");
        assertThat(registry.tableGovernance().assignmentsFor("cat", "db", "orders")).isEmpty();
    }

    private void declareColumns(String table, List<ConnectorTableMetadata.Column> fields) {
        connectorMetadata.tables.put("db." + table, new ConnectorTableMetadata(new SchemaTableName("db", table),
                fields.stream().map(ConnectorTableMetadata.Column::name).toList(), fields, Map.of()));
    }

    private static QualifiedTableRef ref(String table) {
        return new QualifiedTableRef("cat", "db", table);
    }

    private static MetadataSessionContext session() {
        return new MetadataSessionContext(
                "alice", "cat", "db", "UTC", "en",
                Map.of(), "default", "", "query-control");
    }

    private static TableMetadata tableMetadata(String table) {
        return new TableMetadata("cat", "db", table,
                List.of(new ColumnMetadata("id", ColumnType.of("BIGINT"), true, "", Map.of())),
                Map.of(), List.of(), Map.of(), null, null);
    }

    static final class MutableConnectorMetadata implements ConnectorMetadata {

        private final Map<String, ConnectorTableMetadata> tables = new LinkedHashMap<>();
        private final Map<String, String> uuids = new LinkedHashMap<>();
        private final Map<String, String> versions = new LinkedHashMap<>();
        private String schemaFingerprint = "schema";
        private Runnable afterDeclaration = () -> { };
        private int dropCalls;
        private RuntimeException dropFailure;
        private ConnectorSession lastSession;

        void create(SchemaTableName name, String uuid) {
            tables.put(key(name), new ConnectorTableMetadata(name, List.of("id"), Map.of()));
            uuids.put(key(name), uuid);
        }

        void setVersion(String key, String version) {
            versions.put(key, version);
        }

        private static String key(SchemaTableName name) {
            return name.schema() + "." + name.table();
        }

        @Override
        public org.pangrova.connector.api.metadata.ConnectorOutputTableHandle createTable(
                ConnectorSession session, ConnectorTableMetadata table) {
            tables.put(key(table.table()), table);
            uuids.put(key(table.table()), "uuid-" + table.table().table());
            return null;
        }

        @Override
        public void dropTable(ConnectorSession session, ConnectorTableHandle handle) {
            dropCalls++;
            if (dropFailure != null) {
                throw dropFailure;
            }
            String key = ((TestHandle) handle).key;
            tables.remove(key);
            uuids.remove(key);
        }

        @Override
        public void beginQuery(org.pangrova.connector.api.query.ConnectorQueryAuthority authority) { }

        @Override
        public void cleanupQuery(org.pangrova.connector.api.query.ConnectorQueryAuthority authority) { }

        @Override
        public List<String> listSchemaNames(ConnectorSession session) {
            return List.of("db");
        }

        @Override
        public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
            // This double models tables only: it has no schema registry that a creation could be observed in.
            throw new UnsupportedOperationException("createSchema not supported");
        }

        @Override
        public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
            if (!listSchemaNames(session).contains(schemaName)) {
                throw new SchemaNotFoundException(schemaName);
            }
            return Optional.empty();
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
            return tables.values().stream().map(ConnectorTableMetadata::table).toList();
        }

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
            return tables.containsKey(key(name)) ? new TestHandle(key(name)) : null;
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle h) {
            lastSession = session;
            var declaration = tables.get(((TestHandle) h).key);
            afterDeclaration.run();
            return declaration;
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle h) {
            return Map.of();
        }

        @Override
        public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle h) {
            return TableStatistics.UNKNOWN;
        }

        @Override
        public Optional<TableIdentity> getTableIdentity(ConnectorSession session, ConnectorTableHandle handle) {
            String key = ((TestHandle) handle).key;
            return Optional.of(new TableIdentity(
                    "ICEBERG", uuids.get(key), "s3://bucket/" + key, schemaFingerprint));
        }

        @Override
        public Optional<TableVersionToken> observeVersion(ConnectorSession session, ConnectorTableHandle handle) {
            String key = ((TestHandle) handle).key;
            return Optional.of(TableVersionToken.of("ICEBERG", uuids.get(key),
                    versions.getOrDefault(key, "snapshot-1")));
        }
    }

    record TestHandle(String key) implements ConnectorTableHandle { }

    static final class TestConnector implements Connector {
        private final ConnectorMetadata metadata;

        TestConnector(ConnectorMetadata metadata) {
            this.metadata = metadata;
        }

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            return metadata;
        }

        @Override
        public ConnectorSplitManager getSplitManager() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void shutdown() { }
    }

    static final class TestCatalogDeployments implements org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository {
        @Override
        public Optional<CatalogDescriptor> findCatalogDescriptorRevision(String name, String incarnationId, long revision) {
            throw new UnsupportedOperationException("This fixture does not store deployment history");
        }

        private final Map<String, CatalogDescriptor> descriptors = new LinkedHashMap<>();

        @Override public void saveCatalogDescriptor(CatalogDescriptor d) { descriptors.put(d.name(), d); }
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String n) { return Optional.ofNullable(descriptors.get(n)); }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) { return descriptors.entrySet().removeIf(entry -> entry.getValue().identity().equals(expected)); }
        @Override public List<CatalogDescriptor> listAllCatalogDescriptors() { return List.of(); }

    }
}
