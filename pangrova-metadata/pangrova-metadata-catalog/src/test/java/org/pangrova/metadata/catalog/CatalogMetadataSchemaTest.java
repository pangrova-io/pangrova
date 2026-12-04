package org.pangrova.metadata.catalog;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.SchemaPropertyMutation;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.exception.MetadataException;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.event.MetadataEventDispatcher;
import org.pangrova.metadata.schema.SchemaEvolutionValidator;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/**
 * Verifies the schema-level facade of {@link CatalogMetadata}: declared properties reach the owning
 * connector unchanged, every mutation is confirmed through the connector's own listing, and typed
 * connector outcomes propagate instead of being converted into a fabricated success.
 */
class CatalogMetadataSchemaTest {

    private SchemaConnectorMetadata connectorMetadata;
    private CatalogRegistry registry;
    private CatalogMetadata service;
    private MetadataEventDispatcher dispatcher;

    @BeforeEach
    void setUp() {
        connectorMetadata = new SchemaConnectorMetadata();
        dispatcher = new MetadataEventDispatcher();
        ConnectorHandleFactory factory = descriptor ->
                new ConnectorCatalogHandle(descriptor, new TestConnector(connectorMetadata));
        registry = new CatalogRegistry(memoryTableStores(), new TestCatalogDeployments(), factory, null, dispatcher);
        registry.register(new CatalogDescriptor(
                "cat", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));
        registry.initialize();
        service = new CatalogMetadata(
                registry, new TieredMetadataCache(), dispatcher, new SchemaEvolutionValidator());
    }

    @AfterEach
    void tearDown() {
        registry.shutdown();
        dispatcher.shutdown();
    }

    @Test
    void createSchemaPassesDeclaredPropertiesAndConfirmsThroughListing() {
        service.createSchema(session(), "cat", "analytics", Map.of("owner", "alice", "retention", "30d"));

        assertThat(connectorMetadata.lastDeclaredProperties)
                .containsExactly(Map.entry("owner", "alice"), Map.entry("retention", "30d"));
        assertThat(service.listSchemas(session(), "cat")).contains("analytics");
        assertThat(service.schemaProperties(session(), "cat", "analytics"))
                .contains(Map.of("owner", "alice", "retention", "30d"));
    }

    @Test
    void createSchemaFailsWhenTheConnectorAcceptsWithoutCreating() {
        connectorMetadata.acceptsCreateWithoutCreating = true;

        assertThatThrownBy(() -> service.createSchema(session(), "cat", "ghost", Map.of()))
                .isInstanceOf(MetadataException.class)
                .hasMessageContaining("Schema creation could not be confirmed")
                .hasMessageContaining("cat.ghost")
                .satisfies(failure -> assertThat(((MetadataException) failure).getErrorCode())
                        .isEqualTo(PangrovaErrorCode.METADATA_METASTORE_ERROR));
        assertThat(service.listSchemas(session(), "cat")).doesNotContain("ghost");
    }

    @Test
    void createSchemaPropagatesTheTypedConflict() {
        connectorMetadata.seed("analytics", Map.of());

        assertThatThrownBy(() -> service.createSchema(session(), "cat", "analytics", Map.of()))
                .isInstanceOf(SchemaAlreadyExistsException.class)
                .satisfies(failure -> assertThat(((SchemaAlreadyExistsException) failure).schemaName())
                        .isEqualTo("analytics"));
    }

    @Test
    void dropSchemaRemovesTheSchemaAndConfirmsAbsence() {
        connectorMetadata.seed("analytics", Map.of("owner", "alice"));

        service.dropSchema(session(), "cat", "analytics");

        assertThat(service.listSchemas(session(), "cat")).doesNotContain("analytics");
    }

    @Test
    void dropSchemaFailsWhenTheConnectorLeavesTheSchemaListed() {
        connectorMetadata.seed("analytics", Map.of());
        connectorMetadata.acceptsDropWithoutDropping = true;

        assertThatThrownBy(() -> service.dropSchema(session(), "cat", "analytics"))
                .isInstanceOf(MetadataException.class)
                .hasMessageContaining("Schema drop could not be confirmed")
                .hasMessageContaining("cat.analytics")
                .satisfies(failure -> assertThat(((MetadataException) failure).getErrorCode())
                        .isEqualTo(PangrovaErrorCode.METADATA_METASTORE_ERROR));
        assertThat(service.listSchemas(session(), "cat")).contains("analytics");
    }

    @Test
    void dropSchemaPropagatesTheTypedAbsence() {
        assertThatThrownBy(() -> service.dropSchema(session(), "cat", "missing"))
                .isInstanceOf(SchemaNotFoundException.class)
                .satisfies(failure -> assertThat(((SchemaNotFoundException) failure).schemaName())
                        .isEqualTo("missing"));
    }

    @Test
    void dropSchemaPropagatesTheTypedNonEmptyOutcome() {
        connectorMetadata.seed("analytics", Map.of());
        connectorMetadata.addTable(new SchemaTableName("analytics", "orders"));

        assertThatThrownBy(() -> service.dropSchema(session(), "cat", "analytics"))
                .isInstanceOf(SchemaNotEmptyException.class)
                .satisfies(failure -> assertThat(((SchemaNotEmptyException) failure).schemaName())
                        .isEqualTo("analytics"));
        assertThat(service.listSchemas(session(), "cat")).contains("analytics");
    }

    @Test
    void schemaPropertiesPropagatesTheTypedAbsence() {
        assertThatThrownBy(() -> service.schemaProperties(session(), "cat", "missing"))
                .isInstanceOf(SchemaNotFoundException.class)
                .satisfies(failure -> assertThat(((SchemaNotFoundException) failure).schemaName())
                        .isEqualTo("missing"));
    }

    @Test
    void schemaPropertiesIsEmptyWhenTheConnectorPublishesNoSchemaProperties() {
        connectorMetadata.seed("analytics", Map.of("owner", "alice"));
        connectorMetadata.publishesProperties = false;

        assertThat(service.schemaProperties(session(), "cat", "analytics")).isEmpty();
    }

    @Test
    void schemaPropertiesReturnsThePublishedMap() {
        connectorMetadata.seed("analytics", Map.of("owner", "alice"));

        assertThat(service.schemaProperties(session(), "cat", "analytics"))
                .contains(Map.of("owner", "alice"));
    }

    @Test
    void alterSchemaPropertiesDelegatesUpdatesAndRemovalsAndReturnsTheConnectorOutcome() {
        connectorMetadata.seed("analytics", Map.of("owner", "alice", "retention", "30d"));
        Map<String, String> updates = new LinkedHashMap<>();
        updates.put("owner", "bob");
        updates.put("location", "s3://bucket/analytics");

        SchemaPropertyMutation mutation = service.alterSchemaProperties(
                session(), "cat", "analytics", updates, List.of("retention", "absent"));

        assertThat(connectorMetadata.lastUpdates).containsExactlyEntriesOf(updates);
        assertThat(connectorMetadata.lastRemovals).containsExactly("retention", "absent");
        assertThat(mutation.updated()).containsExactly("owner", "location");
        assertThat(mutation.removed()).containsExactly("retention");
        assertThat(mutation.missing()).containsExactly("absent");
        assertThat(service.schemaProperties(session(), "cat", "analytics"))
                .contains(Map.of("owner", "bob", "location", "s3://bucket/analytics"));
    }

    @Test
    void alterSchemaPropertiesPropagatesTheTypedAbsence() {
        assertThatThrownBy(() -> service.alterSchemaProperties(
                session(), "cat", "missing", Map.of("owner", "bob"), List.of()))
                .isInstanceOf(SchemaNotFoundException.class);
    }

    private static MetadataSessionContext session() {
        return new MetadataSessionContext(
                "alice", "cat", "db", "UTC", "en",
                Map.of(), "default", "", "query-schema");
    }

    // ── Test infrastructure ──

    /** Hand-written connector whose schema state is the only evidence any schema claim can rest on. */
    static final class SchemaConnectorMetadata implements ConnectorMetadata {

        private final Map<String, Map<String, String>> schemas = new LinkedHashMap<>();
        private final Map<String, List<SchemaTableName>> tables = new LinkedHashMap<>();
        private boolean acceptsCreateWithoutCreating;
        private boolean acceptsDropWithoutDropping;
        private boolean publishesProperties = true;
        private Map<String, String> lastDeclaredProperties;
        private Map<String, String> lastUpdates;
        private List<String> lastRemovals;

        void seed(String schemaName, Map<String, String> properties) {
            schemas.put(schemaName, new LinkedHashMap<>(properties));
        }

        void addTable(SchemaTableName name) {
            tables.computeIfAbsent(name.schema(), key -> new ArrayList<>()).add(name);
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session) {
            return List.copyOf(schemas.keySet());
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName) {
            return schemaName.map(name -> List.copyOf(tables.getOrDefault(name, List.of())))
                    .orElseGet(() -> tables.values().stream().flatMap(List::stream).toList());
        }

        @Override
        public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
            lastDeclaredProperties = Map.copyOf(properties);
            if (schemas.containsKey(schemaName)) {
                throw new SchemaAlreadyExistsException(schemaName);
            }
            if (acceptsCreateWithoutCreating) {
                return;
            }
            schemas.put(schemaName, new LinkedHashMap<>(properties));
        }

        @Override
        public void dropSchema(ConnectorSession session, String schemaName) {
            if (!schemas.containsKey(schemaName)) {
                throw new SchemaNotFoundException(schemaName);
            }
            if (!tables.getOrDefault(schemaName, List.of()).isEmpty()) {
                throw new SchemaNotEmptyException(schemaName);
            }
            if (acceptsDropWithoutDropping) {
                return;
            }
            schemas.remove(schemaName);
        }

        @Override
        public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
            Map<String, String> published = schemas.get(schemaName);
            if (published == null) {
                throw new SchemaNotFoundException(schemaName);
            }
            return publishesProperties ? Optional.of(Map.copyOf(published)) : Optional.empty();
        }

        @Override
        public SchemaPropertyMutation alterSchemaProperties(ConnectorSession session, String schemaName,
                Map<String, String> updates, List<String> removals) {
            Map<String, String> published = schemas.get(schemaName);
            if (published == null) {
                throw new SchemaNotFoundException(schemaName);
            }
            lastUpdates = Map.copyOf(updates);
            lastRemovals = List.copyOf(removals);
            List<String> updated = new ArrayList<>();
            List<String> removed = new ArrayList<>();
            List<String> missing = new ArrayList<>();
            updates.forEach((key, value) -> {
                published.put(key, value);
                updated.add(key);
            });
            removals.forEach(key -> {
                if (published.remove(key) != null) {
                    removed.add(key);
                } else {
                    missing.add(key);
                }
            });
            return new SchemaPropertyMutation(updated, removed, missing);
        }

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
            return null;
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
            throw new IllegalStateException("This double answers schema operations only");
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
            return Map.of();
        }

        @Override
        public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
            return TableStatistics.UNKNOWN;
        }
    }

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

    static final class TestCatalogDeployments implements CatalogDeploymentRepository {
        private final Map<String, CatalogDescriptor> descriptors = new LinkedHashMap<>();

        @Override
        public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
                String name, String incarnationId, long revision) {
            throw new UnsupportedOperationException("This fixture does not store deployment history");
        }

        @Override
        public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
            descriptors.put(descriptor.name(), descriptor);
        }

        @Override
        public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
            return Optional.ofNullable(descriptors.get(name));
        }

        @Override
        public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
            return descriptors.entrySet().removeIf(entry -> entry.getValue().identity().equals(expected));
        }

        @Override
        public List<CatalogDescriptor> listAllCatalogDescriptors() {
            return List.copyOf(descriptors.values());
        }
    }
}
