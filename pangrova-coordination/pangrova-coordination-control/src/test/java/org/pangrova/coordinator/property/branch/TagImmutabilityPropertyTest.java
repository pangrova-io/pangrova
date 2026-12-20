package org.pangrova.coordinator.property.branch;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.ai.branch.BranchDdlContext;
import org.pangrova.coordinator.ai.branch.BranchDdlExecutor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTagStatement;
import org.pangrova.parser.api.ast.statement.DropTagStatement;
import org.pangrova.parser.api.ast.statement.DropBranchStatement;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.security.api.identity.UserIdentity;

/**
 * Property-based tests for tag immutability (P4).
 *
 * <p>Validates that a tag always resolves to the same snapshot and cannot be
 * modified after creation. Once a tag is created, attempting to create another
 * tag with the same name fails with an error, preserving the original tag's
 * snapshot reference.</p>
 *
 * <p><b>Validates: Requirements P4</b></p>
 */
class TagImmutabilityPropertyTest {

    private static final String CATALOG = "test_catalog";
    private static final String SCHEMA = "test_schema";
    private static final String TABLE = "test_table";
    private static final UserIdentity TEST_USER = new UserIdentity(
            "admin", Set.of("ADMIN"), Map.of(), Instant.now());
    private static final org.pangrova.query.api.session.QuerySession TEST_SESSION =
            new org.pangrova.query.api.session.QuerySession(
                    "branch-query", Map.of("catalog", CATALOG, "schema", SCHEMA), TEST_USER, "tenant-a", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new org.pangrova.query.api.session.QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());

    @Provide
    Arbitrary<String> tagNames() {
        return Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(20)
                .map(s -> "tag_" + s.toLowerCase());
    }

    /**
     * P4: Creating a tag with a name that already exists fails.
     * Tags are immutable — once created, the same name cannot be reused.
     */
    @Property(tries = 50)
    void duplicateTagCreationFails(@ForAll("tagNames") String tagName) {
        TagTrackingConnector connector = new TagTrackingConnector(SCHEMA, TABLE);
        BranchDdlExecutor executor = buildExecutor(connector);
        CreateTagStatement stmt = new CreateTagStatement(
                tagName, Identifier.of(CATALOG, SCHEMA, TABLE));

        // First creation succeeds
        executor.executeCreateTag(stmt, TEST_SESSION);
        assertThat(connector.tagExists(tagName)).isTrue();

        // Second creation with same name fails (tag is immutable)
        assertThatThrownBy(() -> executor.executeCreateTag(stmt, TEST_SESSION))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("already exists");

        // Tag remains in the store (not corrupted by failed second attempt)
        assertThat(connector.tagExists(tagName)).isTrue();
    }

    /**
     * P4: Different tag names can coexist on the same table.
     * Immutability applies per-name, not per-table.
     */
    @Property(tries = 50)
    void distinctTagNamesCanCoexist(
            @ForAll("tagNames") String tagA,
            @ForAll("tagNames") String tagB) {

        if (tagA.equals(tagB)) {
            return;
        }

        TagTrackingConnector connector = new TagTrackingConnector(SCHEMA, TABLE);
        BranchDdlExecutor executor = buildExecutor(connector);

        executor.executeCreateTag(
                new CreateTagStatement(tagA, Identifier.of(CATALOG, SCHEMA, TABLE)), TEST_SESSION);
        executor.executeCreateTag(
                new CreateTagStatement(tagB, Identifier.of(CATALOG, SCHEMA, TABLE)), TEST_SESSION);

        assertThat(connector.tagExists(tagA)).isTrue();
        assertThat(connector.tagExists(tagB)).isTrue();
    }

    /**
     * P4: After tag creation, the tag snapshot reference is permanently fixed.
     * Multiple overwrite attempts do not change the original snapshot.
     */
    @Property(tries = 50)
    void tagSnapshotRemainsFixedAfterCreation(@ForAll("tagNames") String tagName) {
        TagTrackingConnector connector = new TagTrackingConnector(SCHEMA, TABLE);
        BranchDdlExecutor executor = buildExecutor(connector);
        CreateTagStatement stmt = new CreateTagStatement(
                tagName, Identifier.of(CATALOG, SCHEMA, TABLE));

        // Create the tag — captures current snapshot
        executor.executeCreateTag(stmt, TEST_SESSION);
        long snapshotAtCreation = connector.getTagSnapshot(tagName);

        // Multiple attempts to recreate all fail
        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(() -> executor.executeCreateTag(stmt, TEST_SESSION))
                    .isInstanceOf(PangrovaException.class)
                    .hasMessageContaining("already exists");
        }

        // Tag still points to the same snapshot (immutable)
        assertThat(connector.getTagSnapshot(tagName)).isEqualTo(snapshotAtCreation);
    }

    @org.junit.jupiter.api.Test
    void selectingOrClearingABranchRequiresTableSelectAndCurrentTenant() {
        var connector = new TagTrackingConnector(SCHEMA, TABLE);
        var statement = new org.pangrova.parser.api.ast.statement.UseBranchStatement(
                "main", Identifier.of(CATALOG, SCHEMA, TABLE));
        var writer = buildExecutor(connector);
        assertThat(org.assertj.core.api.Assertions.catchThrowable(() -> writer.selectBranch(statement, TEST_SESSION)))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        var reader = buildExecutor(connector, org.pangrova.security.api.enums.Privilege.SELECT);
        assertThat(org.assertj.core.api.Assertions.catchThrowable(() ->
                reader.selectBranch(statement, TEST_SESSION.withTenantId("other"))))
                .isInstanceOf(org.pangrova.metadata.api.exception.CatalogAccessDeniedException.class);
        assertThat(reader.selectBranch(statement, TEST_SESSION).branch()).isNull();
    }

    @org.junit.jupiter.api.Test
    void alterDoesNotAuthorizeAnInvisibleCatalog() {
        var connector = new TagTrackingConnector(SCHEMA, TABLE);
        var executor = buildExecutor(connector);
        var name = Identifier.of(CATALOG, SCHEMA, TABLE);
        var other = TEST_SESSION.withTenantId("other");
        assertThatThrownBy(() -> executor.executeCreateTag(new CreateTagStatement("tag", name), other))
                .isInstanceOf(org.pangrova.metadata.api.exception.CatalogAccessDeniedException.class);
        assertThatThrownBy(() -> executor.executeDropBranch(new DropBranchStatement("dev", name), other))
                .isInstanceOf(org.pangrova.metadata.api.exception.CatalogAccessDeniedException.class);
        assertThat(connector.lookups).isZero();
    }

    @org.junit.jupiter.api.Test
    @org.junit.jupiter.api.parallel.ResourceLock(org.junit.jupiter.api.parallel.Resources.SYSTEM_PROPERTIES)
    void externalReadOnlyAppliesToStandaloneReferenceMutations() {
        var connector = new TagTrackingConnector(SCHEMA, TABLE);
        var name = Identifier.of(CATALOG, SCHEMA, TABLE);
        String property = "pangrova.table-control.external-readonly";
        String previous = System.setProperty(property, "true");
        try {
            var executor = buildExecutor(connector);
            assertThatThrownBy(() -> executor.executeDropTag(new DropTagStatement("tag", name), TEST_SESSION))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                    .hasMessageContaining("OBSERVED");
            var registrations = connector.registry.tableControl().registrations();
            var evidence = Optional.of(connector.identity);
            registrations.adopt(CATALOG, SCHEMA, TABLE, "owner", evidence, Optional.empty());
            assertThatThrownBy(() -> executor.executeDropBranch(new DropBranchStatement("dev", name), TEST_SESSION))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                    .hasMessageContaining("LINKED");
            assertThat(connector.lookups).isZero();

            registrations.unlink(CATALOG, SCHEMA, TABLE);
            registrations.registerCreated(CATALOG, SCHEMA, TABLE, "owner", evidence, Optional.empty()).orElseThrow();
            executor.executeCreateTag(new CreateTagStatement("original", name), TEST_SESSION);
            assertThat(connector.tagExists("original")).isTrue();
            connector.identity = new TableIdentity("ICEBERG", "replacement", "file:/managed", "schema");
            assertThatThrownBy(() -> executor.executeCreateTag(new CreateTagStatement("changed", name), TEST_SESSION))
                    .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
            assertThat(connector.tagExists("changed")).isFalse();
        } finally {
            if (previous == null) System.clearProperty(property);
            else System.setProperty(property, previous);
        }
    }

    // --- Test infrastructure ---

    private static BranchDdlExecutor buildExecutor(TagTrackingConnector connector) {
        return buildExecutor(connector, org.pangrova.security.api.enums.Privilege.ALTER);
    }

    private static BranchDdlExecutor buildExecutor(TagTrackingConnector connector,
                                                   org.pangrova.security.api.enums.Privilege privilege) {
        CatalogDescriptor descriptor = new CatalogDescriptor(
                CATALOG, CatalogType.CONNECTOR, "test-provider",
                CatalogState.ACTIVE, Map.of(), "", Set.of("tenant-a"));

        CatalogRegistry registry = new CatalogRegistry(memoryTableStores(),
                new InMemoryCatalogDeployments(),
                d -> new ConnectorCatalogHandle(d, connector),
                null,
                null);
        registry.register(descriptor);
        connector.registry = registry;

        var roles = new org.pangrova.testing.testkit.security.policy.InMemoryRoleStore();
        roles.createRole(org.pangrova.security.api.policy.Role.of("owner"));
        roles.grantRoleToUser(org.pangrova.security.api.policy.UserRoleAssignment.of(TEST_USER.principal(), "owner"));
        var grants = new org.pangrova.testing.testkit.security.policy.StaticGrantStore(java.util.List.of(
                org.pangrova.security.api.policy.PrivilegeGrant.of("owner", privilege,
                        "TABLE", CATALOG, SCHEMA, TABLE, null)));
        var authorization = new org.pangrova.security.policy.authorization.DynamicRbacAccessControl(
                grants, roles, new org.pangrova.security.rowfilter.RowLevelSecurityFilter(
                        new org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore()),
                new org.pangrova.security.mask.ColumnMaskingProcessor(
                        new org.pangrova.testing.testkit.security.mask.EmptyColumnMaskStore()));
        BranchDdlContext ctx = new BranchDdlContext(registry, authorization);
        return new BranchDdlExecutor(ctx);
    }

    /**
     * Connector that tracks tags in memory with snapshot association.
     * Enforces tag immutability: duplicate createTag throws IllegalArgumentException.
     *
     * <p>Only metadata operations are exercised in these tests. Split management
     * and page source operations are not part of the tag immutability contract.</p>
     */
    static final class TagTrackingConnector implements Connector {
        private final Map<String, Long> tagToSnapshot = new HashMap<>();
        private final String schema;
        private final String table;
        private long snapshotCounter = 1;
        private CatalogRegistry registry;
        private int lookups;
        private TableIdentity identity = new TableIdentity("ICEBERG", "registered", "file:/managed", "schema");

        TagTrackingConnector(String schema, String table) {
            this.schema = schema;
            this.table = table;
        }

        boolean tagExists(String tagName) {
            return tagToSnapshot.containsKey(tagName);
        }

        long getTagSnapshot(String tagName) {
            return tagToSnapshot.get(tagName);
        }

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            return new TagTrackingMetadata();
        }

        @Override
        public ConnectorSplitManager getSplitManager() {
            throw new UnsupportedOperationException("Tag immutability tests do not exercise split management");
        }

        @Override
        public ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException("Tag immutability tests do not exercise page source");
        }

        /**
         * ConnectorMetadata that delegates tag operations to the enclosing connector's tag store.
         */
        final class TagTrackingMetadata implements ConnectorMetadata {
            @Override
            public Optional<TableIdentity> getTableIdentity(ConnectorSession session, ConnectorTableHandle handle) {
                return Optional.of(identity);
            }

            @Override
            public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName) {
                lookups++;
                if (tableName.schema().equals(schema) && tableName.table().equals(table)) {
                    return new TestTableHandle(schema, table);
                }
                return null;
            }

            @Override
            public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
                return TableStatistics.UNKNOWN;
            }

            @Override
            public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
                return Map.of();
            }

            @Override
            public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
                return new ConnectorTableMetadata(new SchemaTableName(schema, TagTrackingConnector.this.table), List.of(), List.of(), Map.of());
            }

            @Override
            public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName) {
                return List.of(new SchemaTableName(schema, TagTrackingConnector.this.table));
            }

            @Override
            public List<String> listSchemaNames(ConnectorSession session) {
                return List.of(schema);
            }

            @Override
            public void createSchema(ConnectorSession session, String schemaName,
                    Map<String, String> properties) {
                throw new UnsupportedOperationException("createSchema not supported");
            }

            @Override
            public Optional<Map<String, String>> schemaProperties(ConnectorSession session,
                    String schemaName) {
                if (!schema.equals(schemaName)) {
                    throw new SchemaNotFoundException(schemaName);
                }
                return Optional.empty();
            }

            @Override
            public void createTag(ConnectorSession session, ConnectorTableHandle tableHandle, String tagName) {
                if (tagToSnapshot.containsKey(tagName)) {
                    throw new IllegalArgumentException("Tag '" + tagName + "' already exists");
                }
                tagToSnapshot.put(tagName, snapshotCounter++);
            }
        }
    }

    record TestTableHandle(String schema, String table) implements ConnectorTableHandle {}

    /**
     * In-memory CatalogDeploymentRepository for CatalogRegistry construction.
     * Provides functional catalog descriptor persistence for the registry's
     * register/getCatalog lifecycle used in these property tests.
     */
    static final class InMemoryCatalogDeployments implements CatalogDeploymentRepository {
        @Override
        public java.util.Optional<org.pangrova.metadata.api.catalog.CatalogDescriptor>
                findCatalogDescriptorRevision(String name, String incarnationId, long revision) {
            throw new UnsupportedOperationException("This fixture does not store deployment history");
        }

        private final Map<String, CatalogDescriptor> catalogs = new HashMap<>();

        @Override
        public List<CatalogDescriptor> listAllCatalogDescriptors() {
            return List.copyOf(catalogs.values());
        }

        @Override
        public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
            catalogs.put(descriptor.name(), descriptor);
        }

        @Override
        public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
            return Optional.ofNullable(catalogs.get(name));
        }

        @Override
        public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
            return catalogs.entrySet().removeIf(entry -> entry.getValue().identity().equals(expected));
        }

    }
}
