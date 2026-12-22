/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.coordinator.ai.branch;

import org.pangrova.connector.api.enums.SnapshotReferenceType;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSystemTable;
import org.pangrova.connector.api.metadata.SnapshotReference;
import org.pangrova.connector.api.enums.ConditionalBranchDropResult;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

class BranchTtlCleanupTaskTest {

    private InMemoryMetadata metadata;
    private CatalogRegistry catalogRegistry;
    private BranchTtlCleanupTask cleanupTask;

    @BeforeEach
    void setUp() {
        metadata = new InMemoryMetadata();
        Connector connector = new MetadataOnlyConnector(metadata);
        ConnectorHandleFactory chf = desc -> new ConnectorCatalogHandle(desc, connector);
        catalogRegistry = new CatalogRegistry(memoryTableStores(), new CatalogDeployments(), chf, null, null);
        catalogRegistry.register(new CatalogDescriptor(
                "test_catalog", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), null, null));
        for (String name : List.of("ttl_table", "no_ttl_table")) {
            catalogRegistry.tableControl().registrations().registerCreated("test_catalog", "default", name,
                    "owner", Optional.of(metadata.identity), Optional.empty()).orElseThrow();
        }
        cleanupTask = new BranchTtlCleanupTask(catalogRegistry, 60);
    }

    @org.junit.jupiter.api.AfterEach
    void tearDown() {
        cleanupTask.close();
    }

    @Test
    void doesNotOpenObservedLinkedOrAnotherTenantsTable() {
        for (String name : List.of("observed", "linked", "foreign_table")) {
            metadata.addTable("default", name, Map.of("branch.ttl", "1d"));
            metadata.addBranch("default", name, "expired", 100L);
        }
        metadata.addSnapshotTimestamp(100L, Instant.EPOCH);
        var registrations = catalogRegistry.tableControl().registrations();
        registrations.adopt("test_catalog", "default", "linked", "owner",
                Optional.of(metadata.identity), Optional.empty());
        var session = org.pangrova.metadata.connector.DefaultConnectorSession.fromSessionContext(
                new org.pangrova.metadata.api.session.MetadataSessionContext("owner", "test_catalog", "default",
                        "UTC", "en", Map.of(), "other", "", "create-foreign"));
        var foreign = registrations.registerCreatedFromConnector(metadata, session, "test_catalog", "default",
                "foreign_table", "owner", catalogRegistry.requireCurrentCatalogIdentity("test_catalog")).orElseThrow();
        assertThat(foreign.observationTenant()).isEqualTo("other");
        metadata.lookups.clear();

        assertThat(cleanupTask.runCleanup().tablesScanned()).isZero();
        assertThat(metadata.lookups).containsExactlyInAnyOrder("ttl_table", "no_ttl_table");
        assertThat(metadata.dropAttempts).isZero();
    }

    @Test
    void replacementAfterTimestampResolutionPreventsAnyMutation() {
        addTwoExpiredBranches();
        metadata.afterTimestamp = () -> metadata.identity =
                new TableIdentity("ICEBERG", "replacement", "file:/managed", "schema");
        assertThat(cleanupTask.runCleanup().branchesDropped()).isZero();
        assertThat(metadata.dropAttempts).isZero();
    }

    @Test
    void disabledTtlAfterTheFirstCommitStopsTheRemainingRemovals() {
        addTwoExpiredBranches();
        metadata.afterDrop = () -> {
            metadata.tables.clear();
            metadata.addTable("default", "ttl_table", Map.of());
        };
        assertThat(cleanupTask.runCleanup().branchesDropped()).isEqualTo(1);
        assertThat(metadata.dropAttempts).isEqualTo(1);
        assertThat(metadata.refs).hasSize(1);
    }

    @Test
    void leadershipLossAndImmediateReacquisitionInvalidateTheOldPass() {
        addTwoExpiredBranches();
        cleanupTask.start();
        metadata.afterTimestamp = () -> {
            cleanupTask.stop();
            cleanupTask.start();
        };
        assertThat(cleanupTask.runCleanup().branchesDropped()).isZero();
        assertThat(metadata.dropAttempts).isZero();
        metadata.afterTimestamp = () -> {};
        assertThat(cleanupTask.runCleanup().branchesDropped()).isEqualTo(2);
    }

    @Test
    void overflowingRetentionNeverShrinksToAnExpiredAge() {
        assertThat(BranchTtlCleanupTask.parseDuration("9223372036854775809d")).isNull();
        assertThat(BranchTtlCleanupTask.parseDuration("1152921504606846977h")).isNull();
        assertThat(BranchTtlCleanupTask.parseDuration("9223372036854775807m")).isNull();
    }

    @Test
    void parseDuration_days() {
        assertThat(BranchTtlCleanupTask.parseDuration("7d")).isEqualTo(Duration.ofDays(7));
    }

    @Test
    void parseDuration_hours() {
        assertThat(BranchTtlCleanupTask.parseDuration("12h")).isEqualTo(Duration.ofHours(12));
    }

    @Test
    void parseDuration_minutes() {
        assertThat(BranchTtlCleanupTask.parseDuration("30m")).isEqualTo(Duration.ofMinutes(30));
    }

    @Test
    void parseDuration_combined() {
        assertThat(BranchTtlCleanupTask.parseDuration("7d12h"))
                .isEqualTo(Duration.ofDays(7).plusHours(12));
    }

    @Test
    void parseDuration_nullReturnsNull() {
        assertThat(BranchTtlCleanupTask.parseDuration(null)).isNull();
    }

    @Test
    void parseDuration_blankReturnsNull() {
        assertThat(BranchTtlCleanupTask.parseDuration("  ")).isNull();
    }

    @Test
    void parseDuration_invalidReturnsNull() {
        assertThat(BranchTtlCleanupTask.parseDuration("abc")).isNull();
    }

    @Test
    void cleanup_noTtlProperty_skipsTable() {
        metadata.addTable("default", "no_ttl_table", Map.of());
        BranchTtlCleanupTask.CleanupResult result = cleanupTask.runCleanup();
        assertThat(result.tablesScanned()).isZero();
        assertThat(result.branchesDropped()).isZero();
    }

    @Test
    void cleanup_withTtl_dropsExpiredBranch() {
        Instant now = Instant.now();
        Instant tenDaysAgo = now.minus(Duration.ofDays(10));

        metadata.addTable("default", "ttl_table", Map.of("branch.ttl", "7d"));
        metadata.addBranch("default", "ttl_table", "expired_branch", 100L);
        metadata.addSnapshotTimestamp(100L, tenDaysAgo);

        BranchTtlCleanupTask.CleanupResult result = cleanupTask.runCleanup();

        assertThat(result.tablesScanned()).isEqualTo(1);
        assertThat(result.branchesDropped()).isEqualTo(1);
        assertThat(metadata.droppedBranches).contains("expired_branch");
    }

    @Test
    void cleanup_withTtl_keepsRecentBranch() {
        Instant now = Instant.now();
        Instant oneDayAgo = now.minus(Duration.ofDays(1));

        metadata.addTable("default", "ttl_table", Map.of("branch.ttl", "7d"));
        metadata.addBranch("default", "ttl_table", "recent_branch", 200L);
        metadata.addSnapshotTimestamp(200L, oneDayAgo);

        BranchTtlCleanupTask.CleanupResult result = cleanupTask.runCleanup();

        assertThat(result.tablesScanned()).isEqualTo(1);
        assertThat(result.branchesDropped()).isZero();
        assertThat(metadata.droppedBranches).isEmpty();
    }

    @Test
    void cleanup_neverDropsMainBranch() {
        Instant now = Instant.now();
        Instant tenDaysAgo = now.minus(Duration.ofDays(10));

        metadata.addTable("default", "ttl_table", Map.of("branch.ttl", "7d"));
        metadata.addBranch("default", "ttl_table", "main", 300L);
        metadata.addSnapshotTimestamp(300L, tenDaysAgo);

        BranchTtlCleanupTask.CleanupResult result = cleanupTask.runCleanup();

        assertThat(result.branchesDropped()).isZero();
        assertThat(metadata.droppedBranches).isEmpty();
    }

    @Test
    void cleanup_skipsTagRefs() {
        Instant now = Instant.now();
        Instant tenDaysAgo = now.minus(Duration.ofDays(10));

        metadata.addTable("default", "ttl_table", Map.of("branch.ttl", "7d"));
        metadata.addTag("default", "ttl_table", "old_tag", 400L);
        metadata.addSnapshotTimestamp(400L, tenDaysAgo);

        BranchTtlCleanupTask.CleanupResult result = cleanupTask.runCleanup();

        assertThat(result.branchesDropped()).isZero();
    }

    @Test
    void explicitReferenceLifetimeDoesNotBlockOtherExpiredBranches() {
        addTwoExpiredBranches();
        metadata.retainedBranch = "expired_a";
        assertThat(cleanupTask.runCleanup().branchesDropped()).isEqualTo(1);
        assertThat(metadata.dropAttempts).isEqualTo(2);
        assertThat(metadata.droppedBranches).containsExactly("expired_b");
    }

    @Test
    void cleanup_unknownCommitStopsCurrentTableUntilFreshCycle() {
        addTwoExpiredBranches();
        metadata.forcedDropResult = ConditionalBranchDropResult.COMMIT_STATE_UNKNOWN;

        BranchTtlCleanupTask.CleanupResult first = cleanupTask.runCleanup();

        assertThat(first.branchesDropped()).isZero();
        assertThat(metadata.dropAttempts).isEqualTo(1);
        assertThat(metadata.droppedBranches).isEmpty();
        assertThat(metadata.refs).hasSize(2);

        metadata.forcedDropResult = null;
        BranchTtlCleanupTask.CleanupResult nextCycle = cleanupTask.runCleanup();
        assertThat(nextCycle.branchesDropped()).isEqualTo(2);
        assertThat(metadata.dropAttempts).isEqualTo(3);
    }

    @Test
    void cleanup_conflictDoesNotRetryStaleListingInSameCycle() {
        addTwoExpiredBranches();
        metadata.forcedDropResult = ConditionalBranchDropResult.RETRYABLE_CONFLICT;

        BranchTtlCleanupTask.CleanupResult result = cleanupTask.runCleanup();

        assertThat(result.branchesDropped()).isZero();
        assertThat(metadata.dropAttempts).isEqualTo(1);
        assertThat(metadata.droppedBranches).isEmpty();
        assertThat(metadata.refs).hasSize(2);
    }

    private void addTwoExpiredBranches() {
        metadata.addTable("default", "ttl_table", Map.of("branch.ttl", "7d"));
        metadata.addBranch("default", "ttl_table", "expired_a", 100L);
        metadata.addBranch("default", "ttl_table", "expired_b", 200L);
        Instant old = Instant.now().minus(Duration.ofDays(10));
        metadata.addSnapshotTimestamp(100L, old);
        metadata.addSnapshotTimestamp(200L, old);
    }

    @Test
    void close_shutsDownScheduler() {
        cleanupTask.start();
        cleanupTask.close();
        // No exception means clean shutdown
    }

    // ── Test infrastructure ──

    /**
     * Connector that only provides metadata operations for branch TTL testing.
     * Split manager and page source are not exercised by the cleanup task.
     */
    private static final class MetadataOnlyConnector implements Connector {
        private final InMemoryMetadata metadata;

        MetadataOnlyConnector(InMemoryMetadata metadata) {
            this.metadata = metadata;
        }

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            return metadata;
        }

        @Override
        public ConnectorSplitManager getSplitManager() {
            return null;
        }

        @Override
        public ConnectorPageSourceProvider getPageSourceProvider() {
            return null;
        }
    }

    /**
     * In-memory ConnectorMetadata that supports table listing, table properties,
     * typed snapshot refs, timestamp resolution, and conditional branch drop.
     */
    private static final class InMemoryMetadata implements ConnectorMetadata {

        private final List<TableEntry> tables = new ArrayList<>();
        private final List<RefEntry> refs = new ArrayList<>();
        private final java.util.Map<Long, Instant> snapshotTimestamps = new java.util.HashMap<>();
        final CopyOnWriteArrayList<String> droppedBranches = new CopyOnWriteArrayList<>();
        private ConditionalBranchDropResult forcedDropResult;
        private String retainedBranch;
        private int dropAttempts;
        private Runnable afterTimestamp = () -> {};
        private Runnable afterDrop = () -> {};
        private final List<String> lookups = new ArrayList<>();

        void addTable(String schema, String table, Map<String, String> properties) {
            tables.add(new TableEntry(schema, table, properties));
        }

        void addBranch(String schema, String table, String branchName, long snapshotId) {
            refs.add(new RefEntry(schema, table, branchName, "BRANCH", snapshotId));
        }

        void addTag(String schema, String table, String tagName, long snapshotId) {
            refs.add(new RefEntry(schema, table, tagName, "TAG", snapshotId));
        }

        void addSnapshotTimestamp(long snapshotId, Instant timestamp) {
            snapshotTimestamps.put(snapshotId, timestamp);
        }

        @Override
        public Optional<TableIdentity> getTableIdentity(ConnectorSession session, ConnectorTableHandle handle) {
            return Optional.of(identity);
        }

        private TableIdentity identity = new TableIdentity("ICEBERG", "registered", "file:/managed", "schema");

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName) {
            lookups.add(tableName.table());
            return tables.stream()
                    .filter(t -> t.schema.equals(tableName.schema()) && t.table.equals(tableName.table()))
                    .findFirst()
                    .map(t -> (ConnectorTableHandle) new TestTableHandle(t.schema, t.table))
                    .orElse(null);
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
            TestTableHandle h = (TestTableHandle) table;
            return tables.stream()
                    .filter(t -> t.schema.equals(h.schema()) && t.table.equals(h.table()))
                    .findFirst()
                    .map(t -> new ConnectorTableMetadata(new SchemaTableName(t.schema, t.table), List.of(), List.of(), t.properties))
                    .orElseThrow();
        }

        @Override
        public java.util.Map<String, org.pangrova.connector.api.metadata.table.ColumnHandle> getColumnHandles(
                ConnectorSession session, ConnectorTableHandle table) {
            return Map.of();
        }

        @Override
        public org.pangrova.connector.api.metadata.table.TableStatistics getTableStatistics(
                ConnectorSession session, ConnectorTableHandle table) {
            return org.pangrova.connector.api.metadata.table.TableStatistics.UNKNOWN;
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session) {
            return tables.stream().map(t -> t.schema).distinct().toList();
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName) {
            return tables.stream()
                    .filter(t -> schemaName.isEmpty() || schemaName.get().equals(t.schema))
                    .map(t -> new SchemaTableName(t.schema, t.table))
                    .toList();
        }

        @Override
        public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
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
        public List<SnapshotReference> listSnapshotReferences(
                ConnectorSession session, ConnectorTableHandle table) {
            TestTableHandle h = (TestTableHandle) table;
            return refs.stream()
                    .filter(r -> r.schema.equals(h.schema()) && r.table.equals(h.table()))
                    .map(r -> new SnapshotReference(r.name,
                            SnapshotReferenceType.valueOf(r.type), r.snapshotId))
                    .toList();
        }

        @Override
        public Optional<ConnectorSystemTable> getSystemTable(
                ConnectorSession session, ConnectorTableHandle table, String systemTableName) {
            throw new AssertionError("TTL cleanup must not scan system-table rows");
        }

        @Override
        public Optional<Instant> resolveSnapshotTimestamp(
                ConnectorSession session, String schemaName, String tableName, long snapshotId) {
            afterTimestamp.run();
            return Optional.ofNullable(snapshotTimestamps.get(snapshotId));
        }

        @Override
        public ConditionalBranchDropResult dropBranchIfSnapshotMatches(
                ConnectorSession session, ConnectorTableHandle table,
                String branchName, long expectedSnapshotId) {
            assertThat(session.getProperties()).containsEntry("tenant_id", "system");
            dropAttempts++;
            if (branchName.equals(retainedBranch)) return ConditionalBranchDropResult.RETAINED;
            if (forcedDropResult != null) {
                return forcedDropResult;
            }
            boolean removed = refs.removeIf(r -> r.name.equals(branchName)
                    && "BRANCH".equals(r.type) && r.snapshotId == expectedSnapshotId);
            if (removed) {
                droppedBranches.add(branchName);
                afterDrop.run();
                return ConditionalBranchDropResult.DROPPED;
            }
            return ConditionalBranchDropResult.REF_CHANGED;
        }

        @Override
        public void dropBranch(ConnectorSession session, ConnectorTableHandle table, String branchName) {
            throw new AssertionError("TTL cleanup must use conditional branch removal");
        }

        private record TableEntry(String schema, String table, Map<String, String> properties) {}
        private record RefEntry(String schema, String table, String name, String type, long snapshotId) {}
    }

    private record TestTableHandle(String schema, String table) implements ConnectorTableHandle {}

    private static final class CatalogDeployments implements CatalogDeploymentRepository {
        @Override
        public java.util.Optional<org.pangrova.metadata.api.catalog.CatalogDescriptor>
                findCatalogDescriptorRevision(String name, String incarnationId, long revision) {
            throw new UnsupportedOperationException("This fixture does not store deployment history");
        }

        private CatalogDescriptor saved;

        @Override public void saveCatalogDescriptor(CatalogDescriptor d) { saved = d; }
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String n) {
            return Optional.ofNullable(saved).filter(value -> value.name().equals(n));
        }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) { throw new UnsupportedOperationException("Read-only catalog fixture"); }
        @Override public List<CatalogDescriptor> listAllCatalogDescriptors() { return List.of(); }

    }
}
