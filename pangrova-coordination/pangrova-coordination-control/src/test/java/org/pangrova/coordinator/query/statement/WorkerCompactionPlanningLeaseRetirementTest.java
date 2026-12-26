package org.pangrova.coordinator.query.statement;

import org.pangrova.common.client.query.PublicQuerySettingSchema;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.constants.ConnectorFactoryContract;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.RecordedCompactionPlanningFactory;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Retirement probe for the original planning lease, taken through the real bundled-service inventory.
 *
 * <p>Every physical join is recorded, so a stranded plugin grant is observable rather than inferred:
 * the maintenance run retires through this close, and a wedged grant pins the connector artifact and
 * leaves the run's database maintenance lease held forever.</p>
 */
class WorkerCompactionPlanningLeaseRetirementTest {
    private static final String PROVIDER = "coordination-lease-test";
    private static final String TENANT = "lease-tenant";
    private static final CompactionPlan PLAN = new CompactionPlan(
            new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, "snapshot"),
            new TableIdentity("iceberg", "format-table", "file:///warehouse/events", "schema"),
            TableVersionToken.of("iceberg", "snapshot"), Sha256Digests.sha256Hex("plan"),
            new CompactionPlan.Budget(1, 256, 4, 1_024L, 1_024L, 4, 2_048L));

    @Test
    void failedCursorJoinStillRetiresTheOriginalPlanningLease() throws Exception {
        try (var inventory = ConnectorPluginInventory.open(getClass().getClassLoader(),
                ConnectorRole.COORDINATOR, Optional.empty(), ConnectorServiceContracts.INSTANCE);
                var acquired = inventory.acquireService(PROVIDER, RecordedCompactionPlanningFactory.class)
                        .orElseThrow()) {
            var service = typed(acquired);
            var control = acquired.call(instance -> (FaultService) instance);
            control.cursorFailures = 1;
            var lease = WorkerCompactionPlanningLease.open(service, request(), new Object(), Map.of(), () -> {});
            var cursor = lease.openPlanCursor(PLAN, () -> {}).orElseThrow();

            assertThatThrownBy(cursor::close).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("fault injection: original cursor release failed");
            assertThat(control.cursorCloses).isEqualTo(1);

            lease.close();
            assertThat(control.joins).containsExactly("lease");
        }
    }

    @Test
    void abandonedCursorIsReportedAfterTheGrantIsRetired() throws Exception {
        try (var inventory = ConnectorPluginInventory.open(getClass().getClassLoader(),
                ConnectorRole.COORDINATOR, Optional.empty(), ConnectorServiceContracts.INSTANCE);
                var acquired = inventory.acquireService(PROVIDER, RecordedCompactionPlanningFactory.class)
                        .orElseThrow()) {
            var service = typed(acquired);
            var control = acquired.call(instance -> (FaultService) instance);
            var lease = WorkerCompactionPlanningLease.open(service, request(), new Object(), Map.of(), () -> {});
            assertThat(lease.openPlanCursor(PLAN, () -> {})).isPresent();

            assertThatThrownBy(lease::close).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Original metadata cursors were abandoned");
            assertThat(control.joins).containsExactly("lease");
        }
    }

    @Test
    void joinedCursorRetiresOnceAndReleasesTheInventoryRole() throws Exception {
        try (var inventory = ConnectorPluginInventory.open(getClass().getClassLoader(),
                ConnectorRole.COORDINATOR, Optional.empty(), ConnectorServiceContracts.INSTANCE);
                var acquired = inventory.acquireService(PROVIDER, RecordedCompactionPlanningFactory.class)
                        .orElseThrow()) {
            var service = typed(acquired);
            var control = acquired.call(instance -> (FaultService) instance);
            var lease = WorkerCompactionPlanningLease.open(service, request(), new Object(), Map.of(), () -> {});
            var cursor = lease.openPlanCursor(PLAN, () -> {}).orElseThrow();
            cursor.close();
            cursor.close();
            lease.close();
            lease.close();
            assertThat(control.joins).containsExactly("cursor", "lease");
            assertThat(control.opened).isOne();
        }
    }

    @SuppressWarnings("unchecked")
    private static ConnectorServiceLease<RecordedCompactionPlanningFactory<Object>> typed(
            ConnectorServiceLease<?> acquired) {
        return (ConnectorServiceLease<RecordedCompactionPlanningFactory<Object>>) acquired;
    }

    private static CompactionPlanningRequest request() {
        var actor = SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal("owner").build();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("warehouse")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(1).setConnectorProvider(PROVIDER)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[3])).build();
        return new CompactionPlanningRequest(PLAN.run(),
                new SourceTableKey(TENANT, new SchemaTableName("events_db", "events")),
                PLAN.table(), PLAN.budget(), catalog, actor, System.currentTimeMillis() + 60_000L);
    }

    /** Bundled test connector; only its recorded planning service participates in this probe. */
    public static final class Factory implements ConnectorFactory {
        @Override
        public java.util.Map<String, PublicQuerySettingSchema.Rule> publicQuerySettings(
                PublicQuerySettingSchema.CatalogResourceBounds bounds) {
            return java.util.Map.of();
        }

        @Override public int apiVersion() { return ConnectorFactoryContract.CURRENT_API_VERSION; }
        @Override public String getName() { return PROVIDER; }
        @Override public Set<ConnectorRole> roles() { return Set.of(ConnectorRole.COORDINATOR); }
        @Override public ConnectorStorageContract storageContract() {
            return ConnectorStorageContract.unscoped(getName());
        }
        @Override public void validateConfiguration(Map<String, String> config) { }
        @Override public Connector create(String catalog, Map<String, String> config, ConnectorContext context) {
            throw new UnsupportedOperationException("retirement fixture");
        }
    }

    /** Records each physical join so the test can prove the grant is retired, not merely reported. */
    public static final class FaultService implements RecordedCompactionPlanningFactory<Object> {
        private final List<String> joins = new ArrayList<>();
        private int cursorFailures;
        private int cursorCloses;
        private int opened;

        @Override
        public Lease open(CompactionPlanningRequest request, Object originalAccess,
                Map<String, String> resolvedCatalog, Runnable requireOwned) {
            opened++;
            return new FaultLease(this);
        }

        private void join(String resource) {
            joins.add(resource);
        }
    }

    private static final class FaultLease implements RecordedCompactionPlanningFactory.Lease {
        private final FaultService owner;

        private FaultLease(FaultService owner) { this.owner = owner; }

        @Override public CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity table,
                CompactionPlan.Budget budget, Runnable requireAuthority) {
            throw new UnsupportedOperationException("retirement fixture");
        }

        @Override public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority) {
            throw new UnsupportedOperationException("retirement fixture");
        }

        @Override public Optional<PlanPageCursor> openPlanCursor(CompactionPlan plan, Runnable requireAuthority) {
            return Optional.of(new FaultCursor(owner));
        }

        @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
            throw new UnsupportedOperationException("retirement fixture");
        }

        @Override public void close() {
            owner.join("lease");
        }
    }

    private static final class FaultCursor implements CompactionMaintenance.PlanPageCursor {
        private final FaultService owner;

        private FaultCursor(FaultService owner) { this.owner = owner; }

        @Override public CompactionPlanPage next(Runnable requireAuthority) {
            throw new UnsupportedOperationException("retirement fixture");
        }

        @Override public void close() {
            owner.cursorCloses++;
            if (owner.cursorFailures > 0) {
                owner.cursorFailures--;
                throw new IllegalStateException("fault injection: original cursor release failed");
            }
            owner.join("cursor");
        }
    }
}
