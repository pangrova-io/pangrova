package org.pangrova.coordinator.maintenance;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.persistence.table.memory.maintenance.InMemoryTableControlMaintenanceStore;
import org.pangrova.persistence.table.memory.control.InMemoryTableControlStore;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.table.config.TableControlSettings;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class ControlledTableSourceTest {

    private InMemoryTableControlStore store;
    private TableControlService control;
    private TableControlMaintenanceService policies;
    private ControlledTableSource source;

    @BeforeEach
    void setUp() {
        store = new InMemoryTableControlStore();
        control = new TableControlService(store, name -> new org.pangrova.table.api.identity.CatalogDeploymentIdentity("test-deployment", 1),
                new TableControlSettings(true, true, Set.of()));
        policies = new TableControlMaintenanceService(
                new InMemoryTableControlMaintenanceStore());
        source = new ControlledTableSource(control, policies);
    }

    @Test
    void managedTableUsesOwnershipDefaults() {
        control.registrations().registerCreated("cat", "s", "managed", "alice",
                Optional.of(identity("managed")), Optional.of(version()));

        assertThat(source.scanAfter(Optional.empty(), 8).candidates()).containsExactly("cat.s.managed");
    }

    @Test
    void linkedTableIsExcludedUntilItsPolicyEnablesAnOperation() {
        TableControlRecord record = adopt("linked");
        assertThat(source.scanAfter(Optional.empty(), 8).candidates()).isEmpty();

        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "COMPACT"), "alice");

        assertThat(source.scanAfter(Optional.empty(), 8).candidates()).containsExactly("cat.s.linked");
    }

    @Test
    void nonActiveRecordsAreExcluded() {
        TableControlRecord record = adopt("stale");
        policies.applyAdoptionProperties(record,
                Map.of("maintenance_operations", "COMPACT"), "alice");
        store.save(record.toBuilder().state(TableControlState.STALE)
                .metadataRevision(record.metadataRevision() + 1).build());

        assertThat(source.scanAfter(Optional.empty(), 8).candidates()).isEmpty();
    }

    @Test
    void disabledControlPlaneNeverSuppliesTables() {
        TableControlService disabled = new TableControlService(store, name -> new org.pangrova.table.api.identity.CatalogDeploymentIdentity("test-deployment", 1),
                new TableControlSettings(false, false, Set.of()));
        disabled.registrations().registerCreated("cat", "s", "managed", "alice",
                Optional.of(identity("managed")), Optional.of(version()));

        assertThat(new ControlledTableSource(disabled, policies).scanAfter(Optional.empty(), 8).candidates())
                .isEmpty();
    }

    @Test
    void filteredPageCarriesCursorAndPagesUseUnsignedPhysicalIds() {
        var one = adopt("one");
        var two = adopt("two");
        var page = source.scanAfter(Optional.empty(), 1);
        var sorted = java.util.stream.Stream.of(one, two)
                .sorted(java.util.Comparator.comparing(r -> r.tableId().toString())).toList();
        assertThat(page.candidates()).isEmpty();
        assertThat(page.nextAfter()).contains(sorted.get(0).tableId());
        policies.applyAdoptionProperties(sorted.get(1), Map.of("maintenance_operations", "COMPACT"), "alice");
        var next = source.scanAfter(page.nextAfter(), 1);
        assertThat(next.candidates()).containsExactly(sorted.get(1).qualifiedName());
        assertThat(source.scanAfter(next.nextAfter(), 1).nextAfter()).isEmpty();
    }

    @Test
    void explicitEmptyManagedPolicyIsNotAMissingPolicy() {
        var record = control.registrations().registerCreated("cat", "s", "managed", "alice",
                Optional.of(identity("managed")), Optional.of(version())).orElseThrow();
        var policy = policies.policyFor(record);
        policies.savePolicy(new org.pangrova.table.api.maintenance.TableMaintenancePolicy(
                policy.tableId(), Set.of(), policy.retainLast(), policy.orphanFileAge(), policy.snapshotRetention(),
                policy.requireStableExternalVersion(), policy.updatedBy(), policy.updatedAt()));
        assertThat(source.scanAfter(Optional.empty(), 8).candidates()).isEmpty();
    }

    private TableControlRecord adopt(String table) {
        return control.registrations().adopt("cat", "s", table, "alice",
                Optional.of(identity(table)), Optional.of(version()));
    }

    private static TableIdentity identity(String table) {
        return new TableIdentity("ICEBERG", "uuid-" + table, "s3://bucket/" + table, "schema");
    }

    private static TableVersionToken version() {
        return TableVersionToken.of("ICEBERG", "uuid", "v1");
    }
}
