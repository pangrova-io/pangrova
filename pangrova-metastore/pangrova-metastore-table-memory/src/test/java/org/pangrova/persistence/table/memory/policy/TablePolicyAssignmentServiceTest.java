package org.pangrova.persistence.table.memory.policy;

import org.pangrova.table.policy.TablePolicyAssignmentService;

import org.pangrova.table.config.TableControlSettings;
import org.pangrova.table.ownership.TableControlService;

import org.pangrova.table.api.identity.CatalogDeploymentIdentity;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.policy.TablePolicyAssignment;
import org.pangrova.table.api.enums.TablePolicyAssignmentType;
import org.pangrova.persistence.table.memory.policy.InMemoryTablePolicyRepository;
import org.pangrova.persistence.table.memory.control.InMemoryTableControlStore;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TablePolicyAssignmentServiceTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    private final InMemoryTableControlStore controlStore = new InMemoryTableControlStore();
    private final InMemoryTablePolicyRepository bindingStore =
            new InMemoryTablePolicyRepository();
    private final TableControlService control = new TableControlService(controlStore, name -> new CatalogDeploymentIdentity("test-deployment", 1),
            new TableControlSettings(true, true, Set.of()), CLOCK);
    private final TablePolicyAssignmentService binder =
            new TablePolicyAssignmentService(control, bindingStore, CLOCK);

    @Test
    void bindingUsesIdentityFromAtomicSaveWithoutAPreliminaryLookup() {
        var record = adopt("cat", "db", "external", "uuid-1");
        var winner = new TablePolicyAssignment(UUID.randomUUID(), record.tableId(),
                TablePolicyAssignmentType.QUALITY_RULE, "rule", Map.of(), "first-creator", NOW, NOW);
        var raced = new org.pangrova.table.api.policy.TablePolicyRepository() {
            @Override
            public Optional<TablePolicyAssignment> find(UUID tableId, TablePolicyAssignmentType type, String ref) {
                throw new AssertionError("An upsert must return the winning durable identity");
            }
            @Override public TablePolicyAssignment save(TablePolicyAssignment candidate) {
                return winner.withConfig(candidate.config(), candidate.updatedAt());
            }
            @Override public java.util.List<TablePolicyAssignment> list(UUID tableId) {
                throw new AssertionError("bind must use the atomic save receipt");
            }
            @Override public void delete(UUID tableId, TablePolicyAssignmentType type, String ref) {
                throw new AssertionError("bind must not delete a competing creation");
            }
            @Override public void deleteAll(UUID tableId) {
                throw new AssertionError("bind must not delete a competing creation");
            }
        };
        var service = new TablePolicyAssignmentService(control, raced, CLOCK);

        var result = service.assignPolicy(record, winner.bindingType(), winner.bindingRef(),
                Map.of("value", "updated"), "second-creator");

        assertThat(result).isEqualTo(winner.withConfig(Map.of("value", "updated"), NOW));
    }

    @Test
    void observedTableCannotCarryGovernance() {
        assertThatThrownBy(() -> binder.assignPolicy("cat", "db", "external",
                TablePolicyAssignmentType.COLUMN_TAG, "pii_type", Map.of("value", "EMAIL"), "alice"))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("OBSERVED");
        assertThat(bindingStore.list(UUID.randomUUID())).isEmpty();
    }

    @Test
    void bindingIsStoredUnderTheStableTableId() {
        TableControlRecord record = adopt("cat", "db", "external", "uuid-1");

        TablePolicyAssignment binding = binder.assignPolicy("cat", "db", "external",
                TablePolicyAssignmentType.COLUMN_TAG, "pii_type", Map.of("value", "EMAIL"), "alice");

        assertThat(binding.tableId()).isEqualTo(record.tableId());
        assertThat(binding.createdBy()).isEqualTo("alice");
        assertThat(binder.requireCurrentAssignment("cat", "db", "external",
                TablePolicyAssignmentType.COLUMN_TAG, "pii_type")).isEqualTo(binding);
        assertThat(binder.assignmentsFor("cat", "db", "external")).containsExactly(binding);
    }

    @Test
    void rebindingUpdatesConfigAndKeepsTheBindingIdentity() {
        adopt("cat", "db", "external", "uuid-1");
        TablePolicyAssignment first = binder.assignPolicy("cat", "db", "external",
                TablePolicyAssignmentType.QUALITY_RULE, "non_null_id", Map.of("max_null", "0"), "alice");

        TablePolicyAssignment second = binder.assignPolicy("cat", "db", "external",
                TablePolicyAssignmentType.QUALITY_RULE, "non_null_id", Map.of("max_null", "5"), "bob");

        assertThat(second.bindingId()).isEqualTo(first.bindingId());
        assertThat(second.createdBy()).isEqualTo("alice");
        assertThat(second.config()).containsEntry("max_null", "5");
        assertThat(binder.assignmentsFor("cat", "db", "external")).containsExactly(second);
    }

    @Test
    void bindingFromADroppedAndRecreatedTableIsRejected() {
        TableControlRecord original = adopt("cat", "db", "external", "uuid-1");
        binder.assignPolicy("cat", "db", "external",
                TablePolicyAssignmentType.COLUMN_MASK, "email_mask", Map.of(), "alice");

        control.registrations().unlink("cat", "db", "external");
        adopt("cat", "db", "external", "uuid-2");

        assertThat(bindingStore.find(original.tableId(),
                TablePolicyAssignmentType.COLUMN_MASK, "email_mask")).isPresent();
        assertThatThrownBy(() -> binder.requireCurrentAssignment("cat", "db", "external",
                TablePolicyAssignmentType.COLUMN_MASK, "email_mask"))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("dropped/recreated");
    }

    @Test
    void purgeRemovesEveryBindingForTheRetiredTable() {
        TableControlRecord record = adopt("cat", "db", "external", "uuid-1");
        binder.assignPolicy("cat", "db", "external",
                TablePolicyAssignmentType.COLUMN_TAG, "pii_type", Map.of(), "alice");
        binder.assignPolicy("cat", "db", "external",
                TablePolicyAssignmentType.LINEAGE, "upstream_orders", Map.of(), "alice");

        binder.purge(record.tableId());

        assertThat(bindingStore.list(record.tableId())).isEmpty();
    }

    @Test
    void blankBindingReferenceIsRejected() {
        adopt("cat", "db", "external", "uuid-1");

        assertThatThrownBy(() -> binder.assignPolicy("cat", "db", "external",
                TablePolicyAssignmentType.COLUMN_TAG, " ", Map.of(), "alice"))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("must not be blank");
    }

    @Test
    void inactiveControlRecordRejectsBinding() {
        adopt("cat", "db", "external", "uuid-1");
        controlStore.save(controlStore.find("cat", "db", "external").orElseThrow().toBuilder()
                .state(TableControlState.QUARANTINED)
                .metadataRevision(20)
                .build());

        assertThatThrownBy(() -> binder.assignPolicy("cat", "db", "external",
                TablePolicyAssignmentType.COLUMN_TAG, "pii_type", Map.of(), "alice"))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("QUARANTINED");
    }

    private TableControlRecord adopt(String catalog, String schema, String table, String formatUuid) {
        return control.registrations().adopt(catalog, schema, table, "alice",
                Optional.of(new TableIdentity("ICEBERG", formatUuid,
                        "s3://bucket/" + table, "schema")),
                Optional.of(TableVersionToken.of("ICEBERG", formatUuid, "7")));
    }
}
