package org.pangrova.coordinator.maintenance;

import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.MaintenanceTableSource;

import java.util.Optional;
import java.util.UUID;
import java.util.List;
import java.util.Objects;

/**
 * Selects the tables an automatic maintenance scan may visit.
 *
 * <p>Only persisted control records are candidates: OBSERVED tables have no
 * ownership record and are never maintained. A LINKED table is included only
 * after its policy explicitly enables an operation; MANAGED tables inherit the
 * ownership defaults. Retired and quarantined records are excluded.</p>
 */
public final class ControlledTableSource implements MaintenanceTableSource {

    private final TableControlService control;
    private final TableControlMaintenanceService policies;

    public ControlledTableSource(TableControlService control,
            TableControlMaintenanceService policies) {
        this.control = Objects.requireNonNull(control, "control");
        this.policies = Objects.requireNonNull(policies, "policies");
    }

    @Override
    public Page scanAfter(Optional<UUID> after, int limit) {
        if (!control.enabled()) {
            return new Page(List.of(), Optional.empty());
        }
        var page = control.scanRegistrations(after, limit);
        var eligible = page.stream()
                .filter(record -> record.state() == TableControlState.ACTIVE)
                .filter(this::hasEnabledOperation)
                .map(TableControlRecord::qualifiedName)
                .toList();
        return new Page(eligible, page.size() < limit ? Optional.empty()
                : Optional.of(page.get(page.size() - 1).tableId()));
    }

    private boolean hasEnabledOperation(TableControlRecord record) {
        TableMaintenancePolicy policy = policies.policyFor(record);
        return !policy.enabledOperations().isEmpty();
    }
}
