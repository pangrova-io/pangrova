package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationMaintenanceBudgetTest {
    @Test
    void originalCapacityIsSharedAndSingleMemberTicksCanAlternate() {
        assertThat(MaterializationMaintenance.SourceReadBudget.allocate(1, false))
                .isEqualTo(new MaterializationMaintenance.SourceReadBudget(1, 0));
        assertThat(MaterializationMaintenance.SourceReadBudget.allocate(1, true))
                .isEqualTo(new MaterializationMaintenance.SourceReadBudget(0, 1));
        assertThat(MaterializationMaintenance.SourceReadBudget.allocate(64, false))
                .isEqualTo(new MaterializationMaintenance.SourceReadBudget(32, 32));
        assertThat(MaterializationMaintenance.SourceReadBudget.allocate(65, false))
                .isEqualTo(new MaterializationMaintenance.SourceReadBudget(33, 32));
        assertThat(MaterializationMaintenance.SourceReadBudget.allocate(65, true))
                .isEqualTo(new MaterializationMaintenance.SourceReadBudget(32, 33));
        assertThatThrownBy(() -> MaterializationMaintenance.SourceReadBudget.allocate(0, true))
                .hasMessageContaining("capacity");
    }
}
