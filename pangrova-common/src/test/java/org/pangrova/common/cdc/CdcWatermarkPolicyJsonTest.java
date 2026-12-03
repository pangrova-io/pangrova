package org.pangrova.common.cdc;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcWatermarkPolicyJsonTest {
    @Test
    void completeInventoryIsCanonicalAndExactAcrossBoundObservations() {
        var first = new CdcSourceInventory.PartitionExtent("orders", 0, 3, 10);
        var second = new CdcSourceInventory.PartitionExtent("orders", 1, 0, 0);
        var inventory = new CdcSourceInventory("fixture", "exact-instance", List.of(second, first));
        assertThat(inventory.partitions()).containsExactly(first, second);
        assertThat(inventory.containsRange("orders", 0, 3, 10)).isTrue();
        assertThat(inventory.containsRange("orders", 0, 2, 10)).isFalse();
        assertThat(inventory.containsRange("orders", 1, 0, 1)).isFalse();
        assertThat(inventory.sameMembership(new CdcSourceInventory("fixture", "exact-instance", List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, 5, 20), second)))).isTrue();
        var policy = new CdcWatermarkPolicy(UUID.randomUUID(), Duration.ofSeconds(5, 123456789), inventory);
        assertThat(CdcWatermarkPolicyJson.decode(CdcWatermarkPolicyJson.encode(policy))).isEqualTo(policy);
        assertThatThrownBy(() -> new CdcSourceInventory("fixture", "exact-instance", List.of(first, first)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CdcWatermarkPolicy(policy.policyId(), Duration.ofSeconds(-1), inventory))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
