package org.pangrova.governance.runtime.classification;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TagAuditPolicyTest {
    @Test
    void columnSensitivityTagTogglesDurableAuditAndMetaReadersOwnMasks() {
        var audit = new InMemoryAuditConfigStore();
        var tags = ColumnTagService.listenerOnly();
        tags.addListener(new TagBasedSecurityPolicy(audit));
        UUID table = UUID.randomUUID();

        tags.assignTag(table, "lake", "sales", "orders", "salary", "sensitivity_level", null, "RESTRICTED");
        assertThat(audit.isDetailedAuditEnabled("lake", "sales", "orders")).isTrue();
        tags.assignTag(table, "lake", "sales", "orders", "email", "pii_type", null, "PII_EMAIL");
        assertThat(audit.isDetailedAuditEnabled("lake", "sales", "orders")).isTrue();
        tags.removeTag(table, "lake", "sales", "orders", "salary", "sensitivity_level", "RESTRICTED");
        assertThat(audit.isDetailedAuditEnabled("lake", "sales", "orders")).isFalse();
        assertThatThrownBy(() -> tags.getTags("lake", "sales", "orders", "salary"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void tableSensitivityTagStillControlsAudit() {
        var audit = new InMemoryAuditConfigStore();
        var policy = new TagBasedSecurityPolicy(audit);
        UUID table = UUID.randomUUID();
        policy.onTagChanged(new org.pangrova.governance.api.classification.TagChangedEvent(
                "lake", "sales", "orders", null, "sensitivity_level", null, "CONFIDENTIAL", table));
        assertThat(audit.isDetailedAuditEnabled("lake", "sales", "orders")).isTrue();
        policy.onTagChanged(new org.pangrova.governance.api.classification.TagChangedEvent(
                "lake", "sales", "orders", null, "sensitivity_level", "CONFIDENTIAL", "INTERNAL", table));
        assertThat(audit.isDetailedAuditEnabled("lake", "sales", "orders")).isFalse();
    }
}
