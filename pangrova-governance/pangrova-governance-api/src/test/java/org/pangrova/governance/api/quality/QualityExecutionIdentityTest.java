package org.pangrova.governance.api.quality;

import org.pangrova.governance.api.enums.Severity;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QualityExecutionIdentityTest {
    @Test
    void neitherAnEmptyPrincipalNorAnEmptyTenantIsAnExecutionSubject() {
        assertThatThrownBy(() -> new QualityExecutionIdentity(null, "tenant"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new QualityExecutionIdentity("owner", " "))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void ruleDefinitionRejectsMissingIdentityFields() {
        var identity = new QualityExecutionIdentity("owner", "tenant");
        assertThatThrownBy(() -> new DataQualityRule(0, "rule", "catalog", "schema", "table",
                "id > 0", Severity.ERROR, null, false, null, null, null, null, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ruleId");
        assertThatThrownBy(() -> new DataQualityRule(1, " ", "catalog", "schema", "table",
                "id > 0", Severity.ERROR, null, false, null, null, null, null, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ruleName");
        assertThatThrownBy(() -> new DataQualityRule(1, "rule", "catalog", "schema", "table",
                " ", Severity.ERROR, null, false, null, null, null, identity, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("checkExpression");
        assertThatThrownBy(() -> new DataQualityRule(1, "rule", "catalog", "schema", "table",
                "id > 0", null, null, false, null, null, null, identity, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("severity");
    }

    @Test
    void enabledRuleCannotInventAnOwnerForALegacyDefinition() {
        assertThatThrownBy(() -> new DataQualityRule(1, "rule", "catalog", "schema", "table",
                "id > 0", Severity.ERROR, null, true, null, Instant.now(), Instant.now(), null, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("execution identity");
    }
}
