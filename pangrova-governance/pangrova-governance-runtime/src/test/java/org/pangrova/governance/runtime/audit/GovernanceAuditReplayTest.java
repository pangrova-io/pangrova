package org.pangrova.governance.runtime.audit;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.OperationType;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class GovernanceAuditReplayTest {
    @Test
    void repeatedOriginalOperationIsRecordedOnce() {
        var trail = new InMemoryGovernanceAuditTrail();
        Instant at = Instant.parse("2026-01-01T00:00:00Z");
        var first = trail.recordOnce("op-1", at, "scheduler", OperationType.QUALITY_CHECK_EXECUTION,
                "catalog.schema.table", Map.of(), Map.of("outcome", "SUCCESS"), "check");
        var replay = trail.recordOnce("op-1", at, "scheduler", OperationType.QUALITY_CHECK_EXECUTION,
                "catalog.schema.table", Map.of(), Map.of("outcome", "SUCCESS"), "check");
        var other = trail.recordOnce("op-2", at.plusSeconds(1), "scheduler",
                OperationType.QUALITY_CHECK_EXECUTION, "catalog.schema.table", Map.of(),
                Map.of("outcome", "FAILED"), "other");

        assertThat(replay).isEqualTo(first);
        assertThat(other).isNotEqualTo(first);
        assertThat(trail.entryCount()).isEqualTo(2);
        assertThat(trail.getEntriesForResource("catalog.schema.table")).hasSize(2)
                .extracting(entry -> entry.afterState().get("outcome"))
                .containsExactly("FAILED", "SUCCESS");
    }
}
