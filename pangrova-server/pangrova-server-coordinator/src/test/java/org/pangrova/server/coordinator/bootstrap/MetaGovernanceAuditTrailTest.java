package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.OperationType;
import org.pangrova.governance.runtime.classification.ColumnTagService;
import org.pangrova.governance.runtime.classification.TagBasedSecurityPolicy;
import org.pangrova.persistence.security.api.audit.QueryableAuditEventWriter;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.audit.AuditEventQuery;
import org.pangrova.security.api.enums.AuditEventType;

import java.time.Instant;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaGovernanceAuditTrailTest {
    private static final Instant AT = Instant.parse("2026-01-01T12:00:00.123456789Z");

    @Test
    void replayOfTheSameOriginalOperationNeverCreatesASecondAuditRecord() {
        var writer = new ReplayWriter();
        var trail = new MetaGovernanceAuditTrail(writer);

        var first = trail.recordOnce("quality-run:q-1", AT, "alice", OperationType.QUALITY_CHECK_EXECUTION,
                "lake.sales.orders", Map.of(), Map.of("rules", "2", "failed_rules", "1"), "Manual check");
        var replay = trail.recordOnce("quality-run:q-1", AT, "alice", OperationType.QUALITY_CHECK_EXECUTION,
                "lake.sales.orders", Map.of(), Map.of("rules", "2", "failed_rules", "1"), "Manual check");

        assertThat(writer.writes).isEqualTo(2);
        assertThat(writer.events).hasSize(1);
        assertThat(trail.entryCount()).isOne();
        assertThat(first).isEqualTo(replay);
        assertThat(trail.getEntriesForResource("lake.sales.orders")).singleElement().satisfies(entry -> {
            assertThat(entry.actor()).isEqualTo("alice");
            assertThat(entry.operationType()).isEqualTo(OperationType.QUALITY_CHECK_EXECUTION);
            assertThat(entry.timestamp()).isEqualTo(AT);
            assertThat(entry.afterState()).containsEntry("rules", "2").containsEntry("failed_rules", "1");
            assertThat(entry.details()).isEqualTo("Manual check");
        });
        assertThatThrownBy(() -> trail.recordOnce("quality-run:q-1", AT, "alice",
                OperationType.QUALITY_CHECK_EXECUTION, "lake.sales.orders", Map.of(),
                Map.of("rules", "3"), "changed"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("conflict");
        assertThat(trail.entryCount()).isOne();
    }

    @Test
    void actorAndRangeQueriesIgnoreNonGovernanceSecurityEvents() {
        var writer = new ReplayWriter();
        writer.write(new AuditEvent("foreign", AuditEventType.LOGIN_SUCCESS, AT, "alice",
                null, null, null, null, null, null, null, List.of(), true, null, 0, 0, 0, Map.of()));
        var trail = new MetaGovernanceAuditTrail(writer);
        trail.recordOnce("tag-1", AT, "alice", OperationType.TAG_CHANGE, "lake.sales.orders.email",
                Map.of(), Map.of("pii_type", "PII_EMAIL"), "tag");
        trail.recordOnce("rule-1", AT.plusSeconds(1), "bob", OperationType.QUALITY_RULE_CHANGE,
                "lake.sales.orders", Map.of(), Map.of("rule_id", "7"), "rule");

        assertThat(trail.entryCount()).isEqualTo(2);
        assertThat(trail.getEntriesByActor("alice")).singleElement()
                .satisfies(entry -> assertThat(entry.details()).isEqualTo("tag"));
        assertThat(trail.getEntriesInRange(AT, AT.plusSeconds(1))).singleElement()
                .satisfies(entry -> assertThat(entry.actor()).isEqualTo("alice"));
        assertThat(trail.getEntriesInRange(AT, AT.plusSeconds(2))).hasSize(2);
    }

    @Test
    void rangeUsesAnExclusiveNanosecondBoundaryEvenAtTheMaximumInstant() {
        var writer = new ReplayWriter();
        var trail = new MetaGovernanceAuditTrail(writer);
        var included = trail.recordOnce("first", AT, "alice", OperationType.TAG_CHANGE,
                "orders", Map.of(), Map.of(), "included");
        var excluded = trail.recordOnce("next", AT.plusNanos(1), "alice", OperationType.TAG_CHANGE,
                "orders", Map.of(), Map.of(), "excluded");
        assertThat(trail.getEntriesInRange(AT, AT.plusNanos(1))).containsExactly(included);
        assertThat(trail.getEntriesInRange(AT, AT)).isEmpty();
        assertThat(trail.getEntriesInRange(AT, Instant.MAX)).containsExactly(excluded, included);
    }

    @Test
    void resourceAndCountDoNotExposeMatchesIfALaterPageFails() {
        var writer = new ReplayWriter();
        var original = new MetaGovernanceAuditTrail(writer);
        original.recordOnce("first", AT, "alice", OperationType.TAG_CHANGE,
                "orders", Map.of(), Map.of(), "tag");
        var trail = new MetaGovernanceAuditTrail(new QueryableAuditEventWriter() {
            @Override public void write(AuditEvent event) { throw new AssertionError(); }
            @Override public List<AuditEvent> query(AuditEventQuery query) {
                throw new AssertionError("Must not materialize the entire security history");
            }
            @Override public <A, R> R collect(AuditEventQuery query, Collector<AuditEvent, A, R> collector) {
                var accumulator = collector.supplier().get();
                collector.accumulator().accept(accumulator, writer.events.get("first"));
                throw new IllegalStateException("second page unavailable");
            }
        });
        assertThatThrownBy(() -> trail.getEntriesForResource("orders")).hasMessage("second page unavailable");
        assertThatThrownBy(trail::entryCount).hasMessage("second page unavailable");
    }

    @Test
    void incompleteGovernanceIdentityCannotBeMistakenForAnUnrelatedSecurityEvent() {
        var writer = new ReplayWriter();
        writer.write(new AuditEvent("bad", AuditEventType.TABLE_ALTERED, AT, "alice",
                null, null, null, null, null, null, null, List.of(), true, null, 0, 0, 0,
                Map.of("governance.operation_type", "TAG_CHANGE")));
        var trail = new MetaGovernanceAuditTrail(writer);
        assertThatThrownBy(trail::entryCount).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> trail.getEntriesForResource("orders")).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void sensitivityTagTogglesDurableAuditStateAcrossReconstruction() {
        var writer = new ReplayWriter();
        var trail = new MetaGovernanceAuditTrail(writer);
        var config = new MetaAuditConfigStore(trail);
        var tags = ColumnTagService.listenerOnly();
        tags.addListener(new TagBasedSecurityPolicy(config));
        UUID tableId = UUID.randomUUID();

        tags.assignTag(tableId, "lake", "sales", "orders", "salary", "sensitivity_level", null, "RESTRICTED");
        assertThat(config.isDetailedAuditEnabled("lake", "sales", "orders")).isTrue();
        int count = (int) trail.entryCount();
        var replay = new MetaAuditConfigStore(trail);
        replay.enableDetailedAudit("lake", "sales", "orders");
        assertThat(trail.entryCount()).isEqualTo(count);

        tags.assignTag(tableId, "lake", "sales", "orders", "email", "pii_type", null, "PII_EMAIL");
        assertThat(config.isDetailedAuditEnabled("lake", "sales", "orders")).isTrue();
        tags.removeTag(tableId, "lake", "sales", "orders", "salary", "sensitivity_level", "RESTRICTED");
        assertThat(new MetaAuditConfigStore(new MetaGovernanceAuditTrail(writer))
                .isDetailedAuditEnabled("lake", "sales", "orders")).isFalse();
        assertThat(trail.getEntriesForResource("lake.sales.orders")).hasSize(2);
        assertThatThrownBy(() -> tags.getTags("lake", "sales", "orders", "salary"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    static final class ReplayWriter implements QueryableAuditEventWriter {
        final Map<String, AuditEvent> events = new LinkedHashMap<>();
        int writes;

        @Override
        public void write(AuditEvent event) {
            writes++;
            AuditEvent existing = events.get(event.eventId());
            if (existing != null) {
                if (!existing.equals(event)) {
                    throw new IllegalStateException("Meta security audit conflict");
                }
                return;
            }
            events.put(event.eventId(), event);
        }

        @Override
        public List<AuditEvent> query(AuditEventQuery query) {
            return events.values().stream()
                    .filter(event -> query.principal() == null || query.principal().equals(event.principal()))
                    .filter(event -> query.eventType() == null || query.eventType() == event.eventType())
                    .filter(event -> query.from() == null || !event.timestamp().isBefore(query.from()))
                    .filter(event -> query.to() == null || !event.timestamp().isAfter(query.to()))
                    .sorted(Comparator.comparing(AuditEvent::timestamp).reversed())
                    .limit(query.limit()).toList();
        }
    }
}
