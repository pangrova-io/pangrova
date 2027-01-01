package org.pangrova.persistence.query.memory.audit;

import org.pangrova.query.profiling.OperatorStatsSource;
import org.pangrova.query.profiling.QueryProfileService;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.audit.QueryAuditService;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests QueryProfileService: wires InMemoryQueryAuditStore.findById into profile lookup and
 * verifies that the profile exposes only counters the Coordinator can prove.
 */
class QueryProfileServiceTest {

    @Test
    void observesOneFrozenOwnerRecordAndOnlyReadsHistoryExplicitly() {
        var audit = new QueryAuditService(new InMemoryQueryAuditStore());
        var service = new QueryProfileService(audit);
        var owner = new QueryStateMachine(false, "alice");
        owner.bindSql("SELECT 1");
        assertThat(owner.tryTransition(QueryState.CANCELLED)).isTrue();
        var record = owner.freezeTerminalAudit("q");
        assertThat(owner.freezeTerminalAudit("q")).isSameAs(record);
        var profile = service.getVisibleProfile("q", QueryAccess.byPrincipal("alice"), owner, false).orElseThrow();
        assertThat(profile.sql()).isEqualTo("SELECT 1");
        assertThat(profile.success()).isFalse();
        assertThat(profile.totals().wallTimeMs()).isEqualTo(record.wallTimeMs());
        assertThat(service.getVisibleProfile("q", QueryAccess.byPrincipal("bob"), owner, false)).isEmpty();
        assertThat(service.getVisibleProfile("q", QueryAccess.byPrincipal("alice"), owner, true)).isEmpty();

        audit.persist(record);
        assertThat(service.getVisibleProfile("q", QueryAccess.byPrincipal("alice"), null, false)).isEmpty();
        assertThat(service.getVisibleProfile("q", QueryAccess.byPrincipal("alice"), null, true)).contains(profile);
        assertThat(service.getVisibleProfile("q", QueryAccess.byPrincipal("bob"), null, true)).isEmpty();
    }

    @Test
    void historyAndTelemetryRequireTheOriginalTenantAndCurrentObservation() {
        var audit = new QueryAuditService(new InMemoryQueryAuditStore());
        var owner = new QueryStateMachine(false, "alice");
        owner.setTenantId("tenant-a");
        owner.bindSql("SHOW CATALOGS");
        assertThat(owner.tryTransition(QueryState.CANCELLED)).isTrue();
        audit.persist(owner.freezeTerminalAudit("q"));
        var current = new java.util.concurrent.atomic.AtomicBoolean(true);
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var service = new QueryProfileService(audit, id -> {
            reads.incrementAndGet();
            current.set(false);
            return List.of();
        });
        var access = QueryAccess.scoped("alice", "tenant-a", () -> {
            if (!current.get()) throw new IllegalStateException("expired membership");
        });
        var moved = QueryAccess.scoped("alice", "tenant-b", access::requireCurrent);
        assertThat(service.getVisibleProfile("q", moved, owner, false)).isEmpty();
        assertThat(service.getVisibleProfile("q", moved, null, true)).isEmpty();
        assertThat(service.getVisibleProfile("other", access, owner, false)).isEmpty();
        assertThat(reads).hasValue(0);
        assertThatThrownBy(() -> service.getVisibleProfile("q", access, null, true))
                .hasMessageContaining("expired membership");
        assertThat(reads).hasValue(1);
    }

    @Test
    void profileCopiesInputCollectionsAndExposesOnlyImmutableLists() {
        var operators = new ArrayList<OperatorStatsSource.Metric>();
        var metric = metric("Scan", "node", 0, 0);
        operators.add(metric);
        var attempt = attempt("task", 1, operators);
        var attempts = new ArrayList<>(List.of(attempt));
        var profile = new QueryProfileService.QueryProfile("q", "SELECT 1", true, attempts,
                new QueryProfileService.ProfileTotals(1, 1L, 1L, 1L), true, null);
        operators.clear();
        attempts.clear();

        assertThat(profile.attempts()).containsExactly(attempt);
        assertThat(attempt.operators()).containsExactly(metric);
        assertThatThrownBy(() -> profile.attempts().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> attempt.operators().clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void getProfileReturnsEmptyWhenQueryNotFound() {
        var store = new InMemoryQueryAuditStore();
        var service = new QueryProfileService(new QueryAuditService(store));

        Optional<QueryProfileService.QueryProfile> result = service.getProfile("nonexistent", "user-1");

        assertThat(result).isEmpty();
    }

    @Test
    void getProfileReturnsStructuredDataAfterAuditSave() {
        var store = new InMemoryQueryAuditStore();
        var auditService = new QueryAuditService(store);
        var service = new QueryProfileService(auditService);

        auditService.persist(record("q-profile-1", "SELECT * FROM orders", 2, 5_000L, null, null, null, null));

        Optional<QueryProfileService.QueryProfile> result = service.getProfile("q-profile-1", "user-1");

        assertThat(result).isPresent();
        var profile = result.get();
        assertThat(profile.queryId()).isEqualTo("q-profile-1");
        assertThat(profile.sql()).isEqualTo("SELECT * FROM orders");
        assertThat(profile.success()).isTrue();
    }

    @Test
    void unretainedTelemetryLeavesNativeCountersUnmeasuredRatherThanZero() {
        var store = new InMemoryQueryAuditStore();
        var auditService = new QueryAuditService(store);
        var service = new QueryProfileService(auditService);

        auditService.persist(record("q-tree-1", "SELECT 1", 2, 400L, null, null, null, null));

        var profile = service.getProfile("q-tree-1", "user-1").orElseThrow();

        assertThat(profile.telemetryAvailable()).isFalse();
        assertThat(profile.attempts()).isEmpty();
        assertThat(profile.totals().wallTimeMs()).isEqualTo(400L);
        assertThat(profile.totals().nativeCpuTimeMs()).isNull();
        assertThat(profile.totals().nativeSpilledBytes()).isNull();
        assertThat(profile.totals().outputRows()).isNull();
    }

    @Test
    void profileUsesRetainedOperatorTelemetry() {
        var store = new InMemoryQueryAuditStore();
        var auditService = new QueryAuditService(store);
        var metric = new OperatorStatsSource.Metric(
                "TableScan", "node-1", 100, 50, 200, 100, 2_000_000, 3_000_000, 4096, 0,
                1_500_000, 0, 0, 300_000, 1_200_000, List.of());
        var attempt = new OperatorStatsSource.Attempt(2, 1, 4, 0, "task-1", "worker-1",
                "FINISHED", 7, 3L, 2L, 1L, List.of(metric),
                new OperatorStatsSource.ObjectReads(160, 128, 2, 1, 1, 4, 1, 144, 32, 96), null,
                new OperatorStatsSource.ArtifactCache(1, 2, 64, 120, 0, 0));
        var service = new QueryProfileService(auditService, queryId -> List.of(attempt));

        auditService.persist(record("q-telemetry-1", "SELECT 1", 1, 300L, 1L, 2L, 1L, 1L));

        var profile = service.getProfile("q-telemetry-1", "user-1").orElseThrow();
        assertThat(profile.telemetryAvailable()).isTrue();
        assertThat(profile.attempts()).containsExactly(attempt);
        assertThat(profile.attempts().get(0).nativeArtifactCache().hitBytes()).isEqualTo(64L);
        assertThat(profile.attempts().get(0).operators()).containsExactly(metric);
        assertThat(profile.attempts().get(0).operators().get(0).waitForConnectorNanos()).isEqualTo(1_200_000);
    }

    @Test
    void nativeTotalsTravelWithTheRecordAndPairWithRetainedAttemptDetail() {
        var store = new InMemoryQueryAuditStore();
        var auditService = new QueryAuditService(store);
        var first = attempt("task-a", 100, List.of(metric("Scan", "n-1", 40, 7),
                metric("Filter", "n-2", 0, 5)));
        var second = attempt("task-b", 250, List.of(metric("Agg", "n-3", 60, 0)));
        var service = new QueryProfileService(auditService, queryId -> List.of(first, second));
        var frozen = record("q-native-1", "SELECT 1", 3, 900L, null, null, null, 42L);

        auditService.persist(frozen.withNativeTelemetry(2, 350L, 12L));

        var profile = service.getProfile("q-native-1", "user-1").orElseThrow();

        assertThat(profile.totals().nativeCpuTimeMs()).isEqualTo(350L);
        assertThat(profile.totals().nativeSpilledBytes()).isEqualTo(12L);
        assertThat(profile.totals().outputRows()).isEqualTo(42L);
        assertThat(profile.totals().wallTimeMs()).isEqualTo(900L);
        assertThat(profile.attempts()).containsExactly(first, second);
    }

    @Test
    void nativeTelemetryKeepsTheCoordinatorProvenIdentityAndFacts() {
        var frozen = record("q-native-2", "SELECT 1", 1, 100L, null, null, null, 11L);

        var enriched = frozen.withNativeTelemetry(3, 7L, 9L);

        assertThat(enriched.nativeAttemptCount()).isEqualTo(3L);
        assertThat(enriched.nativeCpuTimeMs()).isEqualTo(7L);
        assertThat(enriched.nativeSpilledBytes()).isEqualTo(9L);
        assertThat(enriched.queryId()).isEqualTo(frozen.queryId());
        assertThat(enriched.stageCount()).isEqualTo(frozen.stageCount());
        assertThat(enriched.outputRows()).isEqualTo(11L);
        assertThat(enriched.wallTimeMs()).isEqualTo(frozen.wallTimeMs());
    }

    // -- Helpers --

    private static QueryAuditRecord record(String queryId, String sql, int stages, long wallMs,
            Long nativeAttempts, Long nativeCpuMs, Long nativeSpillBytes, Long outputRows) {
        return new QueryAuditRecord(queryId, "user-1", sql, "tenant-1", stages, nativeAttempts,
                nativeCpuMs, nativeSpillBytes, outputRows, wallMs, Instant.now(), true);
    }

    private static OperatorStatsSource.Attempt attempt(String taskId, long cpuMs,
            List<OperatorStatsSource.Metric> operators) {
        return new OperatorStatsSource.Attempt(0, 1, 1, 0, taskId, "worker", "FINISHED",
                5, 1L, cpuMs, 0L, operators, null, null, null);
    }

    private static OperatorStatsSource.Metric metric(String type, String nodeId, long cpuNanos,
            long spillBytes) {
        return new OperatorStatsSource.Metric(type, nodeId, 1, 1, 4, 4, cpuNanos, 700, 4, spillBytes,
                0, 0, 0, 0, 0, List.of());
    }
}
