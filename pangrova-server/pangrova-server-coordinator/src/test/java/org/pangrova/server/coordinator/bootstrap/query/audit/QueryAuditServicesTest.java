package org.pangrova.server.coordinator.bootstrap.query.audit;

import org.junit.jupiter.api.Test;
import org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess;
import org.pangrova.observability.api.metrics.DoubleHistogram;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.query.api.audit.QueryAuditRecord;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class QueryAuditServicesTest {
    @Test
    void profileReadsKeepTheRequestedTenantAndPrincipal() {
        var record = record("profile-query");
        var services = new QueryAuditServices((id, access) -> Optional.of(record), null);
        var profiles = services.profileService();
        var owner = QueryAccess.scoped("user", "tenant", () -> {});
        var foreign = QueryAccess.scoped("user", "other", () -> {});
        var other = QueryAccess.scoped("another", "tenant", () -> {});
        assertThat(profiles.getVisibleProfile(record.queryId(), owner, null, true)).get()
                .extracting(profile -> profile.queryId()).isEqualTo(record.queryId());
        assertThat(profiles.getVisibleProfile("wrong-query", owner, null, true)).isEmpty();
        assertThat(profiles.getVisibleProfile(record.queryId(), foreign, null, true)).isEmpty();
        assertThat(profiles.getVisibleProfile(record.queryId(), other, null, true)).isEmpty();
    }

    @Test
    void aLaterReadCannotReuseAnotherCoordinatorOrAnExpiredObservation() {
        var row = record("same-query");
        var first = new QueryAuditServices((id, access) -> Optional.of(row), null);
        var second = new QueryAuditServices((id, access) -> Optional.empty(), null);
        assertThat(first.profileService().getProfile(row.queryId(), "user")).isPresent();
        assertThat(second.profileService().getProfile(row.queryId(), "user")).isEmpty();
        var expiry = new IllegalStateException("Tenant observation expired");
        var access = QueryAccess.scoped("user", "tenant", () -> { throw expiry; });
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                first.profileService().getVisibleProfile(row.queryId(), access, null, true)).isSameAs(expiry);
    }

    @Test
    void processMetricsProviderReachesTheOperatorRegistry() {
        var names = new ArrayList<String>();
        var services = new QueryAuditServices((id, access) -> Optional.empty(), new NoOpMetricsProvider() {
            @Override
            public DoubleHistogram createHistogram(String name, String description, String unit,
                    List<Double> boundaries) {
                names.add(name);
                return super.createHistogram(name, description, unit, boundaries);
            }

            @Override
            public LongCounter createCounter(String name, String description, String unit) {
                names.add(name);
                return super.createCounter(name, description, unit);
            }
        });
        assertThat(services.operatorStatsRegistry()).isNotNull();
        assertThat(names).containsExactlyInAnyOrder("pangrova.coordinator.stage.dispatch.latency_ms",
                "pangrova.coordinator.stage.preparation.queue_ms", "pangrova.coordinator.stage.preparation.run_ms",
                "pangrova.coordinator.stage.preparation.outcomes");
    }

    private static QueryAuditRecord record(String queryId) {
        return new QueryAuditRecord(queryId, "user", "SELECT 1", "tenant", 1, 1L, 1L, 0L, 1L,
                1L, Instant.parse("2026-01-01T00:00:00Z"), true);
    }
}
