package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.security.api.audit.AccessedObject;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.audit.AuditEventQuery;
import org.pangrova.security.api.enums.AuditEventType;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A real QUERY submission and an independent security event share the same durable writer. */
final class LiveSecurityAudit {
    private LiveSecurityAudit() {}

    static void verify(CoordinatorBootstrap host, String id, String principal, boolean restarted) {
        var store = new MetaSecurityAudit(host.metaRuntime());
        var submitted = store.query(new AuditEventQuery(principal, AuditEventType.QUERY_SUBMITTED, null, null, 16));
        assertThat(submitted).filteredOn(row -> id.equals(row.queryId())).singleElement()
                .satisfies(row -> assertThat(row.sql()).isEqualTo("SHOW CATALOGS"));
        var at = Instant.parse("2026-01-02T01:02:03.123456789Z");
        var event = external(id, at, principal);
        if (!restarted) {
            store.write(event);
            store.write(event);
            assertThatThrownBy(() -> store.write(external(id, at.plusNanos(1), principal)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("CONFLICT");
        }
        assertThat(store.query(new AuditEventQuery(principal, event.eventType(), at, at, 10)))
                .containsExactly(event);
        assertThat(store.query(new AuditEventQuery("other", event.eventType(), at, at, 10))).isEmpty();
        assertThat(store.query(new AuditEventQuery(principal, event.eventType(), at.plusNanos(1), null, 10)))
                .isEmpty();
        System.out.println("PASS Meta security audit original submission and unique external event restarted=" + restarted);
    }

    private static AuditEvent external(String id, Instant at, String principal) {
        return new AuditEvent("audit-" + id, AuditEventType.EXTERNAL_COMMIT_OBSERVED, at,
                principal, null, null, null, null, null, "cat", "db",
                List.of(new AccessedObject("TABLE", "cat", "db", "orders", List.of(), "COMMIT_OBSERVED")),
                true, null, 0, 0, 0, Map.of("table_id", "6b1d9f02-52b4-4f1c-9a6e-2f0dc8f31c44",
                        "writer_kind", "EXTERNAL"));
    }
}
