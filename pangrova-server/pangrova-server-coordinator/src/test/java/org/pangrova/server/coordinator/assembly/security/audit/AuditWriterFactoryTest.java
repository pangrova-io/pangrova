package org.pangrova.server.coordinator.assembly.security.audit;

import org.junit.jupiter.api.Test;
import org.pangrova.persistence.security.api.audit.QueryableAuditEventWriter;
import org.pangrova.security.api.audit.AccessedObject;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.audit.AuditEventQuery;
import org.pangrova.security.api.enums.AuditEventType;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AuditWriterFactoryTest {
    @Test
    void absentStoreCannotSelectLogOnly() {
        assertThatThrownBy(() -> AuditWriterFactory.create(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("Durable security audit");
    }

    @Test
    void writerPreservesStructuredTableControlDetailsOnce() {
        var store = new Store();
        var writer = AuditWriterFactory.create(store);
        var row = event();
        writer.write(row);
        assertThat(store.query(AuditEventQuery.byType(row.eventType()))).containsExactly(row);
        assertThat(row.properties()).containsEntry("writer_kind", "EXTERNAL");
        assertThat(row.accessedObjects()).singleElement()
                .satisfies(object -> assertThat(object.table()).isEqualTo("orders"));
    }

    @Test
    void loggingCannotConcealFailureOrTriggerADuplicateWrite() {
        var store = new Store();
        var failure = new IllegalStateException("unconfirmed");
        store.failure = failure;
        var writer = AuditWriterFactory.create(store);
        assertThatThrownBy(() -> writer.write(event())).isSameAs(failure);
        assertThat(store.attempts).isOne();
        assertThat(store.rows).isEmpty();
    }

    private static AuditEvent event() {
        return new AuditEvent(UUID.randomUUID().toString(), AuditEventType.EXTERNAL_COMMIT_OBSERVED,
                Instant.now(), "user", null, null, null, null, null, "cat", "db",
                List.of(new AccessedObject("TABLE", "cat", "db", "orders", List.of(), "COMMIT_OBSERVED")),
                true, null, 0, 0, 0, Map.of("table_id", "6b1d9f02-52b4-4f1c-9a6e-2f0dc8f31c44",
                        "writer_kind", "EXTERNAL"));
    }

    private static final class Store implements QueryableAuditEventWriter {
        private int attempts;
        private RuntimeException failure;
        private final List<AuditEvent> rows = new ArrayList<>();

        @Override public void write(AuditEvent event) {
            attempts++;
            if (failure != null) throw failure;
            rows.add(event);
        }

        @Override public List<AuditEvent> query(AuditEventQuery query) {
            return rows.stream().filter(row -> row.eventType() == query.eventType()).toList();
        }
    }
}
