package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.SecurityAuditClient.Event;
import org.pangrova.security.api.audit.AccessedObject;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.enums.AuditEventType;

import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaSecurityAuditTest {
    private static final AuditEvent EVENT = new AuditEvent("entry", AuditEventType.TABLE_ACCESSED,
            Instant.ofEpochSecond(4, 123456789), "reader", null, "trace", "span", "query",
            null, "catalog", "schema", List.of(new AccessedObject("TABLE", "catalog", "schema",
            "orders", List.of("id"), "SELECT")), false, "denied", 50, 20, 1, Map.of("z", "a", "tenant", "一"));

    @Test
    void preservesEveryFieldAndNanoseconds() {
        var row = MetaSecurityAudit.freeze(EVENT);
        assertThat(MetaSecurityAudit.decode(row)).isEqualTo(EVENT);
        assertThat(row.at().getNano()).isEqualTo(123456789);
    }

    @Test
    void modifiedHeaderOrMalformedBodyDoesNotBecomeAnEmptyResult() {
        var row = MetaSecurityAudit.freeze(EVENT);
        for (var altered : List.of(
                new Event("another", row.at(), row.type(), row.principal(), row.body()),
                new Event(row.id(), row.at(), row.type(), "other", row.body()),
                new Event(row.id(), row.at(), row.type(), row.principal(), ByteString.copyFromUtf8("{}")),
                new Event(row.id(), row.at(), row.type(), row.principal(), row.body().concat(row.body())))) {
            assertThatThrownBy(() -> MetaSecurityAudit.decode(altered)).isInstanceOf(UncheckedIOException.class);
        }
    }

    @Test
    void noCoordinatorCannotProvideAnAuditStore() {
        assertThatThrownBy(() -> new MetaSecurityAudit(null)).isInstanceOf(NullPointerException.class);
    }
}
