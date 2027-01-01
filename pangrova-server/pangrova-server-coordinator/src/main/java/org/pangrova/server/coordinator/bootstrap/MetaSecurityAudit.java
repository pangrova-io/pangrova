package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.google.protobuf.ByteString;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SecurityAuditClient.Event;
import org.pangrova.metastore.client.SecurityAuditClient.Filter;
import org.pangrova.persistence.security.api.audit.QueryableAuditEventWriter;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.audit.AuditEventQuery;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collector;
import java.util.stream.Collectors;

/** Deployment-internal audit history, independent of Query's terminal records. */
final class MetaSecurityAudit implements QueryableAuditEventWriter {
    private static final Duration BUDGET = Duration.ofSeconds(3);
    private static final ObjectWriter WRITER = JsonMapperFactory.writer().forType(AuditEvent.class)
            .with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
    private static final ObjectReader READER = JsonMapperFactory.reader().forType(AuditEvent.class)
            .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
                    DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES,
                    DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final CoordinatorMetaRuntime runtime;

    MetaSecurityAudit(CoordinatorMetaRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "Security audit requires Coordinator membership");
    }

    static Event freeze(AuditEvent event) {
        try {
            return new Event(event.eventId(), event.timestamp(), event.eventType().name(), event.principal(),
                    ByteString.copyFrom(WRITER.writeValueAsBytes(event)));
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode security event", failure);
        }
    }

    static AuditEvent decode(Event row) {
        try {
            AuditEvent event = READER.readValue(row.body().newInput());
            if (event == null || !freeze(event).equals(row)) {
                throw new IOException("Security event identity or payload differs from its record");
            }
            return event;
        } catch (IOException failure) {
            throw new UncheckedIOException("Invalid security audit event", failure);
        }
    }

    @Override public void write(AuditEvent event) {
        var row = freeze(event);
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        runtime.requireConfirmedReady(workflow);
        var actor = runtime.readCoordinatorEnrollment(deadline);
        runtime.requireConfirmedReady(workflow);
        runtime.securityAudit().append(row, actor, deadline, workflow);
    }

    @Override public List<AuditEvent> query(AuditEventQuery query) {
        return collect(query, Collectors.toUnmodifiableList());
    }

    @Override public <A, R> R collect(AuditEventQuery query, Collector<AuditEvent, A, R> collector) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        runtime.requireConfirmedReady(workflow);
        var filter = new Filter(query.principal(), query.eventType() == null ? null : query.eventType().name(),
                query.from(), query.to(), query.limit());
        var rows = runtime.securityAudit().collect(filter, deadline, workflow,
                Collectors.mapping(MetaSecurityAudit::decode, collector));
        runtime.requireConfirmedReady(workflow);
        return rows;
    }
}
