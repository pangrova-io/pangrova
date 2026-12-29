package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.persistence.query.memory.audit.InMemoryQueryAuditStore;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.server.coordinator.bootstrap.query.audit.QueryAuditServices;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.enums.AuditEventType;
import org.pangrova.persistence.security.api.audit.QueryableAuditEventWriter;
import org.pangrova.security.api.audit.AuditEventQuery;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CopyOnWriteArrayList;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies the actual audit emitter selected by application composition. */
class QueryAuditSinkSelectionTest {

    @Test
    void queryEmitterRequiresDurabilityAndMirrorsStructuredEventsToLog() {
        var rows = new CopyOnWriteArrayList<AuditEvent>();
        var store = new QueryableAuditEventWriter() {
            @Override public void write(AuditEvent event) { rows.add(event); }

            @Override public List<AuditEvent> query(AuditEventQuery filter) {
                return rows.stream().filter(row -> row.principal().equals(filter.principal())).toList();
            }
        };
        var auditServices = new QueryAuditServices(new InMemoryQueryAuditStore());
        var wiring = new QueryRuntimeFactory(new QueryRuntimeFactory.Dependencies(
                CoordinatorBootstrapConfig.withDefaults("audit-test", 0), new NoOpTracingProvider(),
                null, new ModuleIntegrationBootstrap(), null, auditServices.auditService(),
                auditServices.operatorStatsRegistry()));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> wiring.createAuditEmitter(null))
                .isInstanceOf(NullPointerException.class);
        var emitter = wiring.createAuditEmitter(store);
        String id = UUID.randomUUID().toString();
        var logger = (Logger) LoggerFactory.getLogger("pangrova.audit");
        var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        logger.addAppender(appender);
        try {
            emitter.emit(new AuditEvent(id, AuditEventType.EXTERNAL_COMMIT_OBSERVED,
                    Instant.now(), "audit-test", null, null, null, null, null, "catalog", "schema",
                    List.of(), true, null, 0, 0, 0, Map.of()));
            emitter.close();
            assertThat(emitter.shutdownTimedOut()).isFalse();
            assertThat(appender.list).anySatisfy(event ->
                    assertThat(event.getFormattedMessage()).contains("eventId=" + id));
            assertThat(store.query(AuditEventQuery.byPrincipal("audit-test"))).singleElement()
                    .satisfies(event -> assertThat(event.eventId()).isEqualTo(id));
        } finally {
            emitter.close();
            logger.detachAppender(appender);
            appender.stop();
        }
    }
}
