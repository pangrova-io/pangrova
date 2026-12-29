package org.pangrova.server.coordinator.assembly.security.audit;

import org.pangrova.persistence.security.api.audit.QueryableAuditEventWriter;
import org.pangrova.security.api.audit.AuditEventWriter;
import org.pangrova.security.audit.LoggingAuditEventWriter;

import java.util.Objects;

/** Structured logging mirrors the durable writer. A log line cannot acknowledge persistence. */
public final class AuditWriterFactory {
    private AuditWriterFactory() {}

    /** Attaches a structured log mirror to the required durable writer. */
    public static AuditEventWriter create(QueryableAuditEventWriter store) {
        Objects.requireNonNull(store, "Durable security audit store is required");
        var log = new LoggingAuditEventWriter();
        return event -> {
            try {
                store.write(event);
            } finally {
                log.write(event);
            }
        };
    }
}
