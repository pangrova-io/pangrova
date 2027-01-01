package org.pangrova.persistence.security.api.audit;

import org.pangrova.common.api.annotation.Experimental;

import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.audit.AuditEventQuery;
import org.pangrova.security.api.audit.AuditEventWriter;

import java.util.List;
import java.util.stream.Collector;

/**
 * An {@link AuditEventWriter} whose persisted events can be read back.
 *
 * <p>The plain {@link AuditEventWriter} contract only guarantees that an event is
 * accepted for writing; a log-only writer satisfies it by emitting
 * a log line, which is neither durably structured nor queryable. Compliance and
 * incident-response workflows need to answer questions such as "show every
 * {@code ACCESS_DENIED} for principal {@code alice} in the last 24h" — that is the
 * contract added here.</p>
 *
 * <p>Implementations MUST persist events durably
 * so they survive process restart and MUST honour {@link AuditEventQuery} filters.</p>
 */
@Experimental
public interface QueryableAuditEventWriter extends AuditEventWriter {

    /**
     * Reads persisted audit events matching the given criteria, most recent first.
     *
     * @param query the filter criteria (never null)
     * @return matching events, newest first, bounded by {@link AuditEventQuery#limit()}
     */
    List<AuditEvent> query(AuditEventQuery query);

    /**
     * Reduce one ordered query. Keep the accumulator private until all pages have been
     * verified. A failed read must not expose a partial result through the collector.
     */
    default <A, R> R collect(AuditEventQuery query, Collector<AuditEvent, A, R> collector) {
        return query(query).stream().collect(collector);
    }
}
