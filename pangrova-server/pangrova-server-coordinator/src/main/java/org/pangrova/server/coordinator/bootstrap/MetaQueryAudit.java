package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.OwnedFact;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.Scope;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.event.QueryCompletedEvent;
import org.pangrova.query.api.event.QueryStatistics;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

/** Private terminal evidence. Query ID, tenant, principal and outcome come from the verified journal pair. */
record MetaQueryAudit(String sql, int stageCount, Long nativeAttempts, Long nativeCpuMs, Long nativeSpilledBytes,
        Long outputRows, long wallTimeMs, Instant completedAt, Lineage lineage) {
    private static final ObjectWriter WRITER = JsonMapperFactory.writer().forType(MetaQueryAudit.class);
    private static final ObjectReader READER = JsonMapperFactory.reader().forType(MetaQueryAudit.class)
            .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
                    DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES,
                    DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    MetaQueryAudit {
        if (stageCount < 0 || wallTimeMs < 0 || completedAt == null
                || negative(nativeCpuMs) || negative(nativeSpilledBytes) || negative(outputRows)
                || (nativeAttempts == null ? nativeCpuMs != null || nativeSpilledBytes != null : nativeAttempts < 1)) {
            throw new IllegalArgumentException("Invalid query audit measurement");
        }
    }

    private static boolean negative(Long value) {
        return value != null && value < 0;
    }

    /** Preserve exact dataset roles, snapshot and receipt evidence, including the original event times. */
    record Lineage(String namespace, Long started, long ended, String failure, QueryLineageMetadata datasets) {
        Lineage {
            if (namespace == null || namespace.isBlank() || namespace.indexOf(0) >= 0
                    || (started != null && started < 0) || ended < 0 || datasets == null) {
                throw new IllegalArgumentException("Invalid query lineage evidence");
            }
        }
    }

    static MetaQueryAudit capture(QueryAuditRecord row, Owner subject, QueryLineageFact start, QueryStateEvent event) {
        if (!row.queryId().equals(event.queryId()) || !subject.principal().equals(row.userId())
                || !subject.tenant().equals(row.tenantId()) || row.success() != "FINISHED".equals(event.state())) {
            throw new IllegalStateException("Query audit differs from the accepted execution");
        }
        var end = event.lineage();
        if (end != null && (end.sql() != null || start == null && end.lineage().inputs().isEmpty()
                && end.lineage().outputs().isEmpty())
                || start != null && (end == null || !start.queryId().equals(event.queryId())
                || start.phase() != LineageEventType.START || !start.namespace().equals(end.namespace())
                || !Objects.equals(start.sql(), row.sql()) || !start.lineage().equals(QueryLineageMetadata.empty()))) {
            throw new IllegalStateException("Query lineage does not match the original admission");
        }
        var captured = end == null ? null : new Lineage(end.namespace(), start == null ? null : start.timestampMs(),
                end.timestampMs(), end.failureMessage(), end.lineage());
        return new MetaQueryAudit(row.sql(), row.stageCount(), row.nativeAttemptCount(), row.nativeCpuTimeMs(),
                row.nativeSpilledBytes(), row.outputRows(), row.wallTimeMs(), row.completedAt(), captured);
    }

    /** Event identity and times come from the authenticated pair, never from a second history writer. */
    QueryCompletedEvent completed(String queryId, Owner subject, QueryState state, long created, long ended,
            QueryTerminalOutcome outcome) {
        if (state != QueryState.FINISHED && state != QueryState.FAILED && state != QueryState.CANCELLED) {
            throw new IllegalArgumentException("Query history requires a terminal event");
        }
        if (state != QueryState.FAILED && outcome.error() != null) {
            throw new IllegalArgumentException("Unexpected failure on a non-failed terminal event");
        }
        return new QueryCompletedEvent(queryId, sql, subject.principal(), state, created, ended,
                QueryStatistics.coordinatorFacts(wallTimeMs, nativeCpuMs, outputRows),
                Optional.ofNullable(outcome.error()).map(org.pangrova.query.api.error.QueryFailure::message),
                lineage == null ? QueryLineageMetadata.empty() : lineage.datasets());
    }

    QueryAuditRecord record(String tenant, QueryCompletedEvent event) {
        var totals = event.statistics();
        return new QueryAuditRecord(event.queryId(), event.principal(), event.sql(), tenant, stageCount,
                nativeAttempts, totals.cpuTimeMillis(), nativeSpilledBytes, totals.totalRows(),
                totals.wallTimeMillis(), completedAt, event.succeeded());
    }

    Optional<OwnedFact> terminalLineage(String queryId, Owner owner, QueryState state) {
        if (lineage == null) return Optional.empty();
        var phase = switch (state) {
            case FINISHED -> LineageEventType.COMPLETE;
            case FAILED -> LineageEventType.FAIL;
            case CANCELLED -> LineageEventType.ABORT;
            default -> throw new IllegalStateException("Lineage requires a verified terminal event");
        };
        var stored = new Scope(lineage.namespace(), owner.tenant(), owner.principal());
        var fact = new QueryLineageFact(lineage.namespace(), queryId, phase, lineage.ended(), null,
                lineage.failure(), lineage.datasets());
        return Optional.of(new OwnedFact(stored, fact));
    }

    /** The original receipt has first claim on the object. Partial lineage must never be published. */
    Optional<byte[]> encode(int available) {
        if (available <= 0 || available > MetaQueryReceiptFrame.MAX_BYTES) return Optional.empty();
        var bytes = new BoundedEvidence(available);
        try {
            WRITER.writeValue(bytes, this);
            return bytes.exceeded ? Optional.empty() : Optional.of(bytes.toByteArray());
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode query evidence", failure);
        }
    }

    static MetaQueryAudit decode(byte[] payload) throws IOException {
        if (payload.length == 0 || payload.length > MetaQueryReceiptFrame.MAX_BYTES) {
            throw new IOException("Invalid terminal evidence length");
        }
        MetaQueryAudit value = READER.readValue(payload);
        if (value == null || !Arrays.equals(payload, value.encode(payload.length).orElse(null))) {
            throw new IOException("Noncanonical terminal evidence");
        }
        return value;
    }

    private static final class BoundedEvidence extends ByteArrayOutputStream {
        private final int limit;
        private boolean exceeded;

        BoundedEvidence(int limit) {
            this.limit = limit;
        }

        @Override public void write(int value) {
            if (count == limit) exceeded = true;
            if (!exceeded) super.write(value);
        }

        @Override public void write(byte[] bytes, int offset, int length) {
            if (length > limit - count) exceeded = true;
            if (!exceeded) super.write(bytes, offset, length);
        }
    }
}
