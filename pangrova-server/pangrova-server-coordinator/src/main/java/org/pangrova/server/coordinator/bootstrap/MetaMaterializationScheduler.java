package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.MaterializationScheduleReader;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.query.runtime.QueryManager;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** A timer only discovers original due occurrences; the QueryManager and Meta
 * journal own admission, processing, native publication and terminal drain. */
final class MetaMaterializationScheduler {
    record Leadership(CoordinatorProcessFence holder, long epoch) {
        Leadership {
            Objects.requireNonNull(holder);
            if (epoch <= 0) throw new IllegalArgumentException("Missing materialization leadership");
        }
    }

    private final CoordinatorMetaRuntime runtime;
    private final Supplier<Optional<Leadership>> leadership;
    private final QueryManager queries;
    private final ExecutionTraceContextFactory traces;
    private final Duration executionTimeout;
    private Optional<ByteString> cursor = Optional.empty();
    private Leadership prior;

    MetaMaterializationScheduler(CoordinatorMetaRuntime runtime, Supplier<Optional<Leadership>> leadership,
            QueryManager queries, ExecutionTraceContextFactory traces, Duration executionTimeout) {
        this.runtime = Objects.requireNonNull(runtime);
        this.leadership = Objects.requireNonNull(leadership);
        this.queries = Objects.requireNonNull(queries);
        this.traces = Objects.requireNonNull(traces);
        this.executionTimeout = Objects.requireNonNull(executionTimeout);
        if (executionTimeout.isNegative() || executionTimeout.isZero()) {
            throw new IllegalArgumentException("Missing materialization execution deadline");
        }
    }

    /** One bounded page per tick; advancing the volatile scan never settles a lease. */
    synchronized void tick() {
        var selected = leadership.get();
        if (selected.isEmpty()) {
            prior = null;
            cursor = Optional.empty();
            return;
        }
        var term = selected.orElseThrow();
        if (!term.equals(prior)) {
            prior = term;
            cursor = Optional.empty();
        }
        var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(3));
        var workflow = MetaCallDeadline.start(deadline, Duration.ofSeconds(3));
        var reader = runtime.materializationAuthority().schedules(term.holder(), term.epoch());
        var result = reader.read(cursor, MaterializationScheduleReader.MAX_PAGE, deadline, workflow);
        if (!(result instanceof MaterializationScheduleReader.Page page)) return;
        // Do not advance on a rejected holder, and never retry from a new
        // original query identity. A future scan will revisit any skipped row.
        requireHolder(term);
        for (var due : page.rows()) {
            if (!Instant.now().isBefore(page.expiresAt())) break;
            requireHolder(term);
            var run = new MetaScheduledMaterializationRun(due, term.holder(), () -> requireHolder(term),
                    page.expiresAt(), MetaCallDeadline.absoluteAfter(executionTimeout), traces);
            try {
                run.submit(queries);
            } catch (org.pangrova.query.api.exception.QueryRejectedException rejected) {
                // Admission can reject capacity or a racing original claim.
                // No local success, failure or lease settlement is fabricated.
            }
        }
        cursor = page.complete() ? Optional.empty() : page.lastVisited();
    }

    private void requireHolder(Leadership expected) {
        if (leadership.get().filter(expected::equals).isEmpty()) {
            throw new SecurityException("Materialization maintenance authority changed");
        }
    }
}
