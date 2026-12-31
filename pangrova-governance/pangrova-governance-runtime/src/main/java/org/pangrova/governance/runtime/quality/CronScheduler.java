package org.pangrova.governance.runtime.quality;

import com.cronutils.model.Cron;
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import org.pangrova.governance.api.audit.GovernanceAuditTrail;
import org.pangrova.governance.api.enums.OperationType;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.common.concurrency.ExecutorDrain;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.time.ZonedDateTime;
import java.util.Map;
import java.util.Objects;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.concurrency.ThreadSafe;

/**
 * Schedules periodic data quality checks using standard cron expressions.
 *
 * <p>The {@code schedule} field on {@link DataQualityRule} is interpreted as a
 * UNIX cron expression (5 fields: minute hour day-of-month month day-of-week).
 * The scheduler calculates the delay until the next execution time and reschedules
 * after each run.</p>
 *
 * <p><strong>Leader election:</strong> When running in a multi-coordinator deployment,
 * a {@link BooleanSupplier} leader check is evaluated before each scheduled execution.
 * Only the leader coordinator actually runs the quality check; non-leader nodes skip
 * with a DEBUG log. This gates admission; durable occurrence fencing is required for exactly-once execution.</p>
 *
 * <p>One monitor protects schedule replacement, cancellation and callback rearming.
 * Callbacks run on a single {@link ScheduledExecutorService} outside that monitor. The underlying executor
 * is created via {@link ManagedExecutorFactory} which sets
 * {@code setRemoveOnCancelPolicy(true)} to prevent memory leaks on cancellation.</p>
 */
@ThreadSafe
public class CronScheduler implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(CronScheduler.class);
    private static final long SHUTDOWN_TIMEOUT_MS = 5000;

    /** Invoked once with the original planned time, even if dispatch was delayed. */
    @FunctionalInterface
    public interface ScheduledHandler {
        Optional<QualityCheckResult> run(DataQualityRule rule, long epoch, Instant scheduledAt);
    }

    /** A submitted operation whose outcome could not be confirmed. Never retry the same occurrence. */
    public static final class UnconfirmedException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public UnconfirmedException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    record Occurrence(Instant scheduledAt, long delayMs) {}

    private final ScheduledHandler scheduledHandler;
    private final boolean discovered;
    private final BooleanSupplier leaderCheck;
    private final GovernanceAuditTrail auditTrail;
    private final ScheduledExecutorService executor;
    private final CronParser cronParser;
    private final NavigableMap<Long, ScheduledRule> scheduledRules = new TreeMap<>();
    private boolean closed;

    private static final class ScheduledRule {
        final DataQualityRule rule;
        final long term;
        ScheduledFuture<?> future;

        ScheduledRule(DataQualityRule rule, long term) {
            this.rule = rule;
            this.term = term;
        }
    }

    /**
     * Creates a scheduler that always executes (single-coordinator mode).
     *
     * @param handler executes quality checks against catalog tables
     */
    public CronScheduler(GovernanceStatementHandler handler) {
        this(handler, () -> true, null);
    }

    /**
     * Creates a scheduler with leader election support.
     * Scheduled checks only execute when {@code leaderCheck} returns {@code true}.
     *
     * @param handler     executes quality checks against catalog tables
     * @param leaderCheck returns true if this node is the leader; false to skip execution
     */
    public CronScheduler(GovernanceStatementHandler handler, BooleanSupplier leaderCheck) {
        this(handler, leaderCheck, null);
    }

    /**
     * Creates a scheduler with leader election and audit trail persistence.
     * Each scheduled execution is recorded in the audit trail for compliance traceability.
     *
     * @param handler     executes quality checks against catalog tables
     * @param leaderCheck returns true if this node is the leader; false to skip execution
     * @param auditTrail  optional audit trail for recording executions (nullable)
     */
    public CronScheduler(GovernanceStatementHandler handler, BooleanSupplier leaderCheck,
                         GovernanceAuditTrail auditTrail) {
        this(ordinaryHandler(handler), leaderCheck, auditTrail, false);
    }

    /** Uses the Coordinator-owned scheduled handler without changing ordinary/manual rule execution. */
    @org.pangrova.common.api.annotation.Internal
    public static CronScheduler forScheduledHandler(ScheduledHandler scheduledHandler,
            BooleanSupplier leaderCheck, GovernanceAuditTrail auditTrail) {
        return new CronScheduler(scheduledHandler, leaderCheck, auditTrail, true);
    }

    private static ScheduledHandler ordinaryHandler(
            GovernanceStatementHandler handler) {
        Objects.requireNonNull(handler, "handler must not be null");
        return (rule, term, scheduledAt) -> handler.handleScheduledRule(rule);
    }

    CronScheduler(ScheduledHandler scheduledHandler,
            BooleanSupplier leaderCheck, GovernanceAuditTrail auditTrail, boolean discovered) {
        this.discovered = discovered;
        this.scheduledHandler = Objects.requireNonNull(scheduledHandler, "scheduledHandler");
        this.leaderCheck = Objects.requireNonNull(leaderCheck, "leaderCheck must not be null");
        this.auditTrail = auditTrail;
        var scheduledExecutor = (java.util.concurrent.ScheduledThreadPoolExecutor)
                ManagedExecutorFactory.newSingleThreadScheduledExecutor("cron-scheduler");
        scheduledExecutor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        this.executor = scheduledExecutor;
        this.cronParser = new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.UNIX));
    }

    /**
     * Schedules a quality rule for periodic execution.
     * The rule's schedule field is interpreted as a UNIX cron expression
     * (e.g. {@code 0 * * * *} for every hour, {@code *&#47;5 * * * *} for every 5 minutes).
     *
     * @param rule the quality rule to schedule
     */
    public synchronized void scheduleRule(DataQualityRule rule) {
        if (!discovered) schedule(rule, 0L);
    }

    /** Whether the existing maintenance tick, not per-node CREATE/startup, owns scheduling. */
    public boolean usesDiscovery() {
        return discovered;
    }

    synchronized void reconcileDiscoveredRule(DataQualityRule rule, long term) {
        if (!discovered || term <= 0) throw new IllegalArgumentException("Missing quality discovery epoch");
        schedule(rule, term);
    }

    synchronized long timerHorizon() {
        return scheduledRules.isEmpty() ? 0L : scheduledRules.lastKey();
    }

    synchronized List<Long> timerKeys(long after, long through, int limit) {
        var result = new java.util.ArrayList<Long>();
        for (long id : scheduledRules.subMap(after, false, through, true).navigableKeySet()) {
            result.add(id);
            if (result.size() == limit) break;
        }
        return List.copyOf(result);
    }

    private void schedule(DataQualityRule rule, long term) {
        if (closed) throw new IllegalStateException("Quality scheduler is closed");
        if (!rule.enabled() || rule.schedule() == null || rule.schedule().isBlank()) {
            cancelRule(rule.ruleId());
            return;
        }
        var previous = scheduledRules.get(rule.ruleId());
        if (discovered && previous != null && previous.term == term
                && GovernanceStatementHandler.sameScheduledBinding(previous.rule, rule)) {
            return;
        }
        Occurrence occurrence;
        try {
            occurrence = nextOccurrence(rule.schedule(), null);
        } catch (IllegalArgumentException invalidSchedule) {
            if (!discovered) throw invalidSchedule;
            LOG.warn("event=quality_schedule_invalid ruleId={}", rule.ruleId(), invalidSchedule);
            return;
        }
        var entry = new ScheduledRule(rule, term);
        arm(entry, occurrence);
        scheduledRules.put(rule.ruleId(), entry);
        if (previous != null) previous.future.cancel(false);
        LOG.info("action=schedule_rule, ruleName={}, cronExpression={}, initialDelayMs={}",
                rule.ruleName(), rule.schedule(), occurrence.delayMs());
    }

    /** Cancels future occurrences. An already admitted call may finish. */
    public synchronized void cancelRule(long ruleId) {
        var entry = scheduledRules.remove(ruleId);
        if (entry != null) entry.future.cancel(false);
    }

    @Override
    public void close() {
        synchronized (this) {
            closed = true;
            scheduledRules.values().forEach(entry -> entry.future.cancel(false));
            scheduledRules.clear();
        }
        ExecutorDrain.shutdownAndAwait(executor, SHUTDOWN_TIMEOUT_MS);
    }

    private void arm(ScheduledRule entry, Occurrence occurrence) {
        entry.future = executor.schedule(
                () -> ExecutorDrain.runOwned(executor, () -> runOccurrence(entry, occurrence.scheduledAt())),
                occurrence.delayMs(), TimeUnit.MILLISECONDS);
    }

    private void runOccurrence(ScheduledRule entry, Instant scheduledAt) {
        long id = entry.rule.ruleId();
        synchronized (this) {
            if (scheduledRules.get(id) != entry) return;
        }
        boolean rearm = true;
        try {
            rearm = executeCheck(entry.rule, entry.term, scheduledAt);
        } finally {
            synchronized (this) {
                if (scheduledRules.get(id) == entry) {
                    if (rearm) {
                        arm(entry, nextOccurrence(entry.rule.schedule(), scheduledAt));
                    } else {
                        scheduledRules.remove(id);
                    }
                }
            }
        }
    }

    private boolean executeCheck(DataQualityRule rule, long term, Instant scheduledAt) {
        try {
            if (!leaderCheck.getAsBoolean()) {
                LOG.debug("event=scheduled_check_skip reason=not_leader ruleName={}", rule.ruleName());
                return !discovered;
            }
            var result = scheduledHandler.run(rule, term, scheduledAt);
            if (result.isEmpty()) {
                recordExecution(rule, term, scheduledAt, "SKIPPED",
                        "Rule is disabled, missing, or its timer binding changed");
                return !discovered;
            } else if (result.orElseThrow().passed()) {
                recordExecution(rule, term, scheduledAt, "SUCCESS", null);
            } else {
                recordExecution(rule, term, scheduledAt, "FAILED", result.orElseThrow().errorMessage());
            }
        } catch (UnconfirmedException pending) {
            LOG.warn("event=scheduled_check_unconfirmed ruleId={} scheduledAt={}", rule.ruleId(), scheduledAt);
            recordExecution(rule, term, scheduledAt, "UNCONFIRMED", "Scheduled execution has no confirmed outcome");
        } catch (Exception e) {
            LOG.warn("action=scheduled_check_failed, ruleName={}, error={}",
                rule.ruleName(), e.getMessage());
            recordExecution(rule, term, scheduledAt, "FAILED", e.getMessage());
        }
        return true;
    }

    private void recordExecution(DataQualityRule rule, long term, Instant scheduledAt, String outcome,
            String errorMessage) {
        if (auditTrail == null) {
            return;
        }
        try {
            String resourcePath = rule.catalogName() + "." + rule.schemaName() + "." + rule.tableName();
            Map<String, String> afterState = Map.of(
                    "ruleName", rule.ruleName(),
                    "schedule", rule.schedule() != null ? rule.schedule() : "",
                    "scheduledAt", scheduledAt.toString(),
                    "epoch", Long.toString(term),
                    "outcome", outcome);
            String details = "Scheduled quality check " + outcome
                    + (errorMessage == null ? "" : " (" + errorMessage + ")");
            String operationId = "quality-check:" + rule.ruleId() + ":" + term + ":"
                    + scheduledAt.getEpochSecond() + ":" + scheduledAt.getNano() + ":" + outcome;
            auditTrail.recordOnce(
                    operationId,
                    scheduledAt,
                    "cron-scheduler",
                    OperationType.QUALITY_CHECK_EXECUTION,
                    resourcePath,
                    Map.of(),
                    afterState,
                    details);
        } catch (Exception e) {
            LOG.debug("event=audit_record_failed ruleName={} error={}",
                    rule.ruleName(), e.getMessage());
        }
    }

    /**
     * Executes a quality check for the given rule, respecting leader election.
     * Package-private for testability — allows direct invocation without waiting
     * for the scheduled executor timer.
     */
    void runCheck(DataQualityRule rule) {
        if (discovered) throw new IllegalStateException("A discovered rule needs its scheduled occurrence");
        executeCheck(rule, 0L, Instant.now());
    }

    /**
     * Validates a five-field UNIX expression against the same UTC clock as the timer.
     *
     * @param expression the schedule supplied by the rule owner
     * @throws IllegalArgumentException if the schedule is invalid or has no next occurrence
     */
    public void validateSchedule(String expression) {
        computeNextDelayMs(expression);
    }

    long computeNextDelayMs(String cronExpression) {
        return nextOccurrence(cronExpression, null).delayMs();
    }

    Occurrence nextOccurrence(String cronExpression, Instant previous) {
        Cron cron = cronParser.parse(cronExpression.trim());
        cron.validate();
        var now = discovered ? ZonedDateTime.now(ZoneOffset.UTC) : ZonedDateTime.now();
        // A wall-clock correction must not rearm an occurrence with an unresolved outcome.
        var after = previous != null && previous.isAfter(now.toInstant()) ? previous.atZone(now.getZone()) : now;
        var next = ExecutionTime.forCron(cron).nextExecution(after)
                .orElseThrow(() -> new IllegalArgumentException("Quality schedule has no next occurrence"));
        // Round the wait up so admission cannot run a fraction of a millisecond before the occurrence.
        long delay = Duration.between(now, next).plusNanos(TimeUnit.MILLISECONDS.toNanos(1) - 1).toMillis();
        return new Occurrence(next.toInstant(), Math.max(1L, delay));
    }
}
