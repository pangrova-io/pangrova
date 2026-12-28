package org.pangrova.governance.runtime.quality;

import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.runtime.quality.TestQualityRuleExecutor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link CronScheduler} leader election integration.
 * Verifies that scheduled quality checks only execute on the leader node.
 */
class CronSchedulerTest {

    private CronScheduler scheduler;

    @AfterEach
    void cleanup() {
        if (scheduler != null) {
            scheduler.close();
        }
    }

    @Test
    void leaderExecutesScheduledCheck() {
        var counter = new AtomicInteger(0);
        GovernanceStatementHandler handler = countingHandler(counter);

        scheduler = new CronScheduler(handler, () -> true);
        scheduler.runCheck(rule(1, "check_rule"));

        assertThat(counter.get()).isEqualTo(1);
    }

    @Test
    void nonLeaderSkipsScheduledCheck() {
        var counter = new AtomicInteger(0);
        GovernanceStatementHandler handler = countingHandler(counter);

        scheduler = new CronScheduler(handler, () -> false);
        scheduler.runCheck(rule(1, "check_rule"));

        assertThat(counter.get()).isZero();
    }

    @Test
    void dynamicLeaderSwitchAllowsExecution() {
        var counter = new AtomicInteger(0);
        GovernanceStatementHandler handler = countingHandler(counter);
        var isLeader = new AtomicBoolean(false);

        scheduler = new CronScheduler(handler, isLeader::get);

        // Not leader — skip
        scheduler.runCheck(rule(1, "check_rule"));
        assertThat(counter.get()).isZero();

        // Become leader — execute
        isLeader.set(true);
        scheduler.runCheck(rule(1, "check_rule"));
        assertThat(counter.get()).isEqualTo(1);

        // Step down — skip again
        isLeader.set(false);
        scheduler.runCheck(rule(1, "check_rule"));
        assertThat(counter.get()).isEqualTo(1);
    }

    @Test
    void defaultConstructorAlwaysExecutes() {
        var counter = new AtomicInteger(0);
        GovernanceStatementHandler handler = countingHandler(counter);

        scheduler = new CronScheduler(handler);
        scheduler.runCheck(rule(1, "check_rule"));

        assertThat(counter.get())
                .as("default constructor implies single-coordinator mode (always leader)")
                .isEqualTo(1);
    }

    @Test
    void onlyCurrentLeaderAdmitsExecution() {
        var leaderCounter = new AtomicInteger(0);
        var followerCounter = new AtomicInteger(0);
        GovernanceStatementHandler leaderHandler = countingHandler(leaderCounter);
        GovernanceStatementHandler followerHandler = countingHandler(followerCounter);

        try (var leader = new CronScheduler(leaderHandler, () -> true);
             var follower = new CronScheduler(followerHandler, () -> false)) {

            DataQualityRule rule = rule(1, "shared_rule");
            leader.runCheck(rule);
            follower.runCheck(rule);

            assertThat(leaderCounter.get()).isEqualTo(1);
            assertThat(followerCounter.get()).isZero();
            assertThat(leaderCounter.get() + followerCounter.get())
                    .as("the current leader admits the check while the follower skips it")
                    .isEqualTo(1);
        }
    }

    @Test
    void nullLeaderCheckThrowsNullPointerException() {
        assertThatThrownBy(() -> new CronScheduler(simpleHandler(), null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("leaderCheck");
    }

    @Test
    void nullHandlerThrowsNullPointerException() {
        assertThatThrownBy(() -> new CronScheduler(null, () -> true))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("handler");
    }

    @Test
    void scheduleAndCancelRule() {
        scheduler = new CronScheduler(simpleHandler(), () -> true);
        DataQualityRule rule = rule(1, "cancel_test");
        scheduler.scheduleRule(rule);
        assertThatCode(() -> scheduler.cancelRule(rule.ruleId()))
                .doesNotThrowAnyException();
    }

    @Test
    void computeNextDelayForEveryMinuteCron() {
        scheduler = new CronScheduler(simpleHandler(), () -> true);
        long delayMs = scheduler.computeNextDelayMs("* * * * *");
        // Every-minute cron: next execution is within 60 seconds
        assertThat(delayMs).isBetween(0L, 60_000L);
    }

    @Test
    void computeNextDelayForEveryFiveMinutesCron() {
        scheduler = new CronScheduler(simpleHandler(), () -> true);
        long delayMs = scheduler.computeNextDelayMs("*/5 * * * *");
        // Every 5 minutes: next execution is within 5 minutes
        assertThat(delayMs).isBetween(0L, 300_000L);
    }

    @Test
    void computeNextDelayForHourlyCron() {
        scheduler = new CronScheduler(simpleHandler(), () -> true);
        long delayMs = scheduler.computeNextDelayMs("0 * * * *");
        // Hourly at minute 0: next execution is within 1 hour
        assertThat(delayMs).isBetween(0L, 3_600_000L);
    }

    @Test
    void invalidAndNumericSchedulesAreRejectedWithoutChoosingAnAlternateInterval() {
        scheduler = new CronScheduler(simpleHandler(), () -> true);
        for (String invalid : List.of("invalid_expression", "60")) {
            assertThatThrownBy(() -> scheduler.computeNextDelayMs(invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void cancellationDuringAnAdmittedCallbackCannotRearmTheSchedule() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var exited = new java.util.concurrent.CountDownLatch(1);
        var delaysComputed = new AtomicInteger();
        var checked = new AtomicInteger();
        scheduler = new CronScheduler(countingHandler(checked), () -> {
            entered.countDown();
            try {
                if (!release.await(5, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("blocked");
                return true;
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new AssertionError(failure);
            } finally {
                exited.countDown();
            }
        }) {
            @Override Occurrence nextOccurrence(String expression, Instant previous) {
                return new Occurrence(Instant.EPOCH, delaysComputed.incrementAndGet() == 1 ? 1L : 60_000L);
            }
        };
        try {
            scheduler.scheduleRule(rule(1, "cancel"));
            assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            scheduler.cancelRule(1);
            release.countDown();
            assertThat(exited.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            scheduler.close();
            assertThat(delaysComputed).hasValue(1);
            assertThat(checked).hasValue(1);
        } finally {
            release.countDown();
        }
    }

    @Test
    void originalOccurrenceSurvivesDelayedDispatchAndPendingIsNotSuccess() throws Exception {
        var audit = new org.pangrova.governance.runtime.audit.InMemoryGovernanceAuditTrail();
        var planned = Instant.parse("2026-01-01T12:00:00Z");
        var observed = new java.util.concurrent.atomic.AtomicReference<Instant>();
        var rearmed = new java.util.concurrent.CountDownLatch(1);
        var calls = new AtomicInteger();
        scheduler = new CronScheduler((rule, epoch, scheduledAt) -> {
            assertThat(epoch).isEqualTo(73L);
            observed.set(scheduledAt);
            calls.incrementAndGet();
            throw new CronScheduler.UnconfirmedException("pending", new IllegalStateException("lost reply"));
        }, () -> true, audit, true) {
            @Override Occurrence nextOccurrence(String expression, Instant previous) {
                if (previous == null) return new Occurrence(planned, 1L);
                assertThat(previous).isEqualTo(planned);
                rearmed.countDown();
                return new Occurrence(previous.plusSeconds(3600), 60000L);
            }
        };
        scheduler.reconcileDiscoveredRule(rule(7, "expected"), 73);
        assertThat(rearmed.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        assertThat(calls).hasValue(1);
        assertThat(observed.get()).isEqualTo(planned);
        assertThat(audit.getEntriesForResource("catalog.schema.table")).singleElement()
                .satisfies(entry -> assertThat(entry.afterState()).containsEntry("outcome", "UNCONFIRMED")
                        .containsEntry("epoch", "73").containsEntry("scheduledAt", planned.toString()));
    }

    @Test
    void discoveryUsesExactUtcMinutesAndCannotReplayAfterClockRollback() {
        scheduler = CronScheduler.forScheduledHandler((rule, term, at) -> Optional.empty(), () -> true, null);
        var previous = Instant.now().plusSeconds(172800).truncatedTo(java.time.temporal.ChronoUnit.HOURS);
        var next = scheduler.nextOccurrence("0 * * * *", previous);
        assertThat(next.scheduledAt()).isEqualTo(previous.plusSeconds(3600));
        assertThat(next.delayMs()).isPositive();
    }

    @Test
    void closeIsIdempotent() {
        scheduler = new CronScheduler(simpleHandler(), () -> true);
        assertThatCode(() -> {
            scheduler.close();
            scheduler.close();
        }).doesNotThrowAnyException();
        scheduler = null; // prevent double-close in @AfterEach
    }

    @Test
    void handlerExceptionDoesNotPropagateFromRunCheck() {
        GovernanceStatementHandler throwingHandler = new GovernanceStatementHandler(
                new InMemoryQualityRuleStore(), new TestQualityRuleExecutor(),
                new DataQualityAlerter(new AlertChannelRegistry())) {
            @Override
            Optional<QualityCheckResult> handleScheduledRule(DataQualityRule scheduled) {
                throw new RuntimeException("simulated failure");
            }
        };

        scheduler = new CronScheduler(throwingHandler, () -> true);
        assertThatCode(() -> scheduler.runCheck(rule(1, "failing_rule")))
                .doesNotThrowAnyException();
    }

    @Test
    void scheduledCheckRunsOnlyItsCurrentRuleAndAuditsFailedEvaluation() {
        var store = new InMemoryQualityRuleStore();
        var initial = rule(1, "scheduled");
        var tableId = new java.util.UUID(0, 10);
        var scheduled = new DataQualityRule(initial.ruleId(), initial.ruleName(), initial.catalogName(),
                initial.schemaName(), initial.tableName(), "id > 0", initial.severity(), initial.message(),
                initial.enabled(), initial.schedule(), initial.createdAt(), initial.updatedAt(),
                initial.executionIdentity(), tableId);
        store.saveRule(scheduled);
        store.saveRule(rule(2, "sibling"));
        var observed = new java.util.ArrayList<DataQualityRule>();
        var handler = new GovernanceStatementHandler(store, current -> {
            observed.add(current);
            return new QualityCheckResult(0, current.ruleId(), current.ruleName(), current.tableName(),
                    current.severity(), Instant.now(), false, 5, 2, 1, "2 violations", current.tableId());
        }, new DataQualityAlerter(new AlertChannelRegistry()));
        var audit = new org.pangrova.governance.runtime.audit.InMemoryGovernanceAuditTrail();
        scheduler = new CronScheduler(handler, () -> true, audit);
        store.saveRule(new DataQualityRule(scheduled.ruleId(), scheduled.ruleName(), scheduled.catalogName(),
                scheduled.schemaName(), scheduled.tableName(), "id > 10", scheduled.severity(), scheduled.message(),
                scheduled.enabled(), scheduled.schedule(), scheduled.createdAt(), scheduled.updatedAt().plusSeconds(1),
                scheduled.executionIdentity(), tableId));

        scheduler.runCheck(scheduled);

        assertThat(observed).extracting(DataQualityRule::checkExpression).containsExactly("id > 10");
        assertThat(store.getRecentResults()).hasSize(1);
        assertThat(audit.getEntriesForResource("catalog.schema.table")).singleElement()
                .satisfies(entry -> assertThat(entry.afterState()).containsEntry("outcome", "FAILED"));
    }

    @Test
    void disabledAndDeletedRulesDoNotExecuteStaleCallbacks() {
        var store = new InMemoryQualityRuleStore();
        var executions = new AtomicInteger();
        var handler = new GovernanceStatementHandler(store, current -> {
            executions.incrementAndGet();
            throw new AssertionError("Disabled or deleted rule reached executor");
        }, new DataQualityAlerter(new AlertChannelRegistry()));
        var audit = new org.pangrova.governance.runtime.audit.InMemoryGovernanceAuditTrail();
        scheduler = new CronScheduler(handler, () -> true, audit);
        DataQualityRule scheduled = rule(1, "scheduled");
        store.saveRule(new DataQualityRule(1, "disabled", "catalog", "schema", "table",
                "true", Severity.WARNING, "msg", false, "0 * * * *", Instant.now(), Instant.now(), null, null));
        scheduler.runCheck(scheduled);
        scheduler.runCheck(rule(2, "deleted"));
        assertThat(executions).hasValue(0);
        assertThat(store.getRecentResults()).isEmpty();
        assertThat(audit.getEntriesForResource("catalog.schema.table")).hasSize(2)
                .allSatisfy(entry -> assertThat(entry.afterState()).containsEntry("outcome", "SKIPPED"));
    }

    @Test
    void changedTimerBindingSkipsWhileManualRunUsesTheCurrentRule() {
        var store = new InMemoryQualityRuleStore();
        var executed = new AtomicInteger();
        org.pangrova.governance.api.quality.QualityRuleExecutor executor = current -> {
            executed.incrementAndGet();
            return new QualityCheckResult(0, current.ruleId(), current.ruleName(), current.tableName(),
                    current.severity(), Instant.now(), true, 5, 0, 1, null, current.tableId());
        };
        var handler = new GovernanceStatementHandler(store, executor, new DataQualityAlerter(new AlertChannelRegistry()));
        var audit = new org.pangrova.governance.runtime.audit.InMemoryGovernanceAuditTrail();
        scheduler = new CronScheduler(handler, () -> true, audit);
        var original = rule(1, "scheduled");
        var table = java.util.UUID.randomUUID();
        var scheduled = withTimerBinding(original, original.schedule(), original.executionIdentity(), table);
        var changedOwner = new QualityExecutionIdentity(
                "another-quality-user", scheduled.executionIdentity().tenantId());
        for (var changed : List.of(
                withTimerBinding(scheduled, "30 * * * *", scheduled.executionIdentity(), table),
                withTimerBinding(scheduled, null, scheduled.executionIdentity(), table),
                withTimerBinding(scheduled, scheduled.schedule(), changedOwner, table),
                withTimerBinding(scheduled, scheduled.schedule(), scheduled.executionIdentity(),
                        java.util.UUID.randomUUID()))) {
            store.saveRule(changed);
            scheduler.runCheck(scheduled);
        }
        assertThat(executed).hasValue(0);
        assertThat(audit.getEntriesForResource("catalog.schema.table")).hasSize(4)
                .allSatisfy(entry -> assertThat(entry.afterState()).containsEntry("outcome", "SKIPPED"));

        store.saveRule(scheduled);
        scheduler.runCheck(scheduled);
        assertThat(executed).hasValue(1);
        var rescheduled = withTimerBinding(scheduled, "30 * * * *", scheduled.executionIdentity(), table);
        store.saveRule(rescheduled);
        assertThat(handler.handleRunCheck(() -> new GovernanceStatementHandler.RuleScope(
                rescheduled.catalogName(), rescheduled.schemaName(), rescheduled.tableName(),
                table, rescheduled.executionIdentity()), executor)).hasSize(1);
        assertThat(executed).hasValue(2);
    }

    private static DataQualityRule withTimerBinding(DataQualityRule rule, String schedule,
            QualityExecutionIdentity identity, java.util.UUID table) {
        return new DataQualityRule(rule.ruleId(), rule.ruleName(), rule.catalogName(), rule.schemaName(),
                rule.tableName(), rule.checkExpression(), rule.severity(), rule.message(), rule.enabled(),
                schedule, rule.createdAt(), rule.updatedAt(), identity, table);
    }

    // --- Helpers ---

    private GovernanceStatementHandler countingHandler(AtomicInteger counter) {
        var ruleStore = new InMemoryQualityRuleStore();
        ruleStore.saveRule(rule(1, "check_rule"));
        var alerter = new DataQualityAlerter(new AlertChannelRegistry());
        return new GovernanceStatementHandler(ruleStore, new TestQualityRuleExecutor(), alerter) {
            @Override
            Optional<QualityCheckResult> handleScheduledRule(DataQualityRule scheduled) {
                counter.incrementAndGet();
                return super.handleScheduledRule(scheduled);
            }
        };
    }

    private GovernanceStatementHandler simpleHandler() {
        return new GovernanceStatementHandler(
                new InMemoryQualityRuleStore(), new TestQualityRuleExecutor(),
                new DataQualityAlerter(new AlertChannelRegistry()));
    }

    private static DataQualityRule rule(long id, String name) {
        return new DataQualityRule(id, name, "catalog", "schema", "table",
                "expression", Severity.WARNING, "msg", true, "0 * * * *",
                Instant.now(), Instant.now(),
                new QualityExecutionIdentity("quality-test-user", "quality-test-tenant"), null);
    }
}
