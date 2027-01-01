package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.quality.QualityRuleStore.SchedulePage;
import org.pangrova.governance.runtime.quality.CronScheduler;
import org.pangrova.governance.runtime.quality.QualityScheduleDiscovery;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QualityRuleAuthorityClient;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.QualityScheduleAudit.Report;
import org.pangrova.metastore.client.QualityScheduleReader;
import org.pangrova.metastore.client.QualityScheduleReader.Page;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Discovery installs timers only. Each occurrence must refresh its own binding before admission. */
final class MetaQualitySchedules implements QualityScheduleDiscovery.Source {
    private static final Duration BUDGET = Duration.ofSeconds(2);
    private final Supplier<CoordinatorMetaRuntime> runtime;
    private final Supplier<Optional<ScheduledQualityTerm>> term;

    MetaQualitySchedules(Supplier<CoordinatorMetaRuntime> runtime, Supplier<Optional<ScheduledQualityTerm>> term) {
        this.runtime = Objects.requireNonNull(runtime);
        this.term = Objects.requireNonNull(term);
    }

    @FunctionalInterface
    interface Interruption {
        void record(DataQualityRule rule, long epoch, Instant at, Report report);
    }

    void observe(DataQualityRule rule, long epoch, Instant at, Report report) {
        var cut = open(epoch);
        var enrollment = cut.runtime().readCoordinatorEnrollment(cut.deadline());
        confirm(cut);
        cut.client().observeSchedule(cut.holder(), epoch, enrollment, rule.executionIdentity().tenantId(),
                rule.tableId(), rule.ruleId(), at, report, cut.deadline(), cut.budget());
        confirm(cut);
    }

    /** Completed checks already have a journal and an immutable measured result, including failed checks. */
    static CronScheduler.ScheduledHandler audited(CronScheduler.ScheduledHandler handler, Interruption audit) {
        return (rule, epoch, at) -> {
            Optional<QualityCheckResult> result;
            try {
                result = handler.run(rule, epoch, at);
            } catch (QueryRejectedException | AccessDeniedException | SecurityException
                    | IllegalArgumentException rejected) {
                throw recordFailure(audit, rule, epoch, at, Report.REJECTED, rejected);
            } catch (IllegalStateException | PangrovaException | SqlSessionException | StatusRuntimeException pending) {
                throw recordFailure(audit, rule, epoch, at, Report.UNCONFIRMED, pending);
            }
            if (result.isEmpty()) {
                try {
                    audit.record(rule, epoch, at, Report.SKIPPED);
                } catch (IllegalArgumentException | IllegalStateException | SecurityException
                        | PangrovaException | SqlSessionException | StatusRuntimeException failed) {
                    throw new CronScheduler.UnconfirmedException("Skipped timer audit unavailable", failed);
                }
            }
            return result;
        };
    }

    private static RuntimeException recordFailure(Interruption audit, DataQualityRule rule, long epoch, Instant at,
            Report report, RuntimeException original) {
        try {
            audit.record(rule, epoch, at, report);
        } catch (IllegalArgumentException | IllegalStateException | SecurityException
                | PangrovaException | SqlSessionException | StatusRuntimeException failed) {
            original.addSuppressed(failed);
            return new CronScheduler.UnconfirmedException("Interrupted timer audit unavailable", original);
        }
        if (report == Report.UNCONFIRMED && !(original instanceof CronScheduler.UnconfirmedException)) {
            return new CronScheduler.UnconfirmedException("Timer outcome unavailable", original);
        }
        return original;
    }

    Runnable discovery(CronScheduler scheduler) {
        var scan = new QualityScheduleDiscovery(this, scheduler,
                () -> term.get().map(ScheduledQualityTerm::epoch).orElse(0L), QualityScheduleReader.MAX_PAGE);
        return scan::tick;
    }

    @Override
    public long horizon(long epoch) {
        var cut = open(epoch);
        var page = require(cut.reader().horizon(cut.deadline(), cut.budget()));
        confirm(cut);
        return page.horizon();
    }

    @Override
    public SchedulePage page(long epoch, long after, long through, int limit) {
        var cut = open(epoch);
        var page = require(cut.reader().page(after, through, limit, cut.deadline(), cut.budget()));
        var rows = page.rows().stream().map(row -> MetaQualityRules.row(row.scope(), row.rule())).toList();
        confirm(cut);
        return new SchedulePage(page.lastVisited(), page.observedIds(), rows);
    }

    record Current(Scope scope, long catalogRevision, long ruleRevision, DataQualityRule rule) {}

    Optional<Current> current(DataQualityRule rule, long epoch) {
        var cut = open(epoch);
        long id = rule.ruleId();
        var page = require(cut.reader().page(id - 1, id, 1, cut.deadline(), cut.budget()));
        confirm(cut);
        if (page.rows().isEmpty()) return Optional.empty();
        var row = page.rows().get(0);
        if (!rule.equals(MetaQualityRules.row(row.scope(), row.rule()))) return Optional.empty();
        var read = cut.client().find(row.scope(), row.catalogRevision(), rule.ruleName(),
                page.expiresAt(), cut.budget());
        confirm(cut);
        return refreshed(rule, row, read);
    }

    static Optional<Current> refreshed(DataQualityRule rule, QualityScheduleReader.ScheduledRule row,
            QualityRuleAuthorityClient.ReadResult read) {
        if (read instanceof QualityRuleAuthorityClient.Unavailable failure) {
            throw unavailable(failure.reason());
        }
        var page = (QualityRuleAuthorityClient.Page) read;
        if (page.rows().size() != 1 || !row.rule().equals(page.rows().get(0))
                || !rule.equals(MetaQualityRules.row(row.scope(), page.rows().get(0)))) {
            return Optional.empty();
        }
        return Optional.of(new Current(row.scope(), row.catalogRevision(), page.ruleRevision(), rule));
    }

    private static Page require(QualityScheduleReader.Result value) {
        if (value instanceof QualityScheduleReader.Unavailable failure) {
            throw unavailable(failure.reason());
        }
        return (Page) value;
    }

    private static RuntimeException unavailable(Reason reason) {
        if (reason == Reason.PERMISSION_DENIED) {
            return new AccessDeniedException("Quality schedule access denied");
        }
        return new IllegalStateException("Quality schedule unavailable: " + reason);
    }

    private record Cut(CoordinatorMetaRuntime runtime, ScheduledQualityTerm term, CoordinatorProcessFence holder,
                       QualityRuleAuthorityClient client, QualityScheduleReader reader,
                       Instant deadline, MetaCallDeadline budget) {}

    private Cut open(long epoch) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var budget = MetaCallDeadline.start(deadline, BUDGET);
        var selected = term.get().filter(lease -> lease.epoch() == epoch)
                .orElseThrow(() -> new IllegalStateException("Quality maintenance term changed"));
        var host = runtime.get();
        host.requireConfirmedReady(budget);
        var holder = host.currentProcessFence();
        if (!selected.holder().equals(MetaLeadershipLease.maintenanceHolder(holder))) {
            throw new IllegalStateException("Quality maintenance holder changed");
        }
        var client = host.qualityRuleAuthority();
        return new Cut(host, selected, holder, client, client.schedules(holder, epoch), deadline, budget);
    }

    private void confirm(Cut cut) {
        if (runtime.get() != cut.runtime() || !cut.holder().equals(cut.runtime().currentProcessFence())
                || term.get().filter(cut.term()::equals).isEmpty()) {
            throw new IllegalStateException("Quality schedule read lost its maintenance term");
        }
        cut.budget().requireLive();
    }
}
