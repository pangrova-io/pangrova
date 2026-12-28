package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityRuleStore.SchedulePage;
import org.pangrova.governance.runtime.quality.CronScheduler;
import org.pangrova.governance.runtime.quality.QualityScheduleDiscovery;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QualityRuleAuthorityClient;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.QualityScheduleReader;
import org.pangrova.metastore.client.QualityScheduleReader.Page;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;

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
            throw new IllegalStateException("Quality rule revision unavailable: " + failure.reason());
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
            throw new IllegalStateException("Quality schedule unavailable: " + failure.reason());
        }
        return (Page) value;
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
        if (!selected.holder().equals(MetaMaintenanceLease.holder(holder))) {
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
