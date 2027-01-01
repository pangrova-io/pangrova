package org.pangrova.governance.runtime.quality;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.governance.api.quality.QualityRuleStore;

import java.util.HashSet;
import java.util.Objects;
import java.util.function.LongSupplier;

/** Reconciles one bounded page per existing catalog maintenance tick. */
@Internal
public final class QualityScheduleDiscovery {
    /** A read-only scan under the same verified term that owns the timers. */
    public interface Source {
        long horizon(long epoch);

        QualityRuleStore.SchedulePage page(long epoch, long after, long through, int limit);
    }

    private final Source source;
    private final CronScheduler scheduler;
    private final LongSupplier verifiedEpoch;
    private final int pageSize;
    private long term;
    private long cursor;
    private long horizon;

    public QualityScheduleDiscovery(QualityRuleStore store, CronScheduler scheduler, LongSupplier verifiedEpoch) {
        this(store, scheduler, verifiedEpoch, QualityRuleStore.MAX_SCHEDULE_PAGE);
    }

    QualityScheduleDiscovery(QualityRuleStore store, CronScheduler scheduler,
            LongSupplier verifiedEpoch, int pageSize) {
        this(new Source() {
            @Override public long horizon(long epoch) {
                return store.schedulingHorizon();
            }

            @Override public QualityRuleStore.SchedulePage page(long epoch, long after, long through, int limit) {
                return store.schedulingPage(after, through, limit);
            }
        }, scheduler, verifiedEpoch, pageSize);
        Objects.requireNonNull(store, "store");
    }

    /** Use the selected authority's own page bound and the scheduler's current elected epoch. */
    public QualityScheduleDiscovery(Source source, CronScheduler scheduler, LongSupplier verifiedEpoch, int pageSize) {
        this.source = Objects.requireNonNull(source, "source");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.verifiedEpoch = Objects.requireNonNull(verifiedEpoch, "verifiedEpoch");
        if (!scheduler.usesDiscovery() || pageSize <= 0 || pageSize > QualityRuleStore.MAX_SCHEDULE_PAGE) {
            throw new IllegalArgumentException("Invalid quality scheduling discovery");
        }
        this.pageSize = pageSize;
    }

    /** No bootstrap/module monitor is acquired from the catalog scheduler's executor. */
    public synchronized void tick() {
        long epoch = verifiedEpoch.getAsLong();
        if (term != epoch) {
            term = epoch;
            cursor = 0;
            horizon = 0;
        }
        if (epoch <= 0) return;
        if (horizon == 0) {
            horizon = Math.max(source.horizon(epoch), scheduler.timerHorizon());
            if (horizon == 0) return;
        }

        // Limit the queried interval by both sides. A wide empty DB interval cannot
        // retire more than a single bounded page of existing timers.
        var timers = scheduler.timerKeys(cursor, horizon, pageSize);
        long through = timers.size() == pageSize ? timers.get(timers.size() - 1) : horizon;
        var page = source.page(epoch, cursor, through, pageSize);
        if (page.lastVisited() <= cursor || page.lastVisited() > through) {
            throw new IllegalStateException("Invalid durable quality scheduling page progress");
        }
        if (!reconcile(epoch, timers, page)) return;
        cursor = page.lastVisited();
        if (cursor == horizon) {
            cursor = 0;
            horizon = 0;
        }
    }

    private boolean reconcile(long epoch, java.util.List<Long> timers, QualityRuleStore.SchedulePage page) {
        var seen = new HashSet<>(page.observedIds());
        for (long id : timers) {
            if (id > page.lastVisited()) break;
            if (verifiedEpoch.getAsLong() != epoch) return false;
            if (!seen.contains(id)) scheduler.cancelRule(id);
        }
        for (var rule : page.rules()) {
            if (verifiedEpoch.getAsLong() != epoch) return false;
            scheduler.reconcileDiscoveredRule(rule, epoch);
        }
        return verifiedEpoch.getAsLong() == epoch;
    }
}
