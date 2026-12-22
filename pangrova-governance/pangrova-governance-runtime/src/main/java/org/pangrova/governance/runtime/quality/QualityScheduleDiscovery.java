package org.pangrova.governance.runtime.quality;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.governance.api.quality.QualityRuleStore;

import java.util.HashSet;
import java.util.Objects;
import java.util.function.LongSupplier;

/** Reconciles one bounded page per existing catalog maintenance tick. */
@Internal
public final class QualityScheduleDiscovery {
    private final QualityRuleStore store;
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
        this.store = Objects.requireNonNull(store, "store");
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
            horizon = Math.max(store.schedulingHorizon(), scheduler.timerHorizon());
            if (horizon == 0) return;
        }

        // Limit the queried interval by both sides. A wide empty DB interval cannot
        // retire more than a single bounded page of existing timers.
        var timers = scheduler.timerKeys(cursor, horizon, pageSize);
        long through = timers.size() == pageSize ? timers.get(timers.size() - 1) : horizon;
        var page = store.schedulingPage(cursor, through, pageSize);
        if (page.lastVisited() <= cursor || page.lastVisited() > through) {
            throw new IllegalStateException("Invalid durable quality scheduling page progress");
        }
        var seen = new HashSet<>(page.observedIds());
        for (long id : timers) {
            if (id > page.lastVisited()) break;
            if (verifiedEpoch.getAsLong() != epoch) return;
            if (!seen.contains(id)) scheduler.cancelRule(id);
        }
        for (var rule : page.rules()) {
            if (verifiedEpoch.getAsLong() != epoch) return;
            scheduler.reconcileDiscoveredRule(rule, epoch);
        }
        if (verifiedEpoch.getAsLong() != epoch) return;
        cursor = page.lastVisited();
        if (cursor == horizon) {
            cursor = 0;
            horizon = 0;
        }
    }
}
