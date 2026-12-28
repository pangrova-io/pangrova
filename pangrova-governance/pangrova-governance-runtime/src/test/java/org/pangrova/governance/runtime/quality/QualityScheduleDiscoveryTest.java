package org.pangrova.governance.runtime.quality;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.Severity;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.api.quality.QualityExecutionIdentity;
import org.pangrova.governance.api.quality.QualityRuleStore;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QualityScheduleDiscoveryTest {
    private static final UUID TABLE = UUID.fromString("00000000-0000-0000-0000-000000000100");
    private static final String CRON = "0 0 1 1 *";

    @Test
    void independentTermsPageDiscoverAndCancelOnlyProvenAbsentOrDisabledRules() {
        var store = new Store();
        store.saveRule(rule(10, CRON, true));
        store.saveRule(rule(20, CRON, true));
        store.saveRule(rule(30, CRON, true));
        var firstEpoch = new AtomicLong(1);
        var secondEpoch = new AtomicLong();
        try (var firstTimers = new Timers(); var secondTimers = new Timers()) {
            var first = new QualityScheduleDiscovery(store, firstTimers, firstEpoch::get, 2);
            var second = new QualityScheduleDiscovery(store, secondTimers, secondEpoch::get, 2);
            second.tick();
            assertThat(secondTimers.timerHorizon()).isZero();

            first.tick();
            assertThat(firstTimers.timerKeys(0, 99, 4)).containsExactly(10L, 20L);
            first.tick();
            assertThat(firstTimers.timerKeys(0, 99, 4)).containsExactly(10L, 20L, 30L);
            assertThat(firstTimers.arms).isEqualTo(3);

            store.filtered = 30;
            store.rows.remove(10L);
            store.saveRule(rule(20, CRON, false));
            store.saveRule(rule(25, CRON, true));
            first.tick();
            assertThat(firstTimers.timerKeys(0, 99, 4)).containsExactly(30L);
            first.tick();
            assertThat(firstTimers.timerKeys(0, 99, 4)).containsExactly(25L, 30L);
            assertThat(firstTimers.arms).isEqualTo(4);

            store.filtered = 0;
            first.tick();
            first.tick();
            assertThat(firstTimers.arms).isEqualTo(4);
            store.saveRule(rule(30, "30 0 1 1 *", true));
            first.tick();
            first.tick();
            assertThat(firstTimers.arms).isEqualTo(5);

            firstEpoch.set(0);
            secondEpoch.set(2);
            second.tick();
            assertThat(secondTimers.timerKeys(0, 99, 4)).containsExactly(25L);
            second.tick();
            second.tick();
            assertThat(secondTimers.timerKeys(0, 99, 4)).containsExactly(25L, 30L);
            assertThat(secondTimers.arms).isEqualTo(2);
            first.tick();
            assertThat(firstTimers.arms).isEqualTo(5);
        }
    }

    @Test
    void failedPageAndLossWhileReadingDoNotChangeTimersOrAdvanceAgainstTheNewTerm() {
        var store = new Store();
        store.saveRule(rule(10, CRON, true));
        store.saveRule(rule(20, CRON, true));
        var epoch = new AtomicLong(1);
        try (var timers = new Timers()) {
            var discovery = new QualityScheduleDiscovery(store, timers, epoch::get, 1);
            discovery.tick();
            assertThat(timers.timerKeys(0, 99, 4)).containsExactly(10L);
            store.beforeRead = () -> { throw new IllegalStateException("temporary database failure"); };
            assertThatThrownBy(discovery::tick).isInstanceOf(IllegalStateException.class);
            assertThat(timers.arms).isEqualTo(1);
            store.beforeRead = () -> epoch.set(0);
            discovery.tick();
            assertThat(timers.timerKeys(0, 99, 4)).containsExactly(10L);

            store.beforeRead = () -> {};
            epoch.set(2);
            discovery.tick();
            assertThat(timers.arms).isEqualTo(2); // same old binding must receive the NEW term.
            discovery.tick();
            assertThat(timers.timerKeys(0, 99, 4)).containsExactly(10L, 20L);
        }
    }

    @Test
    void invalidHistoricalCronDoesNotBlockTheNextPage() {
        var store = new Store();
        store.saveRule(rule(10, "not-a-cron", true));
        store.saveRule(rule(20, CRON, true));
        store.saveRule(rule(30, CRON, true));
        try (var timers = new Timers()) {
            var discovery = new QualityScheduleDiscovery(store, timers, () -> 1L, 2);
            discovery.tick();
            assertThat(timers.timerKeys(0, 99, 4)).containsExactly(20L);
            discovery.tick();
            assertThat(timers.timerKeys(0, 99, 4)).containsExactly(20L, 30L);
        }
    }

    private static DataQualityRule rule(long id, String cron, boolean active) {
        return new DataQualityRule(id, "rule-" + id, "lake", "raw", "events", "id > 0", Severity.WARNING,
                null, active, cron, Instant.EPOCH, Instant.EPOCH,
                new QualityExecutionIdentity("owner", "tenant"), TABLE);
    }

    private static final class Timers extends CronScheduler {
        private int arms;

        Timers() {
            super((rule, epoch, scheduledAt) -> { throw new AssertionError("Paging must never execute a rule"); },
                    () -> true, null, true);
        }

        @Override Occurrence nextOccurrence(String expression, Instant previous) {
            if ("not-a-cron".equals(expression)) return super.nextOccurrence(expression, previous);
            arms++;
            return new Occurrence(Instant.EPOCH, 60_000);
        }
    }

    private static final class Store implements QualityRuleStore {
        private final TreeMap<Long, DataQualityRule> rows = new TreeMap<>();
        private long filtered;
        private Runnable beforeRead = () -> {};

        @Override public void saveRule(DataQualityRule rule) { rows.put(rule.ruleId(), rule); }
        @Override public void createRule(DataQualityRule rule) { saveRule(rule); }
        @Override public boolean deleteRule(DataQualityRule rule) { return rows.remove(rule.ruleId(), rule); }
        @Override public Optional<DataQualityRule> getRule(long id) { return Optional.ofNullable(rows.get(id)); }
        @Override public List<DataQualityRule> getRulesForTable(String catalog, String schema, String table) {
            throw new AssertionError("Discovery must use the bounded API");
        }
        @Override public List<DataQualityRule> getAllEnabledRules() {
            throw new AssertionError("Discovery must not hydrate all rules");
        }
        @Override public void saveResult(QualityCheckResult result) {
            throw new AssertionError("Discovery must never write results");
        }
        @Override public long schedulingHorizon() { return rows.isEmpty() ? 0L : rows.lastKey(); }
        @Override public SchedulePage schedulingPage(long after, long through, int limit) {
            beforeRead.run();
            var ids = rows.subMap(after, false, through, true).navigableKeySet().stream().limit(limit).toList();
            long visited = ids.size() == limit ? ids.get(ids.size() - 1) : through;
            return new SchedulePage(visited, ids, ids.stream().filter(id -> id != filtered).map(rows::get).toList());
        }
    }
}
