package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.runtime.quality.CronScheduler;
import org.pangrova.metastore.client.QualityRuleAuthorityClient;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Create;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Page;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Rule;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Severity;
import org.pangrova.metastore.client.QualityScheduleReader.ScheduledRule;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaQualitySchedulesTest {
    private static final Scope SCOPE = new Scope("tenant", "owner", 5, "lake", "inc", "sales", "orders",
            UUID.fromString("00000000-0000-0000-0000-000000000100"));
    private static final Create DEFINITION = new Create("positive", "id > 0", Severity.WARNING,
            Optional.empty(), Optional.of("0 5 * * *"));
    private static final ScheduledRule OBSERVED = new ScheduledRule(SCOPE, 10L,
            new Rule(19, DEFINITION, Instant.EPOCH));

    @Test
    void onlyAnExactCurrentBindingSuppliesThePublicationRevision() {
        var rule = MetaQualityRules.row(SCOPE, OBSERVED.rule());
        var exact = new Page(30, List.of(OBSERVED.rule()), Optional.empty(), Instant.MAX);
        assertThat(MetaQualitySchedules.refreshed(rule, OBSERVED, exact)).contains(
                new MetaQualitySchedules.Current(SCOPE, 10, 30, rule));
        var replaced = new Page(31, List.of(new Rule(31, DEFINITION, Instant.EPOCH)), Optional.empty(), Instant.MAX);
        assertThat(MetaQualitySchedules.refreshed(rule, OBSERVED, replaced)).isEmpty();
        var missing = new Page(31, List.of(), Optional.empty(), Instant.MAX);
        assertThat(MetaQualitySchedules.refreshed(rule, OBSERVED, missing)).isEmpty();
        var other = new Scope("tenant", "other", 5, "lake", "inc", "sales", "orders", SCOPE.tableUuid());
        assertThat(MetaQualitySchedules.refreshed(MetaQualityRules.row(other, OBSERVED.rule()), OBSERVED, exact))
                .isEmpty();
        var changed = new Scope("tenant", "owner", 5, "lake", "inc", "sales", "orders", UUID.randomUUID());
        assertThat(MetaQualitySchedules.refreshed(MetaQualityRules.row(changed, OBSERVED.rule()), OBSERVED, exact))
                .isEmpty();
        var denied = new QualityRuleAuthorityClient.Unavailable(Reason.PERMISSION_DENIED);
        assertThatThrownBy(() -> MetaQualitySchedules.refreshed(rule, OBSERVED, denied))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("PERMISSION_DENIED");
    }

    @Test
    void noDiscoveryWithoutLeadershipAndNoRefreshForAnOldEpoch() {
        var term = new java.util.concurrent.atomic.AtomicReference<Optional<ScheduledQualityTerm>>(Optional.empty());
        var source = new MetaQualitySchedules(() -> { throw new AssertionError("Unexpected read"); }, term::get);
        try (var cron = CronScheduler.forScheduledHandler((rule, epoch, at) -> {
            throw new AssertionError("Unexpected execution");
        }, () -> false, null)) {
            source.discovery(cron).run();
            term.set(Optional.of(new ScheduledQualityTerm("holder", 8)));
            assertThatThrownBy(() -> source.current(MetaQualityRules.row(SCOPE, OBSERVED.rule()), 7))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("term changed");
        }
    }
}
