package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.governance.api.quality.QualityCheckResult;
import org.pangrova.governance.runtime.quality.CronScheduler;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Create;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Rule;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Severity;
import org.pangrova.metastore.client.QualityScheduleAudit.Report;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaQualityScheduleAuditTest {
    private static final Scope SCOPE = new Scope("tenant", "owner", 5, "lake", "inc", "sales", "orders",
            UUID.fromString("00000000-0000-0000-0000-000000000100"));
    private static final Create DEFINITION = new Create("positive", "id > 0", Severity.WARNING,
            Optional.empty(), Optional.of("0 5 * * *"));
    private static final Instant AT = Instant.ofEpochSecond(60);

    @Test
    void originalTimerBindingSurvivesEachInterruptionAndNoMeasurementIsReclassified() {
        var rule = MetaQualityRules.row(SCOPE, new Rule(19, DEFINITION, Instant.EPOCH));
        var reports = new ArrayList<Report>();
        MetaQualitySchedules.Interruption audit = (selected, epoch, occurrence, report) -> {
            assertThat(selected).isSameAs(rule);
            assertThat(epoch).isEqualTo(7);
            assertThat(occurrence).isEqualTo(AT);
            reports.add(report);
        };
        var skipped = MetaQualitySchedules.audited((r, e, at) -> Optional.empty(), audit);
        assertThat(skipped.run(rule, 7, AT)).isEmpty();
        var rejected = new SecurityException("revoked");
        var denied = MetaQualitySchedules.audited((r, e, at) -> { throw rejected; }, audit);
        assertThatThrownBy(() -> denied.run(rule, 7, AT)).isSameAs(rejected);
        var pending = new CronScheduler.UnconfirmedException("unknown", null);
        var interrupted = MetaQualitySchedules.audited((r, e, at) -> { throw pending; }, audit);
        assertThatThrownBy(() -> interrupted.run(rule, 7, AT)).isSameAs(pending);
        for (boolean passed : new boolean[] {true, false}) {
            var measured = new QualityCheckResult(20, 19, rule.ruleName(), rule.tableName(), rule.severity(),
                    AT, passed, 5, passed ? 0 : 2, 1, null, rule.tableId());
            var completed = MetaQualitySchedules.audited((r, e, at) -> Optional.of(measured), audit);
            assertThat(completed.run(rule, 7, AT)).contains(measured);
        }
        assertThat(reports).containsExactly(Report.SKIPPED, Report.REJECTED, Report.UNCONFIRMED);
    }

    @Test
    void domainFailuresKeepTheirCauseAndDoNotTriggerASecondAttempt() {
        var rule = MetaQualityRules.row(SCOPE, new Rule(19, DEFINITION, Instant.EPOCH));
        var unavailable = new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR, "result unavailable");
        var reports = new ArrayList<Report>();
        var handler = MetaQualitySchedules.audited((r, e, at) -> {
            throw unavailable;
        }, (r, e, at, report) -> reports.add(report));
        assertThatThrownBy(() -> handler.run(rule, 7, AT))
                .isInstanceOf(CronScheduler.UnconfirmedException.class).hasCause(unavailable);
        assertThat(reports).containsExactly(Report.UNCONFIRMED);
    }

    @Test
    void failedObservationNeverExecutesTheHandlerAgainAndKeepsTheOriginalError() {
        var rule = MetaQualityRules.row(SCOPE, new Rule(19, DEFINITION, Instant.EPOCH));
        var calls = new AtomicInteger();
        var rejected = new AuthorizationDeniedException("revoked");
        var failed = new AuthorizationDeniedException("lost audit authority");
        var handler = MetaQualitySchedules.audited((r, e, at) -> {
            calls.incrementAndGet();
            throw rejected;
        }, (r, e, at, report) -> { throw failed; });
        assertThatThrownBy(() -> handler.run(rule, 7, AT))
                .isInstanceOf(CronScheduler.UnconfirmedException.class).hasCause(rejected);
        assertThat(rejected.getSuppressed()).containsExactly(failed);
        assertThat(calls.get()).isOne();
    }
}
