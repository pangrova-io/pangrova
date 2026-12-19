package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.enums.SchedulePauseAction;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.iceberg.IcebergMaterializationSourceProvider;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.ScheduleClaim;
import org.pangrova.materialization.api.domain.ScheduleSettlement;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.PublishCommand;
import org.pangrova.materialization.api.port.SchedulingPauseCommand;
import org.pangrova.materialization.usecase.MaterializationScheduler;
import org.pangrova.materialization.usecase.enums.ScheduleSettlementStatus;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Real database leases and official SDK publication, with the original claim preserved to reservation. */
final class ScheduleClaimFixture {

    private ScheduleClaimFixture() { }

    static void verify(AffectedKeyInsertReadFenceIntegrationTest.Fixture previous,
            JdbcMaterializationRepository repo, IcebergMaterializationSourceProvider provider,
            DefinitionRevision definition, Generation published, PhysicalTableRef destination,
            long epoch, DynamicRbacAccessControl access, boolean recover) throws Exception {
        var header = repo.findObject(published.object()).orElseThrow();
        var schedule = repo.findSchedule(header.id()).orElseThrow();
        repo.updateSchedule(schedule.defer(Instant.now().minusSeconds(1)), schedule.version());
        var expired = repo.claimDueSchedule("brief-owner", Duration.ofMillis(10)).orElseThrow();
        awaitExpiry(previous, expired);
        var execution = new Execution(previous, repo, provider, definition, destination, epoch, access, recover);
        assertRejected(execution, header, expired);
        assertThat(repo.settleScheduleClaim(expired, new ScheduleSettlement.Success())).isFalse();

        var old = repo.claimDueSchedule("former-owner", Duration.ofMinutes(1)).orElseThrow();
        assertThat(old.commandId()).isEqualTo(expired.commandId());
        repo.controlSchedule(AtomicPauseFixture.command(header, SchedulePauseAction.SUSPEND));
        var paused = repo.findObject(header.id()).orElseThrow();
        repo.controlSchedule(AtomicPauseFixture.command(paused, SchedulePauseAction.RESUME));
        var current = repo.findObject(header.id()).orElseThrow();
        var claim = new JdbcMaterializationRepository(previous.db())
                .claimDueSchedule("current-owner", recover ? Duration.ofSeconds(12) : Duration.ofMinutes(10)).orElseThrow();
        assertThat(claim.objectRevision()).isEqualTo(current.revision());
        assertThat(claim.incarnation()).isEqualTo(current.incarnation());
        assertThat(claim.schedule()).isEqualTo(repo.findSchedule(current.id()).orElseThrow());
        assertThat(claim.commandId()).isNotEqualTo(old.commandId());
        assertRejected(execution, header, old);
        assertThat(repo.findActiveAttempt(header.id())).isEmpty();
        var before = repo.findStatus(header.id()).orElseThrow();
        assertThatThrownBy(() -> repo.settleScheduleClaim(claim, new ScheduleSettlement.Success()))
                .isInstanceOfSatisfying(MaterializationException.class, failure -> assertThat(failure.getErrorCode())
                        .isEqualTo(PangrovaErrorCode.MATERIALIZATION_EVIDENCE_MISMATCH));
        assertThat(repo.findStatus(header.id())).contains(before);
        assertThat(repo.settleScheduleClaim(old, new ScheduleSettlement.Failure(Duration.ofSeconds(1), 1))).isFalse();
        assertThat(repo.findStatus(header.id())).contains(before);

        var next = publish(execution, current, claim);
        var afterPublication = repo.findStatus(header.id()).orElseThrow();
        assertThat(afterPublication.object().revision()).isGreaterThan(claim.objectRevision());
        assertThat(afterPublication.published().orElseThrow().generation()).isEqualTo(next.id());
        var originalReceipt = repo.findAttemptCommand(header.id().tenant(), claim.commandId()).orElseThrow();
        assertThat(originalReceipt.publication()).get().satisfies(result -> {
            assertThat(result.generation()).isEqualTo(next.id());
            assertThat(result.attempt()).isEqualTo(next.producingAttempt());
        });
        ScheduleClaim completing = claim;
        if (recover) {
            awaitExpiry(previous, claim);
            assertThat(repo.settleScheduleClaim(claim, new ScheduleSettlement.Success())).isFalse();
            completing = repo.claimDueSchedule("recovery-reclaimer", Duration.ofMinutes(1)).orElseThrow();
            assertThat(completing.commandId()).isEqualTo(claim.commandId());
            assertThat(completing.objectRevision()).isGreaterThan(claim.objectRevision());
            assertThat(repo.findAttemptCommand(header.id().tenant(), completing.commandId())).contains(originalReceipt);
        }
        assertThat(repo.settleScheduleClaim(completing, new ScheduleSettlement.Success())).isTrue();
        var settled = repo.findStatus(header.id()).orElseThrow();
        assertThat(settled.schedule().version()).isEqualTo(completing.schedule().version() + 1);
        assertThat(settled.schedule().lastSuccessAt()).isEqualTo(next.publishedAt());
        assertThat(settled.schedule().lease()).isEmpty();
        assertThat(settled.object().state()).isEqualTo(ObjectState.ACTIVE);
        assertThat(repo.settleScheduleClaim(claim, new ScheduleSettlement.Success())).isFalse();
        assertThat(repo.findStatus(header.id())).contains(settled);

        repo.updateSchedule(settled.schedule().defer(Instant.now().minusSeconds(1)), settled.schedule().version());
        var failed = repo.claimDueSchedule("failed-owner", Duration.ofMinutes(1)).orElseThrow();
        assertThat(repo.settleScheduleClaim(failed, new ScheduleSettlement.Failure(Duration.ofSeconds(1), 1))).isTrue();
        var automatic = repo.findStatus(header.id()).orElseThrow();
        assertThat(automatic.object().state()).isEqualTo(ObjectState.ACTIVE);
        assertThat(automatic.schedule().state()).isEqualTo(ScheduleState.SUSPENDED);
        assertThat(automatic.schedule().version()).isEqualTo(failed.schedule().version() + 1);
        assertThat(automatic.schedule().lease()).isEmpty();
    }

    static void verifyPublishedCallbackFailure(AffectedKeyInsertReadFenceIntegrationTest.Fixture previous,
            JdbcMaterializationRepository repo, IcebergMaterializationSourceProvider provider,
            DefinitionRevision definition, Generation published, PhysicalTableRef destination,
            long epoch, DynamicRbacAccessControl access) throws Exception {
        var header = repo.findObject(published.object()).orElseThrow();
        var schedule = repo.findSchedule(header.id()).orElseThrow();
        repo.updateSchedule(schedule.defer(Instant.now().minusSeconds(1)), schedule.version());
        var execution = new Execution(previous, repo, provider, definition, destination, epoch, access, false);
        var publishedByCallback = new AtomicReference<Generation>();
        var lostAcknowledgement = new IllegalStateException("callback failed after durable publication");
        var scheduler = new MaterializationScheduler(repo, claim -> {
            try {
                var current = repo.findObject(claim.object()).orElseThrow();
                publishedByCallback.set(execution.run(current, claim, true));
            } catch (Exception failure) {
                throw new IllegalStateException("fixture could not publish its actual SDK generation", failure);
            }
            throw lostAcknowledgement;
        }, new MaterializationScheduler.Settings("callback-owner", Duration.ofMinutes(5),
                Duration.ofSeconds(1), Duration.ofMinutes(1), 1));
        var run = scheduler.runOnce().orElseThrow();
        var actual = publishedByCallback.get();
        assertThat(actual).isNotNull();
        assertThat(actual.id()).isNotEqualTo(published.id());
        var receipt = repo.findAttemptCommand(header.id().tenant(), run.claimed().commandId()).orElseThrow();
        assertThat(receipt.publication()).get().satisfies(result -> {
            assertThat(result.generation()).isEqualTo(actual.id());
            assertThat(result.attempt()).isEqualTo(actual.producingAttempt());
        });
        assertThat(run.succeeded()).isTrue();
        assertThat(run.deferred()).isFalse();
        assertThat(run.failure()).isSameAs(lostAcknowledgement);
        assertThat(run.settlementStatus()).isEqualTo(ScheduleSettlementStatus.SETTLED);
        var settled = repo.findStatus(header.id()).orElseThrow();
        assertThat(settled.published().orElseThrow().generation()).isEqualTo(actual.id());
        assertThat(settled.schedule().lastSuccessAt()).isEqualTo(actual.publishedAt());
        assertThat(settled.schedule().consecutiveFailures()).isZero();
        assertThat(settled.schedule().state()).isEqualTo(ScheduleState.ACTIVE);
        assertThat(settled.schedule().lease()).isEmpty();
    }

    private static void awaitExpiry(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, ScheduleClaim claim) {
        await().atMost(Duration.ofSeconds(20)).until(() -> {
            try (var connection = fixture.db().getConnection();
                    var statement = connection.prepareStatement("SELECT clock_timestamp() >= ?")) {
                statement.setObject(1, java.time.OffsetDateTime.ofInstant(
                        claim.schedule().lease().orElseThrow().expiresAt(), java.time.ZoneOffset.UTC));
                try (var result = statement.executeQuery()) {
                    return result.next() && result.getBoolean(1);
                }
            }
        });
    }

    private static void assertRejected(Execution execution, MaterializationObject reservedHead, ScheduleClaim claim) {
        assertThatThrownBy(() -> execution.run(reservedHead, claim, false))
                .isInstanceOfSatisfying(MaterializationException.class, failure -> assertThat(failure.getErrorCode())
                        .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CONCURRENT_PUBLICATION));
    }

    private static Generation publish(Execution execution, MaterializationObject header, ScheduleClaim claim)
            throws Exception {
        return execution.run(header, claim, true);
    }

    private record Execution(AffectedKeyInsertReadFenceIntegrationTest.Fixture previous,
            JdbcMaterializationRepository repository, IcebergMaterializationSourceProvider provider,
            DefinitionRevision definition, PhysicalTableRef destination, long epoch, DynamicRbacAccessControl access,
            boolean recover) {

        Generation run(MaterializationObject header, ScheduleClaim claim, boolean publish) throws Exception {
            var lifetime = new TestConnectorQuery("scheduled-claim-" + UUID.randomUUID(), definition.definer().name(),
                    header.id().tenant().value(), previous.actor().sessionProperties());
            previous.metadata().beginQuery(lifetime.metadataSession());
            try {
                var actor = new QuerySession(lifetime.authority().queryId(), previous.actor().sessionProperties(),
                        previous.actor().userIdentity(), previous.actor().tenantId(), Optional.empty(),
                        previous.actor().traceContext(),
                        new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                        java.util.Map.of(), false, java.util.OptionalLong.empty(),
                        java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(lifetime.authority())
                        .withInternalMaterializationExecution();
                var fixture = new AffectedKeyInsertReadFenceIntegrationTest.Fixture(previous.db(), previous.sdk(),
                        previous.registry(), previous.metadata(), actor);
                var committed = PausedReplacementFixture.commit(fixture, repository, provider, header, definition,
                        destination, epoch, access, claim.commandId(), Optional.of(claim));
                if (!publish) {
                    throw new AssertionError("stale scheduler should never reserve or execute a candidate");
                }
                var attempt = repository.findAttempt(committed.reserved().attempt().id()).orElseThrow();
                assertThat(attempt.trigger()).isEqualTo(TriggerKind.SCHEDULED);
                assertThat(attempt.baseObjectRevision()).isEqualTo(claim.objectRevision());
                var generation = repository.findGeneration(committed.reserved().generation().id()).orElseThrow();
                var command = new PublishCommand(header.id(), generation, attempt, committed.evidence(), attempt.fence());
                if (recover) {
                    PausedReplacementFixture.reconcile(fixture, repository, committed.reserved(), epoch, true);
                }
                var result = repository.publish(command,
                        AffectedKeyInsertReadFenceIntegrationTest.event(MaterializationEventType.GENERATION_PUBLISHED,
                                header.id()));
                assertThat(result.newlyPublished()).isEqualTo(!recover);
                return result.generation();
            } finally {
                var anchors = new JdbcExecutionAnchorStore(previous.db());
                anchors.current(lifetime.authority().queryId()).ifPresent(anchors::yield);
                lifetime.seal();
                previous.metadata().cleanupQuery(lifetime.authority());
                lifetime.retire();
            }
        }
    }
}
