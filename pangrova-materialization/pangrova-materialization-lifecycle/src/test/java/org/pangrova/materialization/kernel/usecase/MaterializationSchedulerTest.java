package org.pangrova.materialization.kernel.usecase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.materialization.kernel.InMemoryMaterializationRepository;
import org.pangrova.materialization.kernel.MaterializationTestFixtures;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.domain.ScheduleLease;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.domain.ScheduleClaim;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.port.AttemptCommandReceipt;
import org.pangrova.materialization.api.port.MaterializationEvent;
import org.pangrova.materialization.api.port.PublishCommand;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.materialization.usecase.MaterializationScheduler;
import org.pangrova.materialization.usecase.enums.ScheduleSettlementStatus;
import org.pangrova.materialization.usecase.ScheduledRefresh;

class MaterializationSchedulerTest {

    private static final Instant NOW = MaterializationTestFixtures.NOW;
    private static final MaterializationId OBJECT = MaterializationTestFixtures.objectId("orders_dt");
    private static final TargetLag LAG = new TargetLag(Duration.ofSeconds(30));

    private MutableClock clock;
    private InMemoryMaterializationRepository repository;
    private RecordingRefresh refresher;
    private MaterializationScheduler scheduler;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(NOW);
        repository = new InMemoryMaterializationRepository(clock);
        repository.putObject(MaterializationTestFixtures.header(OBJECT)
                .publish(org.pangrova.materialization.api.domain.GenerationId.random(), 0, NOW));
        refresher = new RecordingRefresh(repository, clock);
        repository.putDefinition(MaterializationTestFixtures.definition(OBJECT, 1, "SELECT id, name FROM orders"));
        scheduler = schedulerWith(refresher);
    }

    private MaterializationScheduler schedulerWith(ScheduledRefresh refresh) {
        return new MaterializationScheduler(repository, refresh,
                new MaterializationScheduler.Settings("scheduler-a", Duration.ofMinutes(2),
                        Duration.ofSeconds(10), Duration.ofHours(1), 3));
    }

    @Test
    void claimsDueScheduleAndRecordsSuccess() {
        repository.putSchedule(Schedule.scheduled(OBJECT, LAG, NOW.minusSeconds(5)));

        MaterializationScheduler.Run run = scheduler.runOnce().orElseThrow();

        assertThat(run.succeeded()).isTrue();
        assertThat(run.settlementStatus()).isEqualTo(ScheduleSettlementStatus.SETTLED);
        assertThat(run.failure()).isNull();
        assertThat(refresher.calls).hasSize(1);
        assertThat(refresher.calls.get(0).object()).isEqualTo(OBJECT);
        assertThat(refresher.calls.get(0).commandId())
                .isEqualTo(scheduledCommand(NOW.minusSeconds(5)));
        Schedule stored = repository.findSchedule(OBJECT).orElseThrow();
        assertThat(stored.version()).isEqualTo(2);
        assertThat(stored.consecutiveFailures()).isZero();
        assertThat(stored.lease()).isEmpty();
        assertThat(stored.lastSuccessAt()).contains(NOW);
        assertThat(stored.nextDueAt()).contains(NOW.plusSeconds(30));
        assertThat(stored.state()).isEqualTo(ScheduleState.ACTIVE);
    }

    @Test
    void doesNotClaimAScheduleBeforeTheObjectHasAPublishedHead() {
        repository.putObject(MaterializationTestFixtures.header(OBJECT));
        repository.putSchedule(Schedule.scheduled(OBJECT, LAG, NOW.minusSeconds(5)));

        assertThat(scheduler.runOnce()).isEmpty();
        assertThat(refresher.calls).isEmpty();
    }

    @Test
    void skipsWhenNothingIsDue() {
        repository.putSchedule(Schedule.scheduled(OBJECT, LAG, NOW.plusSeconds(60)));

        assertThat(scheduler.runOnce()).isEmpty();
        assertThat(refresher.calls).isEmpty();
        assertThat(repository.findSchedule(OBJECT).orElseThrow().version()).isZero();
    }

    @Test
    void recordsFailureAndSchedulesBoundedBackoff() {
        repository.putSchedule(Schedule.scheduled(OBJECT, LAG, NOW.minusSeconds(5)));
        RuntimeException failure = new IllegalStateException("native execution failed");
        refresher.failure = failure;

        MaterializationScheduler.Run run = scheduler.runOnce().orElseThrow();

        assertThat(run.succeeded()).isFalse();
        assertThat(run.settlementStatus()).isEqualTo(ScheduleSettlementStatus.SETTLED);
        assertThat(run.failure()).isSameAs(failure);
        Schedule stored = repository.findSchedule(OBJECT).orElseThrow();
        assertThat(stored.consecutiveFailures()).isEqualTo(1);
        assertThat(stored.version()).isEqualTo(2);
        assertThat(stored.state()).isEqualTo(ScheduleState.ACTIVE);
        assertThat(stored.lease()).isEmpty();
        assertThat(stored.nextDueAt().orElseThrow())
                .isAfterOrEqualTo(NOW.plusSeconds(9))
                .isBeforeOrEqualTo(NOW.plusSeconds(11));
    }

    @Test
    void concurrentPublicationDefersWithoutCountingAFailure() {
        repository.putSchedule(Schedule.scheduled(OBJECT, LAG, NOW.minusSeconds(5)));
        refresher.failure = MaterializationException.concurrentPublication(
                "another refresh already owns the object");

        MaterializationScheduler.Run run = scheduler.runOnce().orElseThrow();

        assertThat(run.succeeded()).isFalse();
        assertThat(run.deferred()).isTrue();
        assertThat(run.settlementStatus()).isEqualTo(ScheduleSettlementStatus.SETTLED);
        assertThat(run.failure()).isSameAs(refresher.failure);
        Schedule stored = repository.findSchedule(OBJECT).orElseThrow();
        assertThat(stored.consecutiveFailures()).isZero();
        assertThat(stored.lease()).isEmpty();
        assertThat(stored.version()).isEqualTo(2);
        assertThat(stored.nextDueAt()).contains(NOW.plusSeconds(10));
    }

    @Test
    void inactiveOwnerRetainsOnlyItsOriginalClaimAndNeverStartsARefresh() {
        repository.putSchedule(Schedule.scheduled(OBJECT, LAG, NOW.minusSeconds(5)));
        assertThat(scheduler.runOnce(() -> false)).isEmpty();
        assertThat(repository.findSchedule(OBJECT).orElseThrow().lease()).isEmpty();
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        var lost = scheduler.runOnce(() -> checks.incrementAndGet() == 1).orElseThrow();
        assertThat(lost.settlementStatus()).isEqualTo(ScheduleSettlementStatus.OWNER_INACTIVE);
        assertThat(lost.succeeded()).isFalse();
        assertThat(refresher.calls).isEmpty();
        assertThat(repository.findSchedule(OBJECT)).contains(lost.claimed().schedule());
        // The next actual owner uses normal lease expiry and the same durable command identity.
        clock.advance(Duration.ofMinutes(2));
        var next = scheduler.runOnce().orElseThrow();
        assertThat(next.claimed().commandId()).isEqualTo(lost.claimed().commandId());
        assertThat(next.settlementStatus()).isEqualTo(ScheduleSettlementStatus.SETTLED);
        assertThat(refresher.calls).hasSize(1);
    }

    @Test
    void successfulCallbackWithExpiredClaimReportsLossAndReplaysPublication() {
        Instant due = NOW.minusSeconds(5);
        repository.putSchedule(Schedule.scheduled(OBJECT, LAG, due));
        var expiring = schedulerWith(claim -> {
            refresher.refresh(claim);
            clock.advance(Duration.ofMinutes(2));
        });

        var lost = expiring.runOnce().orElseThrow();

        assertThat(lost.succeeded()).isTrue();
        assertThat(lost.deferred()).isFalse();
        assertThat(lost.failure()).isNull();
        assertThat(lost.settlementStatus()).isEqualTo(ScheduleSettlementStatus.CLAIM_LOST);
        assertThat(repository.findSchedule(OBJECT)).contains(lost.claimed().schedule());
        var published = repository.findObject(OBJECT).orElseThrow().publishedGeneration();

        var replay = scheduler.runOnce().orElseThrow();

        assertThat(replay.succeeded()).isTrue();
        assertThat(replay.settlementStatus()).isEqualTo(ScheduleSettlementStatus.SETTLED);
        assertThat(replay.claimed().commandId()).isEqualTo(lost.claimed().commandId());
        assertThat(repository.findObject(OBJECT).orElseThrow().publishedGeneration()).isEqualTo(published);
        var schedule = repository.findSchedule(OBJECT).orElseThrow();
        assertThat(schedule.lastSuccessAt()).contains(NOW);
        assertThat(schedule.nextDueAt()).contains(NOW.plusSeconds(30));
        assertThat(schedule.lease()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void unsuccessfulCallbackWithExpiredClaimDoesNotSettle(boolean deferred) {
        Instant due = NOW.minusSeconds(5);
        repository.putSchedule(Schedule.scheduled(OBJECT, LAG, due));
        RuntimeException failure = deferred
                ? MaterializationException.concurrentPublication("another refresh holds the object")
                : new IllegalStateException("native execution failed");
        var expiring = schedulerWith(claim -> {
            clock.advance(Duration.ofMinutes(2));
            throw failure;
        });

        var run = expiring.runOnce().orElseThrow();

        assertThat(run.succeeded()).isFalse();
        assertThat(run.deferred()).isEqualTo(deferred);
        assertThat(run.failure()).isSameAs(failure);
        assertThat(run.settlementStatus()).isEqualTo(ScheduleSettlementStatus.CLAIM_LOST);
        assertThat(repository.findSchedule(OBJECT)).contains(run.claimed().schedule());
    }

    @Test
    void suspendsScheduleAfterConsecutiveFailureThreshold() {
        repository.putSchedule(new Schedule(OBJECT, Optional.of(LAG),
                Optional.of(NOW.minusSeconds(1)), Optional.empty(), 2, ScheduleState.ACTIVE,
                Optional.empty(), 0));
        refresher.failure = new IllegalStateException("boom");

        scheduler.runOnce();

        Schedule stored = repository.findSchedule(OBJECT).orElseThrow();
        assertThat(stored.consecutiveFailures()).isEqualTo(3);
        assertThat(stored.state()).isEqualTo(ScheduleState.SUSPENDED);
        assertThat(stored.lease()).isEmpty();
        assertThat(stored.version()).isEqualTo(2);
    }

    @Test
    void expiredLeaseAllowsAnotherOwnerToClaim() {
        repository.putSchedule(new Schedule(OBJECT, Optional.of(LAG),
                Optional.of(NOW.minusSeconds(60)), Optional.empty(), 0, ScheduleState.ACTIVE,
                Optional.of(new ScheduleLease("dead-owner", NOW.minusSeconds(30))), 4));

        assertThat(scheduler.runOnce()).isPresent();
        assertThat(refresher.calls).hasSize(1);
        Schedule stored = repository.findSchedule(OBJECT).orElseThrow();
        assertThat(stored.version()).isEqualTo(6);
        assertThat(stored.lastSuccessAt()).contains(NOW);
    }

    @Test
    void reclaimOfTheSameDueWindowReusesTheCommandId() {
        Instant due = NOW.minusSeconds(5);
        repository.putSchedule(Schedule.scheduled(OBJECT, LAG, due));
        refresher.failure = new IllegalStateException("lease owner crashed");
        repository.failNextScheduleUpdate();

        assertThatThrownBy(scheduler::runOnce)
                .isInstanceOf(MaterializationException.class);

        clock.advance(Duration.ofMinutes(5));
        refresher.failure = null;
        refresher.calls.clear();
        scheduler.runOnce();

        assertThat(refresher.calls).hasSize(1);
        assertThat(refresher.calls.get(0).commandId()).isEqualTo(scheduledCommand(due));
    }

    private static CommandId scheduledCommand(Instant due) {
        String seed = OBJECT.canonicalName() + ':' + MaterializationTestFixtures.INCARNATION.value() + ':' + due;
        return new CommandId("sched-" + UUID.nameUUIDFromBytes(
                seed.getBytes(StandardCharsets.UTF_8)));
    }

    private static final class RecordingRefresh implements ScheduledRefresh {

        private final InMemoryMaterializationRepository repository;
        private final Clock clock;
        private final List<ScheduleClaim> calls = new ArrayList<>();
        private RuntimeException failure;

        private RecordingRefresh(InMemoryMaterializationRepository repository, Clock clock) {
            this.repository = repository;
            this.clock = clock;
        }

        @Override
        public void refresh(ScheduleClaim claim) {
            calls.add(claim);
            if (failure != null) {
                throw failure;
            }
            if (repository.findAttemptCommand(claim.object().tenant(), claim.commandId())
                    .flatMap(AttemptCommandReceipt::publication).isPresent()) {
                return;
            }
            var header = repository.findObject(claim.object()).orElseThrow();
            var definition = repository.findDefinition(claim.object(), header.definitionRevision()).orElseThrow();
            var id = AttemptId.random();
            var vector = MaterializationTestFixtures.vector(MaterializationTestFixtures.source("orders"));
            var table = MaterializationTestFixtures.candidate(calls.size());
            var fence = new ExecutionFence(MaterializationTestFixtures.fence().executionAnchor(),
                    MaterializationTestFixtures.fence().controlEpoch(), clock.now().plus(Duration.ofMinutes(10)));
            var attempt = RefreshAttempt.reserve(id, claim.commandId(), header, definition, definition.definer(),
                    new RefreshAttempt.AttemptScope(Optional.empty(), RefreshKind.FULL, vector,
                            TriggerKind.SCHEDULED, fence, table), clock.now());
            var generation = Generation.candidate(GenerationId.random(), header.id(), header.incarnation(),
                    definition.revision(), id, Optional.empty(), table, RefreshKind.FULL, vector, clock.now());
            var capability = new MaterializationWriteCapability(header.id(), header.incarnation(),
                    definition.revision(), id, table, generation.id(), vector.canonicalHash(), definition.definer(),
                    fence.controlEpoch(), clock.now(), fence.leaseExpiresAt());
            repository.reserveAttempt(attempt, generation, List.of(), capability,
                    new AttemptCommandIntent.Refresh(TriggerKind.SCHEDULED, claim.schedule().nextDueAt()), Optional.of(claim),
                    event(attempt, generation, MaterializationEventType.ATTEMPT_RESERVED));
            var evidence = MaterializationTestFixtures.evidence("scheduled-" + id.value());
            repository.recordCommitEvidence(id, evidence, clock.now());
            repository.publish(new PublishCommand(header.id(), generation, attempt, evidence, fence),
                    event(attempt, generation, MaterializationEventType.GENERATION_PUBLISHED));
        }

        private MaterializationEvent event(RefreshAttempt attempt, Generation generation,
                MaterializationEventType type) {
            return new MaterializationEvent(UUID.randomUUID().toString(), type, attempt.object(),
                    Optional.of(attempt.commandId()), Optional.of(attempt.id()), Optional.of(generation.id()),
                    Optional.empty(), attempt.requesting(), attempt.definer(), "scheduled", clock.now());
        }
    }

    private static final class MutableClock implements Clock {

        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        @Override
        public Instant now() {
            return now;
        }

        private void advance(Duration duration) {
            now = now.plus(duration);
        }
    }
}
