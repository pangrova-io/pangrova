package org.pangrova.materialization.kernel.usecase;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.materialization.kernel.InMemoryMaterializationRepository;
import org.pangrova.materialization.kernel.MaterializationTestFixtures;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.materialization.api.port.CommitRecovery;
import org.pangrova.materialization.api.port.FenceValidator;
import org.pangrova.materialization.api.port.LeaseService;
import org.pangrova.materialization.api.port.PublicationVerification;
import org.pangrova.materialization.api.port.PublicationVerifier;
import org.pangrova.materialization.usecase.DistributedRecoveryReport;
import org.pangrova.materialization.usecase.MaterializationRecoveryScheduler;

/**
 * Tests for {@link MaterializationRecoveryScheduler}.
 *
 * <p>Verifies the distributed recovery pass detects dead-worker attempts and
 * delegates reconciliation correctly.</p>
 */
class MaterializationRecoverySchedulerTest {

    private static final Instant NOW = MaterializationTestFixtures.NOW;
    private static final Instant RECOVERY_NOW = NOW.plus(Duration.ofMinutes(30));
    private static final Instant TRANSITION_AT = NOW.plus(Duration.ofMinutes(5));
    private static final Duration GRACE = Duration.ofMinutes(5);

    private MutableClock clock;
    private InMemoryMaterializationRepository repository;
    private ScriptedRecovery recovery;
    private RecordingVerifier verifier;
    private RecoveryFence fence;
    private MaterializationRecoveryScheduler scheduler;
    private MaterializationObject object;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(RECOVERY_NOW);
        repository = new InMemoryMaterializationRepository(clock);
        recovery = new ScriptedRecovery();
        verifier = new RecordingVerifier();
        fence = new RecoveryFence(clock);
        scheduler = new MaterializationRecoveryScheduler(
                repository, recovery, verifier, fence, fence, clock,
                Duration.ofMinutes(30), GRACE);
        object = MaterializationTestFixtures.creating(
                MaterializationKind.DYNAMIC_TABLE, RefreshMode.FULL);
        repository.putObject(object);
    }

    @Test
    void detectsDeadWorkerAttemptsDuringRecovery() {
        RefreshAttempt building = MaterializationTestFixtures.attempt(
                object.id(), MaterializationTestFixtures.ATTEMPT_ID, candidateTable(),
                RefreshKind.FULL, MaterializationTestFixtures.vector(
                        MaterializationTestFixtures.source("orders")), Optional.empty())
                .markBuilding(TRANSITION_AT);
        Generation candidate = MaterializationTestFixtures.candidateGeneration(
                object.id(), MaterializationTestFixtures.GENERATION_ID,
                MaterializationTestFixtures.ATTEMPT_ID, candidateTable(),
                RefreshKind.FULL, MaterializationTestFixtures.vector(
                        MaterializationTestFixtures.source("orders")), Optional.empty());
        repository.putAttempt(building);
        repository.putGeneration(candidate);
        recovery.outcome = new CommitRecovery.Uncommitted("worker crashed");

        DistributedRecoveryReport report = scheduler.runRecoveryPass();

        assertThat(report.deadWorkerAttempts()).isEqualTo(1);
        assertThat(report.reconcileReport().examined()).isEqualTo(1);
        assertThat(report.observedAt()).isEqualTo(RECOVERY_NOW);
        assertThat(repository.reconciliationScans()).isEqualTo(1);
        assertThat(report.hasActivity()).isTrue();
    }

    @Test
    void liveBuildingAttemptDoesNotEnterRecoveryPass() {
        RefreshAttempt building = MaterializationTestFixtures.attempt(
                object.id(), MaterializationTestFixtures.ATTEMPT_ID, candidateTable(),
                RefreshKind.FULL, MaterializationTestFixtures.vector(
                        MaterializationTestFixtures.source("orders")), Optional.empty())
                .markBuilding(TRANSITION_AT);
        repository.putAttempt(building);
        repository.putLiveAnchor(building.fence().executionAnchor());

        DistributedRecoveryReport report = scheduler.runRecoveryPass();

        assertThat(report.deadWorkerAttempts()).isZero();
        assertThat(report.hasActivity()).isFalse();
        assertThat(repository.findAttempt(building.id())).contains(building);
        assertThat(repository.reconciliationScans()).isEqualTo(1);
    }

    @Test
    void recentlyQuarantinedLiveAnchorStillHonorsGrace() {
        RefreshAttempt quarantined = MaterializationTestFixtures.attempt(
                object.id(), MaterializationTestFixtures.ATTEMPT_ID, candidateTable(),
                RefreshKind.FULL, MaterializationTestFixtures.vector(
                        MaterializationTestFixtures.source("orders")), Optional.empty())
                .markBuilding(TRANSITION_AT)
                .quarantine("ambiguous", RECOVERY_NOW.minus(Duration.ofMinutes(3)));
        repository.putAttempt(quarantined);
        repository.putLiveAnchor(quarantined.fence().executionAnchor());

        DistributedRecoveryReport report = scheduler.runRecoveryPass();

        assertThat(report.hasActivity()).isFalse();
        assertThat(repository.findAttempt(quarantined.id())).contains(quarantined);
        assertThat(repository.reconciliationScans()).isEqualTo(1);
    }

    @Test
    void failedCandidatesCannotHoldLaterBoundedPagesHostage() {
        for (int i = 1; i <= 65; i++) {
            var id = new org.pangrova.materialization.api.domain.AttemptId(new java.util.UUID(0, i));
            repository.putAttempt(MaterializationTestFixtures.attempt(object.id(), id, candidateTable(),
                    RefreshKind.FULL, MaterializationTestFixtures.vector(MaterializationTestFixtures.source("orders")),
                    Optional.empty()).markBuilding(TRANSITION_AT));
        }
        // Missing generation records are ordinary recovery errors, not proof of abandonment.
        var first = scheduler.runRecoveryPass().reconcileReport();
        assertThat(first.examined()).isEqualTo(64);
        assertThat(first.failed()).isEqualTo(64);
        assertThat(first.scanVisited()).isEqualTo(64);
        assertThat(first.scanExhausted()).isFalse();
        assertThat(first.cursorAdvanced()).isTrue();
        var last = scheduler.runRecoveryPass().reconcileReport();
        assertThat(last.examined()).isOne();
        assertThat(last.failed()).isOne();
        assertThat(last.scanExhausted()).isTrue();
        assertThat(scheduler.runRecoveryPass().reconcileReport().examined()).isEqualTo(64);
    }

    @Test
    void reportsNoActivityWhenNothingNeedsRecovery() {
        DistributedRecoveryReport report = scheduler.runRecoveryPass();

        assertThat(report.hasActivity()).isFalse();
        assertThat(report.totalResolved()).isZero();
        assertThat(report.deadWorkerAttempts()).isZero();
    }

    @Test
    void recoversCommittedAttemptThroughScheduler() {
        RefreshAttempt committed = MaterializationTestFixtures.attempt(
                object.id(), MaterializationTestFixtures.ATTEMPT_ID, candidateTable(),
                RefreshKind.FULL, MaterializationTestFixtures.vector(
                        MaterializationTestFixtures.source("orders")), Optional.empty())
                .markBuilding(TRANSITION_AT)
                .markCommitted(MaterializationTestFixtures.evidence("c-1"), TRANSITION_AT);
        Generation committedGen = MaterializationTestFixtures.candidateGeneration(
                object.id(), MaterializationTestFixtures.GENERATION_ID,
                MaterializationTestFixtures.ATTEMPT_ID, candidateTable(),
                RefreshKind.FULL, MaterializationTestFixtures.vector(
                        MaterializationTestFixtures.source("orders")), Optional.empty())
                .commit(MaterializationTestFixtures.evidence("c-1"), TRANSITION_AT);
        repository.putAttempt(committed);
        repository.putGeneration(committedGen);

        DistributedRecoveryReport report = scheduler.runRecoveryPass();

        assertThat(report.reconcileReport().adopted()).isEqualTo(1);
        assertThat(report.totalResolved()).isEqualTo(1);
        assertThat(report.hasUnresolved()).isFalse();
    }

    @Test
    void quarantinedAttemptRemainsUnresolved() {
        RefreshAttempt quarantined = MaterializationTestFixtures.attempt(
                object.id(), MaterializationTestFixtures.ATTEMPT_ID, candidateTable(),
                RefreshKind.FULL, MaterializationTestFixtures.vector(
                        MaterializationTestFixtures.source("orders")), Optional.empty())
                .markBuilding(TRANSITION_AT)
                .quarantine("ambiguous", TRANSITION_AT);
        Generation quarantinedGen = MaterializationTestFixtures.candidateGeneration(
                object.id(), MaterializationTestFixtures.GENERATION_ID,
                MaterializationTestFixtures.ATTEMPT_ID, candidateTable(),
                RefreshKind.FULL, MaterializationTestFixtures.vector(
                        MaterializationTestFixtures.source("orders")), Optional.empty())
                .quarantine();
        repository.putAttempt(quarantined);
        repository.putGeneration(quarantinedGen);
        repository.putLiveAnchor(quarantined.fence().executionAnchor());
        recovery.outcome = new CommitRecovery.Unknown("connector unavailable");

        DistributedRecoveryReport report = scheduler.runRecoveryPass();

        assertThat(report.hasUnresolved()).isTrue();
        assertThat(report.reconcileReport().quarantined()).isEqualTo(1);
    }

    private static PhysicalTableRef candidateTable() {
        return MaterializationTestFixtures.candidate(0);
    }

    private static final class ScriptedRecovery implements CommitRecovery {
        private CommitRecovery.Outcome outcome;
        private RuntimeException failure;

        @Override
        public Outcome recover(RefreshAttempt attempt) {
            if (failure != null) {
                throw failure;
            }
            if (outcome == null) {
                throw new IllegalStateException("no scripted recovery outcome");
            }
            return outcome;
        }
    }

    private static final class RecordingVerifier implements PublicationVerifier {
        private final List<PublicationVerification> verified = new ArrayList<>();

        @Override
        public void verify(PublicationVerification verification) {
            verified.add(verification);
        }
    }

    private static final class RecoveryFence implements LeaseService, FenceValidator {
        private final Clock clock;
        private int issued;

        private RecoveryFence(Clock clock) {
            this.clock = clock;
        }

        @Override
        public ExecutionFence issueExecutionFence(MaterializationId object,
                Duration leaseDuration) {
            issued++;
            return new ExecutionFence("recovery-anchor-" + issued, 9,
                    clock.now().plus(leaseDuration));
        }

        @Override
        public void requireValid(ExecutionFence fence, Instant now) {
            fence.requireValidAt(now);
        }
    }

    private static final class MutableClock implements Clock {
        private final Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        @Override
        public Instant now() {
            return now;
        }
    }
}
