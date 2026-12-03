package org.pangrova.materialization.kernel.usecase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.materialization.kernel.InMemoryMaterializationRepository;
import org.pangrova.materialization.kernel.MaterializationTestFixtures;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.enums.PinState;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.domain.SourcePin;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.materialization.api.port.MaterializationEvent;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.materialization.usecase.SourcePinSweeper;

class SourcePinSweeperTest {

    private static final MaterializationId OBJECT = MaterializationTestFixtures.objectId("orders_dt");
    private static final Duration GRACE = Duration.ofMinutes(2);

    private MutableClock clock;
    private InMemoryMaterializationRepository repository;
    private MaterializationTestFixtures.RecordingPins pins;
    private SourcePinSweeper sweeper;
    private int candidateDiscriminator;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(MaterializationTestFixtures.NOW);
        repository = new InMemoryMaterializationRepository(clock);
        pins = new MaterializationTestFixtures.RecordingPins();
        sweeper = new SourcePinSweeper(repository, pins, clock);
    }

    @Test
    void keepsStateOnlySettledAndAmbiguousHoldsWithoutOriginalDrain() {
        Instant now = MaterializationTestFixtures.NOW;
        var states = List.<java.util.function.UnaryOperator<RefreshAttempt>>of(
                attempt -> attempt.fail("preparing failed", now.plusSeconds(1)),
                attempt -> attempt.markBuilding(now).quarantine("unknown", now.plusSeconds(1)),
                attempt -> attempt.markBuilding(now).abandon("owner lost", now.plusSeconds(1)),
                attempt -> attempt.markBuilding(now).markCommitted(MaterializationTestFixtures.evidence("published"), now)
                        .markPublished(now.plusSeconds(1)),
                attempt -> attempt.markBuilding(now).markCommitted(MaterializationTestFixtures.evidence("superseded"), now)
                        .supersede("new head", now.plusSeconds(1)));
        for (int index = 0; index < states.size(); index++) {
            clock.set(now);
            var object = MaterializationTestFixtures.objectId("settled_" + index);
            var reserved = reserve(object, List.of(MaterializationTestFixtures.source("orders"),
                    MaterializationTestFixtures.source("customers")), now.plusSeconds(10));
            repository.putAttempt(states.get(index).apply(reserved.attempt()));
            clock.set(now.plus(Duration.ofHours(1)));
            assertThat(sweeper.sweep(GRACE, 10)).isEqualTo(new SourcePinSweeper.SweepReport(0, 0, 0));
            assertThat(repository.sourcePins(reserved.attemptId())).hasSize(2)
                    .allSatisfy(pin -> assertThat(pin.state()).isEqualTo(PinState.ACQUIRED));
        }
        assertThat(pins.released()).isEmpty();
    }

    @Test
    void keepsOriginalHoldsOfLiveAttemptsBeforeAndAfterTtl() {
        Instant now = MaterializationTestFixtures.NOW;
        Reserved reserved = reserve(OBJECT, List.of(MaterializationTestFixtures.source("orders")),
                now.plus(Duration.ofMinutes(1)));
        clock.set(now.plusSeconds(30));
        assertThat(sweeper.sweep(GRACE, 10)).isEqualTo(new SourcePinSweeper.SweepReport(0, 0, 0));
        clock.set(now.plus(Duration.ofHours(1)));
        assertThat(sweeper.sweep(GRACE, 10)).isEqualTo(new SourcePinSweeper.SweepReport(0, 0, 0));
        repository.putAttempt(reserved.attempt().markBuilding(now.plusSeconds(1)));
        assertThat(sweeper.sweep(GRACE, 10)).isEqualTo(new SourcePinSweeper.SweepReport(0, 0, 0));
        assertThat(pins.released()).isEmpty();
        assertThat(repository.sourcePins(reserved.attemptId())).hasSize(1)
                .allSatisfy(pin -> assertThat(pin.state()).isEqualTo(PinState.ACQUIRED));
    }

    @Test
    void noProviderCallCanBeMadeForUnqualifiedCrashLeftovers() {
        var reserved = reserve(OBJECT, List.of(MaterializationTestFixtures.source("orders")),
                MaterializationTestFixtures.NOW.plus(Duration.ofMinutes(1)));
        clock.set(MaterializationTestFixtures.NOW.plus(Duration.ofHours(1)));
        pins.failUnpin(new IllegalStateException("must not invoke release"));
        assertThat(sweeper.sweep(GRACE, 10)).isEqualTo(new SourcePinSweeper.SweepReport(0, 0, 0));
        assertThat(pins.released()).isEmpty();
        assertThat(repository.sourcePins(reserved.attemptId())).hasSize(1)
                .allSatisfy(pin -> assertThat(pin.state()).isEqualTo(PinState.ACQUIRED));
    }

    @Test
    void validatesRecoverySweepBound() {
        assertThatThrownBy(() -> sweeper.sweep(GRACE, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    private Reserved reserve(MaterializationId object, List<SourceRef> sources, Instant expiresAt) {
        SourceVector vector = MaterializationTestFixtures.vector(sources.toArray(SourceRef[]::new));
        MaterializationObject header = MaterializationObject.creating(
                object, MaterializationKind.DYNAMIC_TABLE,
                MaterializationTestFixtures.INCARNATION, MaterializationTestFixtures.DEFINER,
                SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(),
                MaterializationTestFixtures.NOW);
        repository.putObject(header);
        AttemptId attemptId = new AttemptId(UUID.randomUUID());
        GenerationId generationId = new GenerationId(UUID.randomUUID());
        PhysicalTableRef candidate =
                MaterializationTestFixtures.candidate(candidateDiscriminator++);
        RefreshAttempt attempt = MaterializationTestFixtures.attempt(object, attemptId,
                candidate, RefreshKind.FULL, vector, Optional.empty());
        Generation generation = MaterializationTestFixtures.candidateGeneration(object,
                generationId, attemptId, candidate, RefreshKind.FULL, vector,
                Optional.empty());
        MaterializationWriteCapability capability = new MaterializationWriteCapability(
                object, MaterializationTestFixtures.INCARNATION, 1, attemptId, candidate,
                generationId, vector.canonicalHash(), MaterializationTestFixtures.DEFINER, 0,
                MaterializationTestFixtures.NOW,
                MaterializationTestFixtures.NOW.plus(Duration.ofMinutes(30)));
        List<SourcePin> durable = vector.snapshots().entrySet().stream()
                .map(entry -> SourcePin.acquired(
                        attemptId, entry.getKey(), entry.getValue(), expiresAt))
                .toList();
        repository.reserveAttempt(attempt, generation, durable, capability,
                new AttemptCommandIntent.Refresh(attempt.trigger(), Optional.empty()), Optional.empty(),
                new MaterializationEvent(UUID.randomUUID().toString(),
                        MaterializationEventType.ATTEMPT_RESERVED, object, Optional.empty(),
                        Optional.of(attemptId), Optional.of(generationId), Optional.empty(),
                        MaterializationTestFixtures.REQUESTER,
                        MaterializationTestFixtures.DEFINER, "reserved", MaterializationTestFixtures.NOW));
        return new Reserved(attempt, attemptId, generationId, vector);
    }

    private record Reserved(RefreshAttempt attempt, AttemptId attemptId,
            GenerationId generationId, SourceVector vector) {
    }

    private static final class MutableClock implements Clock {

        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        private void set(Instant instant) {
            this.now = instant;
        }

        @Override
        public Instant now() {
            return now;
        }
    }
}
