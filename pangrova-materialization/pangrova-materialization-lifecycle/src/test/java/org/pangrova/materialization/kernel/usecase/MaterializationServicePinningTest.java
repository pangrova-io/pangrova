package org.pangrova.materialization.kernel.usecase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.materialization.kernel.InMemoryMaterializationRepository;
import org.pangrova.materialization.kernel.MaterializationTestFixtures;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.enums.PinState;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.materialization.api.port.DefinitionPlanner;
import org.pangrova.materialization.api.port.ExecutionEngine;
import org.pangrova.materialization.api.port.ExecutionRequest;
import org.pangrova.materialization.api.port.ExecutionResult;
import org.pangrova.materialization.api.port.FenceValidator;
import org.pangrova.materialization.api.port.LeaseService;
import org.pangrova.materialization.api.enums.MaterializationAction;
import org.pangrova.materialization.api.port.MaterializationAuthorizer;
import org.pangrova.persistence.materialization.api.publication.MaterializationCatalog;
import org.pangrova.persistence.materialization.api.publication.MaterializationPublicationSnapshot;
import org.pangrova.materialization.api.port.PlannedDefinition;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.materialization.usecase.CreateMaterialization;
import org.pangrova.materialization.usecase.KernelPorts;
import org.pangrova.materialization.usecase.MaterializationOutcome;
import org.pangrova.materialization.usecase.MaterializationService;

class MaterializationServicePinningTest {

    private static final MaterializationId OBJECT = new MaterializationId(
            MaterializationTestFixtures.TENANT, QualifiedName.parse("lake.db.orders_dt"));

    private InMemoryMaterializationRepository repository;
    private MaterializationTestFixtures.RecordingPins pins;
    private RecordingAuthorizer authorizer;
    private RecordingExecution execution;
    private TestRuntime runtime;

    @BeforeEach
    void setUp() {
        runtime = new TestRuntime();
        repository = new InMemoryMaterializationRepository(runtime);
        pins = new MaterializationTestFixtures.RecordingPins();
        authorizer = new RecordingAuthorizer();
        execution = new RecordingExecution();
    }

    @Test
    void pinsEveryPlannedSourceExactlyAndReleasesAfterPublication() {
        SourceRef source = MaterializationTestFixtures.source("orders");
        SourceVector vector = MaterializationTestFixtures.vector(source);
        MaterializationOutcome outcome = service(vector).create(command());

        assertThat(outcome.newlyPublished()).isTrue();
        MaterializationWriteCapability capability = authorizer.singleCapability();
        assertThat(pins.pinned()).containsExactly(new PinnedSource(
                MaterializationTestFixtures.TENANT.value(), source,
                vector.snapshots().get(source), capability.attempt().value().toString()));
        assertThat(pins.released()).isEqualTo(pins.pinned());
        assertThat(execution.requests).singleElement().satisfies(request ->
                assertThat(request.attempt().sourceVector()).isEqualTo(vector));
        assertThat(repository.sourcePins(capability.attempt()))
                .isNotEmpty()
                .allSatisfy(pin -> assertThat(pin.state()).isEqualTo(PinState.RELEASED));
    }

    @Test
    void rejectsAProviderThatDoesNotPinTheExactSnapshot() {
        SourceRef source = MaterializationTestFixtures.source("orders");
        SourceVector vector = MaterializationTestFixtures.vector(source);
        pins.respondWith(pinned -> new PinnedSource(pinned.tenant(), pinned.source(),
                MaterializationTestFixtures.snapshot(pinned.source(), "other-snapshot"),
                pinned.pinOwner()));

        assertThatThrownBy(() -> service(vector).create(command()))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_REQUEST_REJECTED);
                    assertThat(error.getMessage()).contains("exact planned snapshot");
                });

        assertThat(execution.requests).isEmpty();
        MaterializationWriteCapability capability = authorizer.singleCapability();
        assertThat(repository.findAttempt(capability.attempt()).orElseThrow().state())
                .isEqualTo(org.pangrova.materialization.api.enums.AttemptState.FAILED);
        Generation generation = repository.findGeneration(capability.generation()).orElseThrow();
        assertThat(generation.state()).isEqualTo(GenerationState.COLLECTED);
        assertThat(pins.released()).isEqualTo(pins.pinned());
        assertThat(repository.sourcePins(capability.attempt()))
                .isNotEmpty()
                .allSatisfy(pin -> assertThat(pin.state()).isEqualTo(PinState.RELEASED));
    }

    @Test
    void firstPinFailureFailsTheAttemptWithoutExecuting() {
        SourceRef source = MaterializationTestFixtures.source("orders");
        pins.failNextPin(new MaterializationSourceException(
                MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE, "expired tag"));

        assertThatThrownBy(() -> service(MaterializationTestFixtures.vector(source)).create(command()))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE);
                    assertThat(error.getMessage())
                            .contains("SNAPSHOT_UNAVAILABLE")
                            .contains(source.canonicalName());
                });

        assertThat(execution.requests).isEmpty();
        MaterializationWriteCapability capability = authorizer.singleCapability();
        assertThat(repository.findAttempt(capability.attempt()).orElseThrow().state())
                .isEqualTo(org.pangrova.materialization.api.enums.AttemptState.FAILED);
        assertThat(repository.findGeneration(capability.generation()).orElseThrow().state())
                .isEqualTo(GenerationState.COLLECTED);
        assertThat(pins.pinned()).isEmpty();
        assertThat(repository.sourcePins(capability.attempt()))
                .isNotEmpty()
                .allSatisfy(pin -> assertThat(pin.state()).isEqualTo(PinState.RELEASED));
    }

    @Test
    void laterPinFailureReleasesTheHoldsAlreadyAcquired() {
        SourceRef orders = MaterializationTestFixtures.source("orders");
        SourceRef customers = MaterializationTestFixtures.source("customers");
        SourceVector vector = MaterializationTestFixtures.vector(orders, customers);
        pins.failPinOnCall(2, new MaterializationSourceException(
                MaterializationSourceFailureReason.PIN_UNSUPPORTED, "no retention"));

        assertThatThrownBy(() -> service(vector).create(command()))
                .isInstanceOfSatisfying(MaterializationException.class, error ->
                        assertThat(error.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE));

        assertThat(execution.requests).isEmpty();
        MaterializationWriteCapability capability = authorizer.singleCapability();
        assertThat(pins.pinned()).hasSize(1);
        assertThat(pins.released()).isEqualTo(pins.pinned());
        assertThat(repository.sourcePins(capability.attempt()))
                .hasSize(2)
                .allSatisfy(pin -> assertThat(pin.state()).isEqualTo(PinState.RELEASED));
    }

    @Test
    void failedBuildingWriteSettlesPreparingAttemptAndReleasesPins() {
        var error = new IllegalStateException("building write failed");
        repository.onBuildingWrite(write -> {
            throw error;
        });

        assertPreparationFailure(error);
    }

    @Test
    void lostBuildingAcknowledgementSettlesRecordedBuildingAttemptAndReleasesPins() {
        var error = new IllegalStateException("building acknowledgement lost");
        repository.onBuildingWrite(write -> {
            write.run();
            throw error;
        });

        assertPreparationFailure(error);
    }

    private void assertPreparationFailure(RuntimeException error) {
        var source = MaterializationTestFixtures.source("orders");
        assertThatThrownBy(() -> service(MaterializationTestFixtures.vector(source)).create(command())).isSameAs(error);
        assertThat(error.getSuppressed()).isEmpty();
        assertFailedWithoutDispatch();
    }

    @Test
    void rejectedExecutionRequestIsNotAnAmbiguousDispatch() {
        authorizer.wrongCandidate = true;
        var source = MaterializationTestFixtures.source("orders");
        assertThatThrownBy(() -> service(MaterializationTestFixtures.vector(source)).create(command()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("different candidate table");
        assertFailedWithoutDispatch();
    }

    private void assertFailedWithoutDispatch() {
        var capability = authorizer.singleCapability();
        assertThat(execution.requests).isEmpty();
        assertThat(repository.findAttempt(capability.attempt()).orElseThrow().state())
                .isEqualTo(org.pangrova.materialization.api.enums.AttemptState.FAILED);
        assertThat(repository.findGeneration(capability.generation()).orElseThrow().state())
                .isEqualTo(GenerationState.COLLECTED);
        assertThat(pins.pinned()).hasSize(1);
        assertThat(pins.released()).isEqualTo(pins.pinned());
        assertThat(repository.sourcePins(capability.attempt())).singleElement()
                .satisfies(pin -> assertThat(pin.state()).isEqualTo(PinState.RELEASED));
    }

    @Test
    void ambiguousExecutionDoesNotReleaseOriginalSourceHolds() {
        execution.failure = new IllegalStateException("execution outcome unknown");
        var source = MaterializationTestFixtures.source("orders");
        assertThatThrownBy(() -> service(MaterializationTestFixtures.vector(source)).create(command()))
                .isSameAs(execution.failure);
        var capability = authorizer.singleCapability();
        assertThat(repository.findAttempt(capability.attempt()).orElseThrow().state())
                .isEqualTo(org.pangrova.materialization.api.enums.AttemptState.QUARANTINED);
        assertThat(pins.pinned()).hasSize(1);
        assertThat(pins.released()).isEmpty();
        assertThat(repository.sourcePins(capability.attempt())).hasSize(1)
                .allSatisfy(pin -> assertThat(pin.state()).isEqualTo(PinState.ACQUIRED));
    }

    @Test
    void releaseFailureAfterPublicationIsReportedAndKeepsDurablePinsForRecovery() {
        SourceRef source = MaterializationTestFixtures.source("orders");
        pins.failUnpin(new IllegalStateException("tag release failed"));

        assertThatThrownBy(() -> service(MaterializationTestFixtures.vector(source)).create(command()))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_REPOSITORY_FAILURE);
                    assertThat(error.getMessage()).contains("pin release failed");
                });

        MaterializationWriteCapability capability = authorizer.singleCapability();
        assertThat(repository.findObject(OBJECT).orElseThrow().publishedGeneration())
                .contains(capability.generation());
        assertThat(repository.sourcePins(capability.attempt()))
                .isNotEmpty()
                .allSatisfy(pin -> assertThat(pin.state()).isEqualTo(PinState.ACQUIRED));
    }

    private CreateMaterialization command() {
        return new CreateMaterialization(
                OBJECT,
                MaterializationKind.DYNAMIC_TABLE,
                "SELECT id, name FROM orders",
                MaterializationTestFixtures.REQUESTER,
                MaterializationTestFixtures.DEFINER,
                SecurityMode.DEFINER,
                RefreshMode.FULL,
                Optional.empty(),
                Optional.<TargetLag>empty(),
                Map.of(),
                new CommandId("create-pin-1"),
                false);
    }

    private MaterializationService service(SourceVector vector) {
        DefinitionPlanner planner = MaterializationTestFixtures.testPlanner(request -> new PlannedDefinition(
                MaterializationTestFixtures.binding(request.definitionSql()),
                MaterializationTestFixtures.outputSchema(),
                vector,
                Set.of(),
                MaterializationTestFixtures.policies(vector.snapshots().keySet()),
                Set.of(RefreshKind.FULL),
                org.pangrova.materialization.api.domain.PartitionAlignment.NONE));
        return new MaterializationService(new KernelPorts(
                repository, new EmptyCatalog(), planner, execution, pins, authorizer,
                runtime, runtime, verification -> {
                }, MaterializationTestFixtures.extensions(), UUID::randomUUID, runtime));
    }

    private static final class RecordingExecution implements ExecutionEngine {

        private final List<ExecutionRequest> requests = new ArrayList<>();
        private RuntimeException failure;

        @Override
        public ExecutionResult execute(ExecutionRequest request) {
            requests.add(request);
            if (failure != null) throw failure;
            return new ExecutionResult(
                    MaterializationTestFixtures.evidence("pin-commit"), 2, "execution-1");
        }
    }

    private static final class RecordingAuthorizer implements MaterializationAuthorizer {

        private boolean wrongCandidate;
        private final List<MaterializationWriteCapability> capabilities = new ArrayList<>();

        private MaterializationWriteCapability singleCapability() {
            assertThat(capabilities).hasSize(1);
            return capabilities.get(0);
        }

        @Override
        public void requireCreate(MaterializationId object, MaterializationKind kind,
                Principal requester, Set<SourceRef> sources) {
        }

        @Override
        public void requireManage(MaterializationId object, Principal requester,
                MaterializationAction action) {
        }

        @Override
        public void requireRead(MaterializationId object, Principal requester) {
        }

        @Override
        public MaterializationWriteCapability issueWriteCapability(RefreshAttempt attempt,
                GenerationId generation) {
            MaterializationWriteCapability capability = new MaterializationWriteCapability(
                    attempt.object(), attempt.incarnation(), attempt.definitionRevision(),
                    attempt.id(), wrongCandidate ? MaterializationTestFixtures.candidate(7)
                            : attempt.candidateTable(), generation,
                    attempt.sourceVector().canonicalHash(), attempt.definer(), 0,
                    MaterializationTestFixtures.NOW,
                    MaterializationTestFixtures.NOW.plus(Duration.ofMinutes(30)));
            capabilities.add(capability);
            return capability;
        }
    }

    private static final class TestRuntime implements LeaseService, FenceValidator, Clock {

        @Override
        public ExecutionFence issueExecutionFence(MaterializationId object,
                Duration leaseDuration) {
            return new ExecutionFence("pin-anchor", 1,
                    MaterializationTestFixtures.NOW.plus(leaseDuration));
        }

        @Override
        public void requireValid(ExecutionFence fence, Instant now) {
            fence.requireValidAt(now);
        }

        @Override
        public Instant now() {
            return MaterializationTestFixtures.NOW;
        }
    }

    private static final class EmptyCatalog implements MaterializationCatalog {

        @Override
        public Optional<PublishedMaterialization> findPublished(MaterializationId object) {
            return Optional.empty();
        }

        @Override
        public List<PublishedMaterialization> listPublished(TenantId tenant) {
            return List.of();
        }

        @Override
        public MaterializationPublicationSnapshot snapshot(TenantId tenant, OptionalLong admissionRevision) {
            return new MaterializationPublicationSnapshot(tenant, registryEpoch(tenant), listPublished(tenant));
        }

        @Override
        public long registryEpoch(TenantId tenant) {
            return 0;
        }
    }
}
