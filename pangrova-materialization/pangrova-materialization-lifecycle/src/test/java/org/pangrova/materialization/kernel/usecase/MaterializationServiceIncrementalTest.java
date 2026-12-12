package org.pangrova.materialization.kernel.usecase;

import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.materialization.api.enums.PartitionAlignmentShape;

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
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.materialization.kernel.InMemoryMaterializationRepository;
import org.pangrova.materialization.kernel.MaterializationTestFixtures;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.enums.TriggerKind;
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
import org.pangrova.materialization.api.port.PlanningRequest;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.materialization.usecase.CreateMaterialization;
import org.pangrova.materialization.usecase.KernelPorts;
import org.pangrova.materialization.usecase.MaterializationOutcome;
import org.pangrova.materialization.usecase.MaterializationService;
import org.pangrova.materialization.usecase.RedefineMaterialization;
import org.pangrova.materialization.usecase.RefreshMaterialization;
import org.pangrova.materialization.usecase.SetRefreshMode;

class MaterializationServiceIncrementalTest {

    private static final MaterializationId OBJECT = new MaterializationId(
            MaterializationTestFixtures.TENANT, QualifiedName.parse("lake.db.orders_dt"));
    private static final SourceRef ORDERS = MaterializationTestFixtures.source("orders");

    private InMemoryMaterializationRepository repository;
    private MaterializationTestFixtures.RecordingPins pins;
    private RecordingExecution execution;
    private RecordingAuthorizer authorizer;
    private MutablePlanner planner;
    private TestRuntime runtime;

    @BeforeEach
    void setUp() {
        runtime = new TestRuntime();
        repository = new InMemoryMaterializationRepository(runtime);
        pins = new MaterializationTestFixtures.RecordingPins();
        execution = new RecordingExecution();
        authorizer = new RecordingAuthorizer();
        planner = new MutablePlanner(MaterializationTestFixtures.vector(ORDERS),
                Set.of(RefreshKind.FULL));
    }

    @Test
    void creationBootstrapsFullThenRefreshAppendsAProvenDelta() {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        MaterializationOutcome created = service().create(command(RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), "create-1"));
        Generation base = created.generation();

        assertThat(created.newlyPublished()).isTrue();
        assertThat(execution.requests).singleElement().satisfies(request -> {
            assertThat(request.attempt().refreshKind()).isEqualTo(RefreshKind.FULL);
            assertThat(request.attempt().baseGeneration()).isEmpty();
            assertThat(request.plan()).get().satisfies(plan -> {
                assertThat(plan.kind()).isEqualTo(RefreshKind.FULL);
                assertThat(plan.changeSets()).isEmpty();
            });
        });

        planner.vector = MaterializationTestFixtures.vector(Map.of(ORDERS, MaterializationTestFixtures.snapshot(ORDERS, "snap-2")), 2);
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);

        MaterializationOutcome refreshed = service().refresh(new RefreshMaterialization(
                OBJECT, MaterializationTestFixtures.REQUESTER, TriggerKind.MANUAL,
                new CommandId("refresh-1"), java.util.Optional.empty()));

        assertThat(refreshed.newlyPublished()).isTrue();
        assertThat(refreshed.generation().refreshKind())
                .isEqualTo(RefreshKind.INCREMENTAL_APPEND_ONLY);
        assertThat(refreshed.generation().baseGeneration()).contains(base.id());
        assertThat(planner.priorSources)
                .containsExactly(Optional.empty(), Optional.of(new PlanningRequest.PublishedInterval(
                        RefreshKind.INCREMENTAL_APPEND_ONLY, created.generation().sourceVector())));
        assertThat(execution.requests).hasSize(2);
        assertThat(execution.requests.get(1).plan()).get().satisfies(plan -> {
            assertThat(plan.kind()).isEqualTo(RefreshKind.INCREMENTAL_APPEND_ONLY);
            assertThat(plan.canonicalSql())
                    .contains("SELECT * FROM \"lake\".")
                    .contains("UNION ALL SELECT id, name FROM orders");
            assertThat(plan.changeSets()).containsOnlyKeys(ORDERS);
            assertThat(plan.changeSets().get(ORDERS)).isEqualTo(pins.changeSets().get(0));
        });
        assertThat(pins.changeSets()).singleElement().satisfies(plan -> {
            assertThat(plan.mode()).isEqualTo(ChangeSetMode.APPEND_ONLY);
            assertThat(plan.fromSnapshot().snapshotToken()).isEqualTo("snap-0");
            assertThat(plan.toSnapshot().snapshotToken()).isEqualTo("snap-2");
        });
        assertThat(pins.pinned()).hasSize(3);
        assertThat(pins.released()).containsExactlyInAnyOrderElementsOf(pins.pinned());
        assertThat(repository.findReaderPins(base.id())).isEmpty();
        assertThat(repository.findAttempt(capability(1).attempt()).orElseThrow().state())
                .isEqualTo(AttemptState.PUBLISHED);
    }

    @Test
    void explicitCdcConfigurationIsNotSubstitutedWithAvailableAppendStrategy() {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        assertThatThrownBy(() -> service().create(command(RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.CDC), "create-cdc")))
                .isInstanceOf(MaterializationException.class)
                .hasMessageContaining("does not support configured strategy CDC");
        assertThat(repository.findObject(OBJECT)).isEmpty();
        assertThat(execution.requests).isEmpty();

        MaterializationOutcome created = service().create(command(RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), "create-append"));
        assertThat(created.object().incrementalStrategy()).contains(StrategyId.APPEND_ONLY);
        assertThatThrownBy(() -> service().setRefreshMode(new SetRefreshMode(OBJECT,
                MaterializationTestFixtures.REQUESTER, RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.CDC), new CommandId("alter-cdc"))))
                .isInstanceOf(MaterializationException.class)
                .hasMessageContaining("does not support configured strategy CDC");
        assertThat(repository.findObject(OBJECT)).contains(created.object());
        assertThat(execution.requests).singleElement().satisfies(request ->
                assertThat(request.attempt().refreshKind()).isEqualTo(RefreshKind.FULL));
    }

    @Test
    void ambiguousIncrementalExecutionKeepsBothSourceEndpointsAndOriginalBaseReader() {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        var base = service().create(command(RefreshMode.INCREMENTAL, Optional.of(StrategyId.APPEND_ONLY),
                "create-ambiguous")).generation();
        planner.vector = MaterializationTestFixtures.vector(Map.of(ORDERS,
                MaterializationTestFixtures.snapshot(ORDERS, "snap-2")), 2);
        execution.failure = new IllegalStateException("execution outcome unknown");
        assertThatThrownBy(() -> service().refresh(new RefreshMaterialization(OBJECT,
                MaterializationTestFixtures.REQUESTER, TriggerKind.MANUAL,
                new CommandId("refresh-ambiguous"), Optional.empty()))).isSameAs(execution.failure);
        var attempt = capability(1).attempt();
        assertThat(repository.findAttempt(attempt).orElseThrow().state()).isEqualTo(AttemptState.QUARANTINED);
        assertThat(pins.pinned()).hasSize(3);
        assertThat(pins.released()).containsExactly(pins.pinned().get(0));
        assertThat(pins.pinned().subList(1, 3)).extracting(pin -> pin.snapshot().snapshotToken())
                .containsExactlyInAnyOrder("snap-0", "snap-2");
        var before = repository.findReaderPins(base.id());
        assertThat(before).singleElement().satisfies(pin -> assertThat(pin.reader()).isEqualTo(
                org.pangrova.materialization.api.domain.ReaderId.refreshAttempt(attempt)));
        var later = MaterializationTestFixtures.NOW.plus(Duration.ofDays(2));
        assertThat(repository.purgeExpiredReaderPins(later, 1024)).isZero();
        assertThat(repository.findReaderPins(base.id())).containsExactlyElementsOf(before);
        assertThat(repository.findReclaimableSourcePins(later, later, 10)).isEmpty();
        assertThat(repository.sourcePins(attempt)).hasSize(1).allSatisfy(pin -> assertThat(pin.state()).isEqualTo(
                org.pangrova.materialization.api.enums.PinState.ACQUIRED));
    }

    @Test
    void appendOnlyFailureNeverFallsBackToAFullRefresh() {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        service().create(command(RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), "create-1"));
        Generation base = repository.findPublishedGeneration(OBJECT).orElseThrow();
        planner.vector = MaterializationTestFixtures.vector(Map.of(ORDERS, MaterializationTestFixtures.snapshot(ORDERS, "snap-2")), 2);
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        pins.failChangeSet(new MaterializationSourceException(
                MaterializationSourceFailureReason.PIN_UNSUPPORTED, "no change log"));

        assertThatThrownBy(() -> service().refresh(new RefreshMaterialization(
                OBJECT, MaterializationTestFixtures.REQUESTER, TriggerKind.MANUAL,
                new CommandId("refresh-1"), java.util.Optional.empty())))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE);
                    assertThat(error.getMessage()).contains("PIN_UNSUPPORTED");
                });

        assertThat(execution.requests).hasSize(1);
        MaterializationWriteCapability failed = capability(1);
        assertThat(repository.findAttempt(failed.attempt()).orElseThrow().state())
                .isEqualTo(AttemptState.FAILED);
        assertThat(repository.findGeneration(failed.generation()).orElseThrow().state())
                .isEqualTo(GenerationState.COLLECTED);
        assertThat(repository.findPublishedGeneration(OBJECT).orElseThrow().id()).isEqualTo(base.id());
        assertThat(repository.findReaderPins(base.id())).isEmpty();
        assertThat(pins.released()).hasSize(3).containsExactlyInAnyOrderElementsOf(pins.pinned());
    }

    @Test
    void incrementalModeRequiresACompatibleRegisteredStrategyAtCreation() {
        assertThatThrownBy(() -> service().create(command(RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), "create-1")))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_INCREMENTAL_UNSUPPORTED);
                    assertThat(error.getMessage()).contains("APPEND_ONLY");
                });
        assertThat(execution.requests).isEmpty();
        assertThat(repository.findObject(OBJECT)).isEmpty();

        assertThatThrownBy(() -> service().create(command(RefreshMode.INCREMENTAL,
                Optional.empty(), "create-2")))
                .isInstanceOfSatisfying(MaterializationException.class, error ->
                        assertThat(error.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_INCREMENTAL_UNSUPPORTED));
        assertThat(execution.requests).isEmpty();
    }

    @Test
    void fullModeRejectsAnIncrementalStrategy() {
        planner.kinds = Set.of(RefreshKind.FULL);

        assertThatThrownBy(() -> service().create(command(RefreshMode.FULL,
                Optional.of(StrategyId.APPEND_ONLY), "create-1")))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_REQUEST_REJECTED);
                    assertThat(error.getMessage()).contains("FULL refresh mode");
                });
        assertThat(execution.requests).isEmpty();
    }

    @Test
    void incrementalModeWithoutConfiguredStrategySelectsAppendOnly() {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);

        service().create(command(RefreshMode.INCREMENTAL, Optional.empty(), "create-1"));
        assertThat(execution.requests.get(0).attempt().refreshKind())
                .isEqualTo(RefreshKind.FULL);

        planner.vector = MaterializationTestFixtures.vector(Map.of(ORDERS, MaterializationTestFixtures.snapshot(ORDERS, "snap-2")), 2);
        service().refresh(new RefreshMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                TriggerKind.MANUAL, new CommandId("refresh-1"), java.util.Optional.empty()));

        assertThat(execution.requests.get(1).attempt().refreshKind())
                .isEqualTo(RefreshKind.INCREMENTAL_APPEND_ONLY);
    }

    @Test
    void redefineRejectsAFullOnlyDefinitionBeforeReplacingThePinnedIncrementalRevision() {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        var service = service();
        var original = service.create(command(RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), "create-pinned-append"));
        var redefine = new RedefineMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                "SELECT COUNT(*) FROM orders", Map.of(), new CommandId("redefine-full-only"));
        planner.kinds = Set.of(RefreshKind.FULL);

        assertThatThrownBy(() -> service.redefine(redefine))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_INCREMENTAL_UNSUPPORTED);
                    assertThat(error).hasMessageContaining("does not support configured strategy APPEND_ONLY");
                });

        assertThat(repository.findObject(OBJECT)).contains(original.object());
        assertThat(repository.findPublishedGeneration(OBJECT)).contains(original.generation());
        assertThat(repository.findDefinition(OBJECT, 2)).isEmpty();
        assertThat(repository.findCommand(OBJECT.tenant(), redefine.commandId())).isEmpty();
        assertThat(execution.requests).hasSize(1);
    }

    @Test
    void redefinitionBootstrapsAFullGenerationBeforeIncrementalResumes() {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        service().create(command(RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), "create-1"));
        Generation base = repository.findPublishedGeneration(OBJECT).orElseThrow();

        service().redefine(new RedefineMaterialization(OBJECT,
                MaterializationTestFixtures.REQUESTER,
                "SELECT id, name FROM orders WHERE id > 10", Map.of(),
                new CommandId("redefine-1")));

        assertThat(repository.findPublishedGeneration(OBJECT)).contains(base);
        planner.vector = MaterializationTestFixtures.vector(Map.of(ORDERS,
                MaterializationTestFixtures.snapshot(ORDERS, "snap-3")), 3);
        MaterializationOutcome refreshed = service().refresh(new RefreshMaterialization(
                OBJECT, MaterializationTestFixtures.REQUESTER, TriggerKind.MANUAL,
                new CommandId("refresh-1"), java.util.Optional.empty()));

        assertThat(refreshed.generation().refreshKind()).isEqualTo(RefreshKind.FULL);
        assertThat(refreshed.generation().definitionRevision()).isEqualTo(2);
        assertThat(refreshed.generation().baseGeneration()).isEmpty();
        assertThat(refreshed.generation().id()).isNotEqualTo(base.id());
        assertThat(execution.requests.get(1).attempt().baseGeneration()).isEmpty();
        assertThat(execution.requests.get(1).plan()).get().satisfies(plan -> {
            assertThat(plan.kind()).isEqualTo(RefreshKind.FULL);
            assertThat(plan.changeSets()).isEmpty();
        });
        assertThat(pins.changeSets()).isEmpty();

        planner.vector = MaterializationTestFixtures.vector(Map.of(ORDERS,
                MaterializationTestFixtures.snapshot(ORDERS, "snap-4")), 4);
        var incremental = service().refresh(new RefreshMaterialization(
                OBJECT, MaterializationTestFixtures.REQUESTER, TriggerKind.MANUAL,
                new CommandId("refresh-2"), Optional.empty()));
        assertThat(incremental.generation().refreshKind()).isEqualTo(RefreshKind.INCREMENTAL_APPEND_ONLY);
        assertThat(incremental.generation().baseGeneration()).contains(refreshed.generation().id());
        assertThat(pins.changeSets()).singleElement().satisfies(change -> {
            assertThat(change.fromSnapshot().snapshotToken()).isEqualTo("snap-3");
            assertThat(change.toSnapshot().snapshotToken()).isEqualTo("snap-4");
        });
    }

    @Test
    void partitionReplaceRefreshPlansOnlyTheChangedPartitions() {
        planner.kinds = Set.of(RefreshKind.FULL,
                RefreshKind.INCREMENTAL_PARTITION_REPLACE);
        planner.alignment = new org.pangrova.materialization.api.domain.PartitionAlignment(
                PartitionAlignmentShape.SCAN,
                List.of(new org.pangrova.materialization.api.domain.PartitionAlignment.Column(
                        "region", "name", false)));
        MaterializationOutcome created = service().create(command(RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.PARTITION_REPLACE), "create-1"));
        Generation base = created.generation();

        planner.vector = MaterializationTestFixtures.vector(
                Map.of(ORDERS, MaterializationTestFixtures.snapshot(ORDERS, "snap-2")), 2);
        pins.respondWithPartitions(List.of(
                new org.pangrova.connector.api.materialization.PartitionChange(List.of(
                        new org.pangrova.connector.api.materialization.PartitionValue("region", "'eu'")))));

        MaterializationOutcome refreshed = service().refresh(new RefreshMaterialization(
                OBJECT, MaterializationTestFixtures.REQUESTER, TriggerKind.MANUAL,
                new CommandId("refresh-1"), java.util.Optional.empty()));

        assertThat(planner.priorSources).containsExactly(Optional.empty(), Optional.of(
                new PlanningRequest.PublishedInterval(RefreshKind.INCREMENTAL_PARTITION_REPLACE, base.sourceVector())));
        assertThat(refreshed.generation().refreshKind())
                .isEqualTo(RefreshKind.INCREMENTAL_PARTITION_REPLACE);
        assertThat(refreshed.generation().baseGeneration()).contains(base.id());
        assertThat(execution.requests.get(1).plan()).get().satisfies(plan -> {
            assertThat(plan.kind()).isEqualTo(RefreshKind.INCREMENTAL_PARTITION_REPLACE);
            assertThat(plan.canonicalSql())
                    .contains("WHERE ((\"name\" IS NULL OR \"name\" <> 'eu'))")
                    .contains("WHERE (\"name\" = 'eu')");
            assertThat(plan.changeSets()).containsOnlyKeys(ORDERS);
        });
        assertThat(pins.changeSets()).singleElement().satisfies(plan -> {
            assertThat(plan.mode()).isEqualTo(ChangeSetMode.PARTITION_REPLACE);
            assertThat(plan.changedPartitions()).hasSize(1);
        });
    }

    private MaterializationWriteCapability capability(int index) {
        return authorizer.capabilities.get(index);
    }

    private CreateMaterialization command(
            RefreshMode mode, Optional<StrategyId> strategy, String commandId) {
        return new CreateMaterialization(
                OBJECT,
                MaterializationKind.DYNAMIC_TABLE,
                "SELECT id, name FROM orders",
                MaterializationTestFixtures.REQUESTER,
                MaterializationTestFixtures.DEFINER,
                SecurityMode.DEFINER,
                mode,
                strategy,
                Optional.<TargetLag>empty(),
                Map.of(),
                new CommandId(commandId),
                false);
    }

    private MaterializationService service() {
        return new MaterializationService(new KernelPorts(
                repository, new EmptyCatalog(), planner, execution, pins, authorizer,
                runtime, runtime, verification -> {
                }, MaterializationTestFixtures.extensions(), UUID::randomUUID, runtime));
    }

    private static final class MutablePlanner implements DefinitionPlanner {
        @Override public String canonicalDefinitionSql(String sql) { return sql; }

        private final List<Optional<PlanningRequest.PublishedInterval>> priorSources = new ArrayList<>();
        private SourceVector vector;
        private Set<RefreshKind> kinds;
        private org.pangrova.materialization.api.domain.PartitionAlignment alignment =
                org.pangrova.materialization.api.domain.PartitionAlignment.NONE;

        private MutablePlanner(SourceVector vector, Set<RefreshKind> kinds) {
            this.vector = vector;
            this.kinds = kinds;
        }

        @Override
        public PlannedDefinition plan(PlanningRequest request) {
            priorSources.add(request.publishedInterval());
            return new PlannedDefinition(
                    MaterializationTestFixtures.binding(request.definitionSql()),
                    MaterializationTestFixtures.outputSchema(),
                    vector,
                    Set.of(),
                    MaterializationTestFixtures.policies(vector.snapshots().keySet()),
                    kinds,
                    alignment);
        }
    }

    private static final class RecordingExecution implements ExecutionEngine {

        private final List<ExecutionRequest> requests = new ArrayList<>();
        private RuntimeException failure;

        @Override
        public ExecutionResult execute(ExecutionRequest request) {
            requests.add(request);
            if (failure != null) throw failure;
            return new ExecutionResult(
                    MaterializationTestFixtures.evidence("commit-" + requests.size()),
                    requests.size(), "execution-" + requests.size());
        }
    }

    private static final class RecordingAuthorizer implements MaterializationAuthorizer {

        private final List<MaterializationWriteCapability> capabilities = new ArrayList<>();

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
                    attempt.id(), attempt.candidateTable(), generation,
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
            return new ExecutionFence("incremental-anchor", 1,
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
        public List<PublishedMaterialization> listPublished(
                org.pangrova.materialization.api.domain.TenantId tenant) {
            return List.of();
        }

        @Override
        public MaterializationPublicationSnapshot snapshot(
                org.pangrova.materialization.api.domain.TenantId tenant, OptionalLong admissionRevision) {
            return new MaterializationPublicationSnapshot(tenant, registryEpoch(tenant), listPublished(tenant));
        }

        @Override
        public long registryEpoch(org.pangrova.materialization.api.domain.TenantId tenant) {
            return 0;
        }
    }
}
