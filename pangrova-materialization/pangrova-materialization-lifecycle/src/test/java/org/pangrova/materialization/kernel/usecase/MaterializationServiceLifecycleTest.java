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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.materialization.kernel.InMemoryMaterializationRepository;
import org.pangrova.materialization.kernel.MaterializationTestFixtures;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Dependency;
import org.pangrova.materialization.api.enums.DependencyKind;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.domain.ScheduleSettlement;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.materialization.api.port.MaterializationEvent;
import org.pangrova.materialization.api.port.PublishCommand;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.port.UnchangedCommandReceipt;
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
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.port.PlannedDefinition;
import org.pangrova.materialization.api.port.PlanningRequest;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.usecase.CreateMaterialization;
import org.pangrova.materialization.usecase.DropMaterialization;
import org.pangrova.materialization.usecase.KernelPorts;
import org.pangrova.materialization.usecase.MaterializationOutcome;
import org.pangrova.materialization.usecase.MaterializationService;
import org.pangrova.materialization.usecase.RefreshMaterialization;
import org.pangrova.materialization.usecase.RenameMaterialization;
import org.pangrova.materialization.usecase.SetRefreshMode;
import org.pangrova.materialization.usecase.SuspendMaterialization;
import org.pangrova.materialization.usecase.ResumeMaterialization;
import org.pangrova.materialization.api.enums.ScheduleState;

class MaterializationServiceLifecycleTest {

    private static final MaterializationId OBJECT = new MaterializationId(
            MaterializationTestFixtures.TENANT, QualifiedName.parse("lake.db.orders_dt"));
    private static final MaterializationId RENAMED = new MaterializationId(
            MaterializationTestFixtures.TENANT, QualifiedName.parse("lake.db.orders_dt_v2"));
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
    void createIfNotExistsReturnsTheExistingGenerationWithoutExecutingAgain() {
        MaterializationOutcome created = service().create(create(
                "SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-1", false));

        MaterializationOutcome repeated = service().create(create(
                "SELECT id FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-2", true));

        assertThat(repeated.newlyPublished()).isFalse();
        assertThat(repeated.generation().id()).isEqualTo(created.generation().id());
        assertThat(repeated.generation().definitionRevision()).isEqualTo(1);
        assertThat(execution.requests).hasSize(1);
        assertThat(repository.findDefinition(OBJECT, 2)).isEmpty();
        var unchanged = repository.findMaterializationCommand(OBJECT.tenant(), new CommandId("create-2")).orElseThrow();
        assertThat(unchanged).isInstanceOfSatisfying(UnchangedCommandReceipt.class,
                receipt -> assertThat(receipt.generation()).isEqualTo(created.generation().id()));
        var refreshed = service().refresh(new RefreshMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                TriggerKind.MANUAL, new CommandId("refresh-new"), Optional.empty()));
        assertThat(refreshed.generation().id()).isNotEqualTo(created.generation().id());
        assertThat(service().create(create("SELECT id FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-2", true)).generation().id()).isEqualTo(created.generation().id());
        assertThat(repository.findObject(OBJECT).orElseThrow().publishedGeneration()).contains(refreshed.generation().id());
        assertThat(execution.requests).hasSize(2);
    }

    @Test
    void sameCommandKeyRequiresOriginalCanonicalDefinitionAndOptions() {
        var originalCommand = create("SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.of(new TargetLag(Duration.ofMinutes(5))), "exact-create", false);
        var original = service().create(originalCommand);
        assertThat(service().create(originalCommand).generation().id()).isEqualTo(original.generation().id());
        assertThatThrownBy(() -> service().create(create("SELECT id FROM orders", RefreshMode.FULL,
                Optional.empty(), originalCommand.targetLag(), "exact-create", false)))
                .isInstanceOf(MaterializationException.class).hasMessageContaining("different or unknown original intent");
        assertThatThrownBy(() -> service().create(create(originalCommand.definitionSql(), RefreshMode.FULL,
                Optional.empty(), Optional.of(new TargetLag(Duration.ofMinutes(10))), "exact-create", false)))
                .isInstanceOf(MaterializationException.class).hasMessageContaining("different or unknown original intent");
        assertThatThrownBy(() -> service().createOrReplace(originalCommand))
                .isInstanceOf(MaterializationException.class).hasMessageContaining("different or unknown original intent");
        assertThat(execution.requests).hasSize(1);
        assertThat(repository.findObject(OBJECT).orElseThrow().publishedGeneration()).contains(original.generation().id());
        var later = service().refresh(new RefreshMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                TriggerKind.MANUAL, new CommandId("exact-later"), Optional.empty()));
        var replayed = service().create(originalCommand);
        assertThat(replayed.generation().id()).isEqualTo(original.generation().id());
        assertThat(replayed.object().publishedGeneration()).contains(later.generation().id());
        assertThat(replayed.newlyPublished()).isFalse();
        assertThat(execution.requests).hasSize(2);
    }

    @Test
    void duplicateCreateWithoutIfNotExistsIsRejected() {
        service().create(create("SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-1", false));

        assertThatThrownBy(() -> service().create(create("SELECT id, name FROM orders",
                RefreshMode.FULL, Optional.empty(), Optional.empty(), "create-2", false)))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_REQUEST_REJECTED);
                    assertThat(error.getMessage()).contains("already exists");
                });
        assertThat(execution.requests).hasSize(1);
    }

    @Test
    void createAfterDropStartsANewIncarnation() {
        MaterializationOutcome created = service().create(create(
                "SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-1", false));
        service().drop(new DropMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                new CommandId("drop-1")));

        MaterializationOutcome recreated = service().create(create(
                "SELECT id FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-2", false));

        assertThat(recreated.newlyPublished()).isTrue();
        assertThat(recreated.object().incarnation())
                .isNotEqualTo(created.object().incarnation());
        assertThat(recreated.object().definitionRevision()).isEqualTo(1);
        assertThat(recreated.generation().definitionRevision()).isEqualTo(1);
        assertThat(repository.findObject(OBJECT).orElseThrow().state())
                .isEqualTo(org.pangrova.materialization.api.enums.ObjectState.ACTIVE);
        assertThat(repository.findDefinition(OBJECT, 1)).isPresent();
        assertThat(execution.requests).hasSize(2);
    }

    @Test
    void createOrReplaceCreatesTheObjectWhenItIsAbsent() {
        MaterializationOutcome outcome = service().createOrReplace(create(
                "SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "replace-new", false));

        assertThat(outcome.newlyPublished()).isTrue();
        assertThat(outcome.object().definitionRevision()).isEqualTo(1);
        assertThat(repository.findPublishedGeneration(OBJECT)).contains(outcome.generation());
    }

    @Test
    void createOrReplaceKeepsTheOldHeadUntilTheReplacementPublishes() {
        MaterializationOutcome created = service().create(create(
                "SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-1", false));
        GenerationId base = created.generation().id();
        pins.failNextPin(new MaterializationSourceException(
                MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE, "snapshot expired"));

        CreateMaterialization replacement = create(
                "SELECT id, name FROM orders WHERE id > 10", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "replace-1", false);
        assertThatThrownBy(() -> service().createOrReplace(replacement))
                .isInstanceOfSatisfying(MaterializationException.class, error ->
                        assertThat(error.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE));

        MaterializationObject replaced = repository.storedObject(OBJECT).orElseThrow();
        assertThat(replaced.definitionRevision()).isEqualTo(2);
        assertThat(replaced.publishedGeneration()).contains(base);
        assertThat(repository.findPublishedGeneration(OBJECT).orElseThrow().definitionRevision())
                .isEqualTo(1);
        assertThat(repository.findDefinition(OBJECT, 2).orElseThrow().sql())
                .isEqualTo("SELECT id, name FROM orders WHERE id > 10");

        assertThatThrownBy(() -> service().createOrReplace(create("SELECT id FROM orders", RefreshMode.FULL,
                Optional.empty(), Optional.empty(), "replace-1", false)))
                .isInstanceOf(MaterializationException.class).hasMessageContaining("different or unknown original intent");
        assertThat(execution.requests).hasSize(1);
        MaterializationOutcome published = service().createOrReplace(replacement);

        assertThat(published.newlyPublished()).isTrue();
        assertThat(published.object().definitionRevision()).isEqualTo(2);
        assertThat(published.generation().definitionRevision()).isEqualTo(2);
        assertThat(published.generation().id()).isNotEqualTo(base);
        assertThat(repository.findPublishedGeneration(OBJECT)).contains(published.generation());
        assertThat(execution.requests).hasSize(2);
    }

    @Test
    void replacementPublishesNewDefinitionWithoutResumingItsSchedule() {
        var lag = new TargetLag(Duration.ofMinutes(5));
        MaterializationOutcome initial = service().create(create(
                "SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.of(lag), "create-paused", false));
        service().suspend(new SuspendMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                new CommandId("pause")));

        MaterializationOutcome replacement = service().createOrReplace(create(
                "SELECT id, name FROM orders WHERE id > 10", RefreshMode.FULL, Optional.empty(),
                Optional.of(new TargetLag(Duration.ofMinutes(10))), "replace-paused", false));

        assertThat(replacement.newlyPublished()).isTrue();
        assertThat(replacement.generation().id()).isNotEqualTo(initial.generation().id());
        assertThat(replacement.object().state()).isEqualTo(ObjectState.SUSPENDED);
        assertThat(repository.findSchedule(OBJECT).orElseThrow().state()).isEqualTo(ScheduleState.SUSPENDED);
        assertThat(repository.findPublishedGeneration(OBJECT)).contains(replacement.generation());

        service().resume(new ResumeMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                new CommandId("resume")));
        assertThat(repository.findObject(OBJECT).orElseThrow().state()).isEqualTo(ObjectState.ACTIVE);
        assertThat(repository.findSchedule(OBJECT).orElseThrow().state()).isEqualTo(ScheduleState.ACTIVE);
        assertThat(repository.findPublishedGeneration(OBJECT)).contains(replacement.generation());
        var restored = repository.findObject(OBJECT).orElseThrow();
        service().suspend(new SuspendMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                new CommandId("pause")));
        assertThat(repository.findObject(OBJECT)).contains(restored);
        assertThat(repository.findSchedule(OBJECT).orElseThrow().state()).isEqualTo(ScheduleState.ACTIVE);
    }

    @Test
    void explicitSchedulingControlOnManualOrUnusableObjectsHasNoPartialEffects() {
        MaterializationOutcome manual = service().create(create(
                "SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "manual", false));
        var manualSchedule = repository.findSchedule(OBJECT).orElseThrow();
        service().suspend(new SuspendMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                new CommandId("manual-pause")));
        assertThat(repository.findObject(OBJECT)).contains(manual.object());
        assertThat(repository.findSchedule(OBJECT)).contains(manualSchedule);
        assertThatThrownBy(() -> service().resume(new ResumeMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                new CommandId("manual-resume")))).isInstanceOfSatisfying(MaterializationException.class,
                        failure -> assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_INVALID_STATE_TRANSITION));

        var failed = manual.object().transitionTo(ObjectState.FAILED, manual.object().revision(), runtime.now());
        repository.putObject(failed);
        assertThatThrownBy(() -> service().suspend(new SuspendMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                new CommandId("failed-pause")))).isInstanceOfSatisfying(MaterializationException.class,
                        failure -> assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_INVALID_STATE_TRANSITION));
        assertThat(repository.findObject(OBJECT)).contains(failed);
        assertThat(repository.findSchedule(OBJECT)).contains(manualSchedule);
    }

    @Test
    void identicalExactSourceCompletesManualRefreshWithoutAttemptAndReplaysOriginalGeneration() {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        var created = service().create(create("SELECT id, name FROM orders", RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), Optional.empty(), "manual-no-work-create", false));
        planner.exactCurrent = Optional.of(created.generation().sourceVector());
        var id = new CommandId("manual-no-work");
        var command = new RefreshMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                TriggerKind.MANUAL, id, Optional.empty());

        var unchanged = service().refresh(command);
        assertThat(unchanged.newlyPublished()).isFalse();
        assertThat(unchanged.generation().id()).isEqualTo(created.generation().id());
        var intent = new AttemptCommandIntent.NoWorkRefresh(created.generation().sourceVector().canonicalHash());
        assertThat(repository.findMaterializationCommand(OBJECT.tenant(), id))
                .hasValueSatisfying(value -> assertThat(value).isInstanceOfSatisfying(UnchangedCommandReceipt.class,
                        receipt -> assertThat(receipt.requestedIntent()).isEqualTo(intent)));
        assertThat(repository.findObject(OBJECT)).contains(created.object());
        assertThat(execution.requests).hasSize(1);
        assertThat(authorizer.capabilities).hasSize(1);
        assertThat(planner.observations).isOne();

        var later = service().setRefreshMode(new SetRefreshMode(OBJECT, MaterializationTestFixtures.REQUESTER,
                RefreshMode.FULL, Optional.empty(), new CommandId("manual-no-work-later")));
        assertThat(later.generation().id()).isNotEqualTo(created.generation().id());
        var replayed = service().refresh(command);
        assertThat(replayed.generation().id()).isEqualTo(created.generation().id());
        assertThat(replayed.object().publishedGeneration()).contains(later.generation().id());
        assertThat(execution.requests).hasSize(2);
        assertThat(planner.observations).isOne();
        authorizer.denyRefresh = true;
        assertThatThrownBy(() -> service().refresh(command)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("refresh no longer authorized");
    }

    @Test
    void fullRefreshWithEqualSourcesStillExecutesWithoutUsingNoWorkObservation() {
        var created = service().create(create("SELECT id, name FROM orders", RefreshMode.FULL,
                Optional.empty(), Optional.empty(), "full-equal-create", false));
        planner.exactCurrent = Optional.of(created.generation().sourceVector());
        var command = new RefreshMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                TriggerKind.MANUAL, new CommandId("full-equal"), Optional.empty());
        var refreshed = service().refresh(command);

        assertThat(refreshed.newlyPublished()).isTrue();
        assertThat(refreshed.generation().id()).isNotEqualTo(created.generation().id());
        assertThat(execution.requests).hasSize(2);
        assertThat(planner.observations).isZero();
    }

    @Test
    void setRefreshModeRebuildsAndAppliesConfigurationInOneHeadRevision() {
        MaterializationOutcome created = service().create(create(
                "SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-1", false));
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);

        MaterializationOutcome outcome = service().setRefreshMode(new SetRefreshMode(OBJECT,
                MaterializationTestFixtures.REQUESTER, RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), new CommandId("mode-1")));

        assertThat(outcome.newlyPublished()).isTrue();
        assertThat(outcome.generation().refreshKind()).isEqualTo(RefreshKind.FULL);
        assertThat(outcome.object().refreshMode()).isEqualTo(RefreshMode.INCREMENTAL);
        assertThat(outcome.object().incrementalStrategy()).contains(StrategyId.APPEND_ONLY);
        assertThat(created.object().refreshMode()).isEqualTo(RefreshMode.FULL);
        assertThat(planner.modes).containsExactly(RefreshMode.FULL, RefreshMode.INCREMENTAL);
        assertThat(planner.priorSources)
                .containsExactly(Optional.empty(), Optional.of(new PlanningRequest.PublishedInterval(
                        RefreshKind.INCREMENTAL_APPEND_ONLY, created.generation().sourceVector())));
        assertThat(outcome.object().revision()).isEqualTo(created.object().revision() + 1);
        assertThat(repository.findAttemptCommand(OBJECT.tenant(), new CommandId("mode-1")).orElseThrow()
                .publication().orElseThrow().modeConfigurationApplied()).isTrue();
        assertThat(execution.requests).hasSize(2);
        assertThat(execution.requests.get(1).attempt().trigger()).isEqualTo(TriggerKind.REPAIR);
        assertThat(execution.requests.get(1).attempt().refreshKind())
                .isEqualTo(RefreshKind.FULL);
        assertThat(repository.storedObject(OBJECT).orElseThrow().refreshMode())
                .isEqualTo(RefreshMode.INCREMENTAL);
        assertThat(repository.events())
                .extracting(event -> event.eventType())
                .containsSubsequence(MaterializationEventType.GENERATION_PUBLISHED,
                        MaterializationEventType.OBJECT_ALTERED);
    }

    @ParameterizedTest
    @ValueSource(strings = {"APPEND_ONLY", "PARTITION_REPLACE"})
    void automaticIncrementalModeClearsOriginalPinnedStrategyWithOneFullPublication(String pinned) {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY,
                RefreshKind.INCREMENTAL_PARTITION_REPLACE);
        var strategy = new StrategyId(pinned);
        var created = service().create(create("SELECT id, name FROM orders", RefreshMode.INCREMENTAL,
                Optional.of(strategy), Optional.empty(), "create-pinned", false));
        var command = new SetRefreshMode(OBJECT, MaterializationTestFixtures.REQUESTER, RefreshMode.INCREMENTAL,
                Optional.empty(), new CommandId("mode-automatic"));

        var updated = service().setRefreshMode(command);
        assertThat(updated.newlyPublished()).isTrue();
        assertThat(updated.generation().refreshKind()).isEqualTo(RefreshKind.FULL);
        assertThat(updated.generation().id()).isNotEqualTo(created.generation().id());
        assertThat(updated.object().refreshMode()).isEqualTo(RefreshMode.INCREMENTAL);
        assertThat(updated.object().incrementalStrategy()).isEmpty();
        assertThat(updated.object().revision()).isEqualTo(created.object().revision() + 1);
        assertThat(repository.findObject(OBJECT)).contains(updated.object());
        assertThat(repository.findPublishedGeneration(OBJECT)).contains(updated.generation());
        assertThat(planner.priorSources).containsExactly(Optional.empty(), Optional.empty());
        var receipt = repository.findAttemptCommand(OBJECT.tenant(), command.commandId()).orElseThrow();
        assertThat(receipt.intent()).contains(new AttemptCommandIntent.ModeChange(
                RefreshMode.INCREMENTAL, Optional.empty(), Optional.empty()));
        assertThat(receipt.publication().orElseThrow().modeConfigurationApplied()).isTrue();
        var replay = service().setRefreshMode(command);
        assertThat(replay.newlyPublished()).isFalse();
        assertThat(replay.generation().id()).isEqualTo(updated.generation().id());
        var unchanged = service().setRefreshMode(new SetRefreshMode(OBJECT, MaterializationTestFixtures.REQUESTER,
                RefreshMode.INCREMENTAL, Optional.empty(), new CommandId("mode-already-automatic")));
        assertThat(unchanged.newlyPublished()).isFalse();
        assertThat(unchanged.generation().id()).isEqualTo(updated.generation().id());
        assertThat(execution.requests).hasSize(2);
    }

    @Test
    void automaticModeStillRequiresAnActuallySupportedIncrementalStrategy() {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        var created = service().create(create("SELECT id, name FROM orders", RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), Optional.empty(), "create-pinned", false));
        planner.kinds = Set.of(RefreshKind.FULL);
        assertThatThrownBy(() -> service().setRefreshMode(new SetRefreshMode(OBJECT,
                MaterializationTestFixtures.REQUESTER, RefreshMode.INCREMENTAL,
                Optional.empty(), new CommandId("mode-automatic")))).isInstanceOf(MaterializationException.class)
                .hasMessageContaining("no compatible incremental strategy");
        assertThat(repository.findObject(OBJECT)).contains(created.object());
        assertThat(repository.findPublishedGeneration(OBJECT)).contains(created.generation());
        assertThat(execution.requests).hasSize(1);
    }

    @Test
    void setRefreshModeFullClearsTheIncrementalStrategyAfterARebuild() {
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        service().create(create("SELECT id, name FROM orders", RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), Optional.empty(), "create-1", false));

        MaterializationOutcome outcome = service().setRefreshMode(new SetRefreshMode(OBJECT,
                MaterializationTestFixtures.REQUESTER, RefreshMode.FULL, Optional.empty(),
                new CommandId("mode-full")));

        assertThat(outcome.generation().refreshKind()).isEqualTo(RefreshKind.FULL);
        assertThat(outcome.object().refreshMode()).isEqualTo(RefreshMode.FULL);
        assertThat(outcome.object().incrementalStrategy()).isEmpty();
        assertThat(execution.requests).hasSize(2);
    }

    @Test
    void failedRebuildLeavesTheRefreshModeAndHeadUnchanged() {
        MaterializationOutcome created = service().create(create(
                "SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-1", false));
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        pins.failNextPin(new IllegalStateException("pin refused"));

        assertThatThrownBy(() -> service().setRefreshMode(new SetRefreshMode(OBJECT,
                MaterializationTestFixtures.REQUESTER, RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.APPEND_ONLY), new CommandId("mode-fail"))))
                .isInstanceOf(IllegalStateException.class);

        MaterializationObject stored = repository.storedObject(OBJECT).orElseThrow();
        assertThat(stored.refreshMode()).isEqualTo(RefreshMode.FULL);
        assertThat(stored.incrementalStrategy()).isEmpty();
        assertThat(stored.publishedGeneration()).contains(created.generation().id());
        assertThat(stored.revision()).isEqualTo(created.object().revision());
    }

    @Test
    void interruptedModePublicationKeepsOldHeadAndExactRecoveryAppliesBoth() {
        MaterializationOutcome created = service().create(create(
                "SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-1", false));
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        CommandId commandId = new CommandId("mode-resume");
        var command = new SetRefreshMode(OBJECT, MaterializationTestFixtures.REQUESTER,
                RefreshMode.INCREMENTAL, Optional.of(StrategyId.APPEND_ONLY), commandId);
        repository.failNextHeaderUpdate();
        assertThatThrownBy(() -> service().setRefreshMode(command)).isInstanceOf(IllegalStateException.class);
        assertThat(repository.findPublishedGeneration(OBJECT).orElseThrow().id()).isEqualTo(created.generation().id());
        assertThat(repository.findAttemptCommand(OBJECT.tenant(), commandId).orElseThrow().publication()).isEmpty();

        assertThatThrownBy(() -> service().setRefreshMode(new SetRefreshMode(OBJECT,
                MaterializationTestFixtures.REQUESTER, RefreshMode.INCREMENTAL,
                Optional.of(StrategyId.PARTITION_REPLACE), commandId)))
                .isInstanceOf(MaterializationException.class).hasMessageContaining("different original refresh mode intent");
        assertThat(repository.storedObject(OBJECT).orElseThrow().refreshMode()).isEqualTo(RefreshMode.FULL);
        var attempt = repository.findActiveAttempt(OBJECT).orElseThrow();
        var recovered = repository.findGenerationByAttempt(attempt.id()).orElseThrow();
        repository.publish(new PublishCommand(OBJECT, recovered, attempt, attempt.evidence().orElseThrow(),
                        attempt.fence()),
                new MaterializationEvent(UUID.randomUUID().toString(), MaterializationEventType.GENERATION_PUBLISHED,
                        OBJECT, Optional.of(commandId), Optional.of(attempt.id()), Optional.of(recovered.id()),
                        Optional.empty(), attempt.requesting(), attempt.definer(), "recovered", runtime.now()));

        MaterializationOutcome outcome = service().setRefreshMode(command);
        assertThat(outcome.newlyPublished()).isFalse();
        assertThat(outcome.generation().id()).isEqualTo(recovered.id());
        assertThat(outcome.object().revision()).isEqualTo(created.object().revision() + 1);
        assertThat(outcome.object().refreshMode()).isEqualTo(RefreshMode.INCREMENTAL);
        assertThat(outcome.object().incrementalStrategy()).contains(StrategyId.APPEND_ONLY);
        assertThat(execution.requests).hasSize(2);
    }

    @Test
    void unchangedModeReceiptNeverRevertsALaterConfiguration() {
        var created = service().create(create("SELECT id, name FROM orders", RefreshMode.FULL,
                Optional.empty(), Optional.empty(), "create-mode", false));
        var noChange = new SetRefreshMode(OBJECT, MaterializationTestFixtures.REQUESTER, RefreshMode.FULL,
                Optional.empty(), new CommandId("mode-no-work"));
        assertThat(service().setRefreshMode(noChange).generation().id()).isEqualTo(created.generation().id());
        assertThat(repository.findMaterializationCommand(OBJECT.tenant(), noChange.commandId()).orElseThrow())
                .isInstanceOf(UnchangedCommandReceipt.class);
        planner.kinds = Set.of(RefreshKind.FULL, RefreshKind.INCREMENTAL_APPEND_ONLY);
        var newer = service().setRefreshMode(new SetRefreshMode(OBJECT, MaterializationTestFixtures.REQUESTER,
                RefreshMode.INCREMENTAL, Optional.of(StrategyId.APPEND_ONLY), new CommandId("mode-new")));
        assertThat(service().setRefreshMode(noChange).generation().id()).isEqualTo(created.generation().id());
        assertThat(repository.findObject(OBJECT).orElseThrow().publishedGeneration()).contains(newer.generation().id());
        assertThat(repository.findObject(OBJECT).orElseThrow().refreshMode()).isEqualTo(RefreshMode.INCREMENTAL);
        assertThatThrownBy(() -> service().setRefreshMode(new SetRefreshMode(OBJECT, MaterializationTestFixtures.REQUESTER,
                RefreshMode.INCREMENTAL, Optional.of(StrategyId.APPEND_ONLY), noChange.commandId())))
                .isInstanceOf(MaterializationException.class).hasMessageContaining("different original refresh mode intent");
        assertThat(execution.requests).hasSize(2);
    }

    @Test
    void scheduledCommandReplayReturnsItsOriginalPublishedAttemptWithoutReexecution() {
        service().create(create("SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.of(new TargetLag(Duration.ofMinutes(5))), "schedule-create", false));
        var schedule = repository.findSchedule(OBJECT).orElseThrow();
        repository.updateSchedule(schedule.defer(runtime.now()), schedule.version());
        var claim = repository.claimDueSchedule("scheduler", Duration.ofMinutes(1)).orElseThrow();
        var command = new RefreshMaterialization(OBJECT, MaterializationTestFixtures.DEFINER,
                TriggerKind.SCHEDULED, claim.commandId(), Optional.of(claim));
        var result = service().refresh(command);
        assertThat(result.newlyPublished()).isTrue();
        var replayed = service().refresh(command);
        assertThat(replayed.newlyPublished()).isFalse();
        assertThat(replayed.generation().id()).isEqualTo(result.generation().id());
        assertThat(execution.requests).hasSize(2);
        assertThat(planner.modes).containsExactly(RefreshMode.FULL, RefreshMode.FULL);
        assertThat(repository.settleScheduleClaim(claim, new ScheduleSettlement.Success())).isTrue();
        assertThat(repository.findSchedule(OBJECT).orElseThrow().lastSuccessAt())
                .isEqualTo(result.generation().publishedAt());
        assertThatThrownBy(() -> service().refresh(new RefreshMaterialization(OBJECT,
                MaterializationTestFixtures.REQUESTER, TriggerKind.SCHEDULED, claim.commandId(), Optional.of(claim))))
                .isInstanceOf(MaterializationException.class);
    }

    @Test
    void renameMovesTheIdentityAndKeepsGenerationsAndSchedules() {
        MaterializationOutcome created = service().create(create(
                "SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.of(new TargetLag(Duration.ofMinutes(5))), "create-1", false));

        service().rename(new RenameMaterialization(OBJECT,
                MaterializationTestFixtures.REQUESTER, RENAMED, new CommandId("rename-1")));

        assertThat(repository.storedObject(OBJECT)).isEmpty();
        MaterializationObject renamed = repository.storedObject(RENAMED).orElseThrow();
        assertThat(renamed.incarnation()).isEqualTo(created.object().incarnation());
        assertThat(renamed.definitionRevision()).isEqualTo(1);
        assertThat(renamed.publishedGeneration()).contains(created.generation().id());
        assertThat(renamed.revision()).isEqualTo(created.object().revision() + 1);
        assertThat(repository.findDefinition(RENAMED, 1).orElseThrow().object())
                .isEqualTo(RENAMED);
        assertThat(repository.findPublishedGeneration(RENAMED).orElseThrow().id())
                .isEqualTo(created.generation().id());
        assertThat(repository.findGeneration(created.generation().id()).orElseThrow().object())
                .isEqualTo(RENAMED);
        Schedule schedule = repository.findSchedule(RENAMED).orElseThrow();
        assertThat(schedule.object()).isEqualTo(RENAMED);
        assertThat(schedule.targetLag()).contains(new TargetLag(Duration.ofMinutes(5)));
        assertThat(repository.events())
                .anySatisfy(event -> {
                    assertThat(event.eventType()).isEqualTo(MaterializationEventType.OBJECT_ALTERED);
                    assertThat(event.object()).isEqualTo(RENAMED);
                    assertThat(event.detail()).contains("renamed from");
                });

        MaterializationOutcome refreshed = service().refresh(new RefreshMaterialization(RENAMED,
                MaterializationTestFixtures.REQUESTER, TriggerKind.MANUAL,
                new CommandId("refresh-1"), java.util.Optional.empty()));
        assertThat(refreshed.newlyPublished()).isTrue();
        assertThat(refreshed.generation().id()).isNotEqualTo(created.generation().id());
        assertThat(execution.requests).hasSize(2);
    }

    @Test
    void renameRejectsLiveDependents() {
        service().create(create("SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-1", false));
        MaterializationId dependent = MaterializationTestFixtures.objectId("orders_mv");
        repository.putObject(MaterializationObject.creating(dependent,
                        MaterializationKind.MATERIALIZED_VIEW, MaterializationTestFixtures.INCARNATION,
                        MaterializationTestFixtures.DEFINER, SecurityMode.DEFINER, RefreshMode.FULL,
                        Optional.empty(), MaterializationTestFixtures.NOW)
                .publish(MaterializationTestFixtures.GENERATION_ID, 0,
                        MaterializationTestFixtures.NOW));
        repository.putDefinition(MaterializationTestFixtures.definition(dependent, 1,
                "SELECT * FROM orders_dt", Set.of(ORDERS),
                Set.of(new Dependency(OBJECT, dependent, 1, DependencyKind.DIRECT))));

        assertThatThrownBy(() -> service().rename(new RenameMaterialization(OBJECT,
                MaterializationTestFixtures.REQUESTER, RENAMED, new CommandId("rename-2"))))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_DEPENDENCY_CONFLICT);
                    assertThat(error.getMessage()).contains("orders_mv");
                });
        assertThat(repository.storedObject(OBJECT)).isPresent();
        assertThat(repository.storedObject(RENAMED)).isEmpty();
    }

    @Test
    void renameRejectsAnExistingTargetIdentity() {
        service().create(create("SELECT id, name FROM orders", RefreshMode.FULL, Optional.empty(),
                Optional.empty(), "create-1", false));
        repository.putObject(MaterializationObject.creating(RENAMED,
                        MaterializationKind.DYNAMIC_TABLE, MaterializationTestFixtures.INCARNATION,
                        MaterializationTestFixtures.DEFINER, SecurityMode.DEFINER, RefreshMode.FULL,
                        Optional.empty(), MaterializationTestFixtures.NOW)
                .publish(MaterializationTestFixtures.GENERATION_ID, 0,
                        MaterializationTestFixtures.NOW));

        assertThatThrownBy(() -> service().rename(new RenameMaterialization(OBJECT,
                MaterializationTestFixtures.REQUESTER, RENAMED, new CommandId("rename-3"))))
                .isInstanceOfSatisfying(MaterializationException.class, error ->
                        assertThat(error.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_REQUEST_REJECTED));
        assertThat(repository.storedObject(OBJECT)).isPresent();
    }

    @Test
    void dropIfExistsTreatsAMissingObjectAsASuccessfulNoOp() {
        service().drop(new DropMaterialization(OBJECT, MaterializationTestFixtures.REQUESTER,
                new CommandId("drop-missing"), false, true));

        assertThat(repository.findObject(OBJECT)).isEmpty();
        assertThat(repository.events()).isEmpty();
    }

    @Test
    void dropWithoutIfExistsStillRejectsAMissingObject() {
        assertThatThrownBy(() -> service().drop(new DropMaterialization(OBJECT,
                MaterializationTestFixtures.REQUESTER, new CommandId("drop-missing"))))
                .isInstanceOfSatisfying(MaterializationException.class, error ->
                        assertThat(error.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_OBJECT_NOT_FOUND));
    }

    private CreateMaterialization create(String sql, RefreshMode mode,
            Optional<StrategyId> strategy, Optional<TargetLag> targetLag, String commandId,
            boolean ifNotExists) {
        return new CreateMaterialization(OBJECT, MaterializationKind.DYNAMIC_TABLE, sql,
                MaterializationTestFixtures.REQUESTER, MaterializationTestFixtures.DEFINER,
                SecurityMode.DEFINER, mode, strategy, targetLag, Map.of(),
                new CommandId(commandId), ifNotExists);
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
        private final List<RefreshMode> modes = new ArrayList<>();
        private Optional<SourceVector> exactCurrent = Optional.empty();
        private int observations;

        private MutablePlanner(SourceVector vector, Set<RefreshKind> kinds) {
            this.vector = vector;
            this.kinds = kinds;
        }

        @Override
        public Optional<SourceVector> observeExactCurrent(DefinitionRevision definition,
                MaterializationKind kind, SourceVector published) {
            observations++;
            return exactCurrent;
        }

        @Override
        public PlannedDefinition plan(PlanningRequest request) {
            priorSources.add(request.publishedInterval());
            modes.add(request.refreshMode());
            return new PlannedDefinition(
                    MaterializationTestFixtures.binding(request.definitionSql()),
                    MaterializationTestFixtures.outputSchema(),
                    vector,
                    Set.of(),
                    MaterializationTestFixtures.policies(vector.snapshots().keySet()),
                    kinds,
                    org.pangrova.materialization.api.domain.PartitionAlignment.NONE);
        }
    }

    private static final class RecordingExecution implements ExecutionEngine {

        private final List<ExecutionRequest> requests = new ArrayList<>();

        @Override
        public ExecutionResult execute(ExecutionRequest request) {
            requests.add(request);
            return new ExecutionResult(
                    MaterializationTestFixtures.evidence("commit-" + requests.size()),
                    requests.size(), "execution-" + requests.size());
        }
    }

    private static final class RecordingAuthorizer implements MaterializationAuthorizer {

        private final List<MaterializationWriteCapability> capabilities = new ArrayList<>();
        private boolean denyRefresh;

        @Override
        public void requireCreate(MaterializationId object, MaterializationKind kind,
                Principal requester, Set<SourceRef> sources) {
        }

        @Override
        public void requireManage(MaterializationId object, Principal requester,
                MaterializationAction action) {
            if (denyRefresh && action == MaterializationAction.REFRESH) {
                throw new IllegalStateException("refresh no longer authorized");
            }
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
            return new ExecutionFence("lifecycle-anchor", 1,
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
