package org.pangrova.materialization.kernel.usecase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.materialization.kernel.InMemoryMaterializationRepository;
import org.pangrova.materialization.kernel.MaterializationTestFixtures;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.materialization.api.port.DefinitionPlanner;
import org.pangrova.materialization.api.port.ExecutionEngine;
import org.pangrova.materialization.api.port.ExecutionRequest;
import org.pangrova.materialization.api.port.ExecutionResult;
import org.pangrova.persistence.materialization.api.publication.MaterializationCatalog;
import org.pangrova.persistence.materialization.api.publication.MaterializationPublicationSnapshot;
import org.pangrova.materialization.api.port.PlannedDefinition;
import org.pangrova.materialization.api.port.PlanningRequest;
import org.pangrova.materialization.api.port.PublishedMaterialization;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.materialization.usecase.KernelPorts;
import org.pangrova.materialization.usecase.MaterializationService;
import org.pangrova.materialization.usecase.ResumeMaterialization;
import org.pangrova.materialization.usecase.SetTargetLag;
import org.pangrova.materialization.usecase.SuspendMaterialization;

class MaterializationServiceScheduleTest {

    private final InMemoryMaterializationRepository repository =
            new InMemoryMaterializationRepository(() -> MaterializationTestFixtures.NOW);

    @Test
    void suspendMarksActiveScheduleSuspendedAndRepeatsAsNoOp() {
        MaterializationId object = MaterializationTestFixtures.objectId("orders_dt");
        repository.putObject(active(object));
        repository.putSchedule(Schedule.scheduled(object,
                new TargetLag(Duration.ofMinutes(1)), MaterializationTestFixtures.NOW));
        MaterializationService service = service();

        service.suspend(new SuspendMaterialization(object,
                MaterializationTestFixtures.REQUESTER, new CommandId("suspend-1")));
        Schedule suspended = repository.findSchedule(object).orElseThrow();
        assertThat(suspended.state()).isEqualTo(ScheduleState.SUSPENDED);
        assertThat(suspended.targetLag())
                .contains(new TargetLag(Duration.ofMinutes(1)));
        MaterializationObject suspendedHeader = repository.findObject(object).orElseThrow();
        assertThat(suspendedHeader.state()).isEqualTo(ObjectState.SUSPENDED);

        service.suspend(new SuspendMaterialization(object,
                MaterializationTestFixtures.REQUESTER, new CommandId("suspend-2")));
        assertThat(repository.findSchedule(object).orElseThrow().version())
                .isEqualTo(suspended.version());
        assertThat(repository.findObject(object).orElseThrow().revision())
                .isEqualTo(suspendedHeader.revision());
    }

    @Test
    void resumeActivatesSuspendedScheduleAndRepeatsAsNoOp() {
        MaterializationId object = MaterializationTestFixtures.objectId("orders_dt");
        MaterializationObject suspendedObject = active(object)
                .transitionTo(ObjectState.SUSPENDED, 1, MaterializationTestFixtures.NOW);
        repository.putObject(suspendedObject);
        repository.putSchedule(Schedule.scheduled(object,
                new TargetLag(Duration.ofMinutes(1)), MaterializationTestFixtures.NOW)
                .suspend());
        MaterializationService service = service();

        service.resume(new ResumeMaterialization(object,
                MaterializationTestFixtures.REQUESTER, new CommandId("resume-1")));
        Schedule active = repository.findSchedule(object).orElseThrow();
        assertThat(active.state()).isEqualTo(ScheduleState.ACTIVE);
        assertThat(active.nextDueAt()).contains(MaterializationTestFixtures.NOW);
        MaterializationObject resumed = repository.findObject(object).orElseThrow();
        assertThat(resumed.state()).isEqualTo(ObjectState.ACTIVE);
        assertThat(resumed.revision()).isEqualTo(suspendedObject.revision() + 1);

        service.resume(new ResumeMaterialization(object,
                MaterializationTestFixtures.REQUESTER, new CommandId("resume-2")));
        assertThat(repository.findSchedule(object).orElseThrow().version())
                .isEqualTo(active.version());
        assertThat(repository.findObject(object).orElseThrow().revision())
                .isEqualTo(resumed.revision());
    }

    @Test
    void targetLagReplayDoesNotReapplyAnEarlierPolicyOrDuplicateTheAudit() {
        MaterializationId object = MaterializationTestFixtures.objectId("orders_mv");
        repository.putObject(active(object));
        repository.putSchedule(Schedule.manual(object));
        MaterializationService first = service();
        MaterializationService recovered = service();
        TargetLag oldTarget = new TargetLag(Duration.ofMinutes(2));
        TargetLag newTarget = new TargetLag(Duration.ofMinutes(4));
        SetTargetLag original = new SetTargetLag(object, MaterializationTestFixtures.REQUESTER,
                oldTarget, new CommandId("lag-exact"));
        first.setTargetLag(original);
        recovered.setTargetLag(new SetTargetLag(object, MaterializationTestFixtures.REQUESTER,
                newTarget, new CommandId("lag-later")));
        Schedule current = repository.findSchedule(object).orElseThrow();
        int eventCount = repository.events().size();

        recovered.setTargetLag(original);
        recovered.setTargetLag(new SetTargetLag(object, MaterializationTestFixtures.REQUESTER,
                newTarget, new CommandId("lag-no-op")));
        assertThatThrownBy(() -> recovered.setTargetLag(new SetTargetLag(object,
                MaterializationTestFixtures.REQUESTER, newTarget, original.commandId())))
                .isInstanceOf(MaterializationException.class);
        assertThatThrownBy(() -> recovered.suspend(new SuspendMaterialization(object,
                MaterializationTestFixtures.REQUESTER, original.commandId())))
                .isInstanceOf(MaterializationException.class);

        assertThat(repository.findSchedule(object)).contains(current);
        assertThat(current.targetLag()).contains(newTarget);
        assertThat(repository.events()).hasSize(eventCount);
    }

    @Test
    void setTargetLagActivatesManualSchedule() {
        MaterializationId object = MaterializationTestFixtures.objectId("orders_mv");
        repository.putObject(active(object));
        repository.putSchedule(Schedule.manual(object));

        service().setTargetLag(new SetTargetLag(object,
                MaterializationTestFixtures.REQUESTER, new TargetLag(Duration.ofMinutes(2)),
                new CommandId("lag-1")));

        Schedule schedule = repository.findSchedule(object).orElseThrow();
        assertThat(schedule.state()).isEqualTo(ScheduleState.ACTIVE);
        assertThat(schedule.targetLag())
                .contains(new TargetLag(Duration.ofMinutes(2)));
        assertThat(schedule.nextDueAt()).contains(
                MaterializationTestFixtures.NOW.plus(Duration.ofMinutes(2)));
    }

    @Test
    void setTargetLagRecomputesActiveDeadlineFromLastSuccess() {
        MaterializationId object = MaterializationTestFixtures.objectId("orders_dt");
        repository.putObject(active(object));
        repository.putSchedule(Schedule.scheduled(object,
                new TargetLag(Duration.ofMinutes(1)), MaterializationTestFixtures.NOW)
                .recordSuccess(MaterializationTestFixtures.NOW));

        service().setTargetLag(new SetTargetLag(object,
                MaterializationTestFixtures.REQUESTER, new TargetLag(Duration.ofMinutes(10)),
                new CommandId("lag-2")));

        Schedule schedule = repository.findSchedule(object).orElseThrow();
        assertThat(schedule.state()).isEqualTo(ScheduleState.ACTIVE);
        assertThat(schedule.nextDueAt()).contains(
                MaterializationTestFixtures.NOW.plus(Duration.ofMinutes(10)));
    }

    @Test
    void setTargetLagKeepsSuspendedScheduleSuspended() {
        MaterializationId object = MaterializationTestFixtures.objectId("orders_dt");
        repository.putObject(active(object));
        repository.putSchedule(Schedule.scheduled(object,
                new TargetLag(Duration.ofMinutes(1)), MaterializationTestFixtures.NOW)
                .suspend());

        service().setTargetLag(new SetTargetLag(object,
                MaterializationTestFixtures.REQUESTER, new TargetLag(Duration.ofMinutes(10)),
                new CommandId("lag-3")));

        Schedule schedule = repository.findSchedule(object).orElseThrow();
        assertThat(schedule.state()).isEqualTo(ScheduleState.SUSPENDED);
        assertThat(schedule.targetLag())
                .contains(new TargetLag(Duration.ofMinutes(10)));
        assertThat(schedule.nextDueAt()).isEmpty();
    }

    @Test
    void resumeOfManualScheduleIsRejected() {
        MaterializationId object = MaterializationTestFixtures.objectId("orders_mv");
        repository.putObject(active(object));
        repository.putSchedule(Schedule.manual(object));

        assertThatThrownBy(() -> service().resume(new ResumeMaterialization(object,
                MaterializationTestFixtures.REQUESTER, new CommandId("resume-manual"))))
                .isInstanceOfSatisfying(MaterializationException.class, error -> {
                    assertThat(error.getMessage()).contains("no target lag to resume");
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.MATERIALIZATION_INVALID_STATE_TRANSITION);
                });
    }

    @Test
    void alteringDroppedObjectIsRejected() {
        MaterializationId object = MaterializationTestFixtures.objectId("orders_dt");
        MaterializationObject active = active(object);
        MaterializationObject dropping = active.transitionTo(
                ObjectState.DROPPING, active.revision(), MaterializationTestFixtures.NOW);
        repository.putObject(dropping.transitionTo(
                ObjectState.DROPPED, dropping.revision(), MaterializationTestFixtures.NOW));
        repository.putSchedule(Schedule.scheduled(object,
                new TargetLag(Duration.ofMinutes(1)), MaterializationTestFixtures.NOW));

        assertThatThrownBy(() -> service().suspend(new SuspendMaterialization(object,
                MaterializationTestFixtures.REQUESTER, new CommandId("suspend-dropped"))))
                .isInstanceOf(MaterializationException.class)
                .hasMessageContaining("is DROPPED");
    }

    private static MaterializationObject active(MaterializationId object) {
        return MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE,
                        MaterializationTestFixtures.INCARNATION,
                        MaterializationTestFixtures.DEFINER,
                        org.pangrova.materialization.api.enums.SecurityMode.DEFINER,
                        RefreshMode.FULL, Optional.empty(), MaterializationTestFixtures.NOW)
                .publish(MaterializationTestFixtures.GENERATION_ID, 0,
                        MaterializationTestFixtures.NOW);
    }

    private MaterializationService service() {
        Clock clock = () -> MaterializationTestFixtures.NOW;
        return new MaterializationService(new KernelPorts(
                repository, new EmptyCatalog(), new UnusedPlanner(), new UnusedExecution(),
                new MaterializationTestFixtures.RecordingPins(),
                new AllowAllAuthorizer(), (object, duration) -> {
                    throw new UnsupportedOperationException();
                }, (fence, now) -> {
                    throw new UnsupportedOperationException();
                }, verification -> {
                    throw new UnsupportedOperationException();
                }, MaterializationTestFixtures.extensions(), UUID::randomUUID, clock));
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

    private static final class UnusedPlanner implements DefinitionPlanner {
        @Override public String canonicalDefinitionSql(String sql) { return sql; }
        @Override
        public PlannedDefinition plan(PlanningRequest request) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class UnusedExecution implements ExecutionEngine {
        @Override
        public ExecutionResult execute(ExecutionRequest request) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class AllowAllAuthorizer
            implements org.pangrova.materialization.api.port.MaterializationAuthorizer {
        @Override
        public void requireCreate(MaterializationId object, MaterializationKind kind,
                Principal requester, Set<SourceRef> sources) {
        }

        @Override
        public void requireManage(MaterializationId object, Principal requester,
                org.pangrova.materialization.api.enums.MaterializationAction action) {
        }

        @Override
        public void requireRead(MaterializationId object, Principal requester) {
        }

        @Override
        public MaterializationWriteCapability issueWriteCapability(RefreshAttempt attempt,
                GenerationId generation) {
            throw new UnsupportedOperationException();
        }
    }
}
