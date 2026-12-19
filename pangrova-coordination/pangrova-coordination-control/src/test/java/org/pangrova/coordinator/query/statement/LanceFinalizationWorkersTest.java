package org.pangrova.coordinator.query.statement;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.scheduler.api.enums.HealthState;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationWorkersTest {
    private static final int PRIVATE_PORT = 8443;

    @Test
    void selectionSkipsUnqualifiedPlainHttpAndAliasedPrivateListeners() {
        var producer = worker("p", "worker-a", PRIVATE_PORT, 1, 1);
        var alias = worker("alias", "worker-a", PRIVATE_PORT, 2, 2);
        var insecure = worker("plain", "worker-b", 0, 3, 3);
        var sameDomain = worker("clone", "worker-c", PRIVATE_PORT, 1, 4);
        var observer = worker("observer", "worker-d", PRIVATE_PORT, 4, 5);
        var workers = List.of(alias, observer, producer, insecure, sameDomain);
        var pair = LanceFinalizationWorkers.select(workers,
                (worker, role) -> role == LanceFinalizationRole.OBSERVER || worker == producer).orElseThrow();
        assertThat(pair.producer().worker().workerId()).isEqualTo("p");
        assertThat(pair.observer().origin().toString()).isEqualTo("https://worker-d:8443");
        assertThat(LanceFinalizationWorkers.select(workers,
                (worker, role) -> role == LanceFinalizationRole.PRODUCER && worker == producer)).isEmpty();
    }

    @Test
    void previouslySelectedRoleRequiresSameRegisteredIncarnationAndAddress() {
        var producer = worker("p", "worker-a", PRIVATE_PORT, 1, 1);
        var observer = worker("o", "worker-b", PRIVATE_PORT, 2, 2);
        var registered = List.of(producer, observer);
        var pair = LanceFinalizationWorkers.select(registered, (worker, role) -> true).orElseThrow();
        LanceFinalizationWorkers.requireCurrent(pair, registered, (worker, role) -> true);
        var restarted = worker("o", "worker-b", PRIVATE_PORT, 2, 3);
        var rebound = worker("o", "worker-c", PRIVATE_PORT, 2, 2);
        assertThatThrownBy(() -> LanceFinalizationWorkers.requireCurrent(pair, List.of(producer, restarted),
                (worker, role) -> true)).hasMessageContaining("registration has changed");
        assertThatThrownBy(() -> LanceFinalizationWorkers.requireCurrent(pair, List.of(producer, rebound),
                (worker, role) -> true)).hasMessageContaining("registration has changed");
        assertThatThrownBy(() -> LanceFinalizationWorkers.requireCurrent(pair, registered,
                (worker, role) -> role == LanceFinalizationRole.PRODUCER)).hasMessageContaining("uniquely registered Worker");
    }

    @Test
    void trustedEnrollmentsRequireSameLiveRoleAndHaveNoRestartFallback() {
        var producer = worker("producer", "worker-a", PRIVATE_PORT, 1, 1);
        var observer = worker("observer", "worker-b", PRIVATE_PORT, 2, 2);
        var live = new AtomicReference<>(List.of(producer, observer));
        var shared = Sha256Digests.sha256Hex(producer.capabilityInventory().toByteArray());
        var producerRole = new LanceFinalizationQualification(LanceFinalizationRole.PRODUCER, "a".repeat(64), shared);
        var observerRole = new LanceFinalizationQualification(LanceFinalizationRole.OBSERVER, "b".repeat(64), shared);
        var bindings = new LanceFinalizationPeerEnrollments(List.of(
                new LanceFinalizationPeerEnrollments.Enrollment(producer, producerRole, "c".repeat(64)),
                new LanceFinalizationPeerEnrollments.Enrollment(observer, observerRole, "d".repeat(64))), live::get);
        var pair = bindings.select().orElseThrow();
        bindings.requireCurrent(pair);
        assertThat(bindings.qualifies(producer, LanceFinalizationRole.OBSERVER)).isFalse();
        live.set(List.of(producer, worker("observer", "worker-b", PRIVATE_PORT, 2, 3)));
        assertThat(bindings.select()).isEmpty();
        assertThatThrownBy(() -> bindings.requireCurrent(pair)).hasMessageContaining("registered Worker");
    }

    @Test
    void mixedStorageRolesCannotPairForEitherProvider() {
        var producer = worker("producer", "worker-a", PRIVATE_PORT, 1, 1);
        var observer = worker("observer", "worker-b", PRIVATE_PORT, 2, 2);
        var shared = Sha256Digests.sha256Hex(producer.capabilityInventory().toByteArray());
        var s3Producer = new LanceFinalizationQualification(LanceFinalizationRole.PRODUCER, "a".repeat(64), shared,
                org.pangrova.common.enums.StorageType.S3);
        var ossObserver = new LanceFinalizationQualification(LanceFinalizationRole.OBSERVER, "b".repeat(64), shared,
                org.pangrova.common.enums.StorageType.OSS);
        var peers = new LanceFinalizationPeerEnrollments(List.of(
                new LanceFinalizationPeerEnrollments.Enrollment(producer, s3Producer, "c".repeat(64)),
                new LanceFinalizationPeerEnrollments.Enrollment(observer, ossObserver, "d".repeat(64))),
                () -> List.of(producer, observer));
        assertThat(peers.selectFor("s3://bucket/warehouse/table")).isEmpty();
        assertThat(peers.selectFor("oss://bucket/warehouse/table")).isEmpty();
    }

    @Test
    void indexedFinalizationCannotUseOrdinarySignedWorkerEnrollments() {
        var producer = worker("producer", "worker-a", PRIVATE_PORT, 1, 1);
        var observer = worker("observer", "worker-b", PRIVATE_PORT, 2, 2);
        var inventory = Sha256Digests.sha256Hex(producer.capabilityInventory().toByteArray());
        var s3 = "s3://bucket/warehouse/table";
        var signed = java.util.Set.of(LanceFinalizationQualification.BTREE_S3_COHORT);
        var indexedProducer = LanceFinalizationQualification.fromVerifiedCohorts(
                LanceFinalizationRole.PRODUCER, signed, "a".repeat(64), inventory);
        var indexedObserver = LanceFinalizationQualification.fromVerifiedCohorts(
                LanceFinalizationRole.OBSERVER, signed, "b".repeat(64), inventory);
        var ordinary = new LanceFinalizationQualification(LanceFinalizationRole.OBSERVER, "b".repeat(64), inventory);
        var first = new LanceFinalizationPeerEnrollments.Enrollment(producer, indexedProducer, "c".repeat(64));
        var mixed = new LanceFinalizationPeerEnrollments(List.of(first,
                new LanceFinalizationPeerEnrollments.Enrollment(observer, ordinary, "d".repeat(64))),
                () -> List.of(producer, observer));
        assertThat(mixed.selectFor(s3)).isEmpty();
        assertThat(mixed.selectFor(s3, true)).isEmpty();
        var qualified = new LanceFinalizationPeerEnrollments(List.of(first,
                new LanceFinalizationPeerEnrollments.Enrollment(observer, indexedObserver, "d".repeat(64))),
                () -> List.of(producer, observer));
        var pair = qualified.selectFor(s3, true).orElseThrow();
        qualified.requireCurrentFor(pair, s3, true);
        assertThatThrownBy(() -> qualified.requireCurrentFor(pair, s3, false))
                .hasMessageContaining("no longer the uniquely registered Worker");
        assertThatThrownBy(() -> mixed.requireCurrentFor(pair, s3, true))
                .hasMessageContaining("no longer the uniquely registered Worker");
        assertThat(qualified.selectFor(s3)).isEmpty();
        assertThat(qualified.selectFor("oss://bucket/warehouse/table", true)).isEmpty();
    }

    @Test
    void recordedPlannerRequiresItsIndependentCohortAndOriginalAdmission() {
        var planner = worker("planner", "worker-a", PRIVATE_PORT, 1, 1);
        var alternate = worker("other", "worker-b", PRIVATE_PORT, 2, 2);
        var live = new AtomicReference<>(List.of(planner, alternate));
        var inventory = Sha256Digests.sha256Hex(planner.capabilityInventory().toByteArray());
        assertThatThrownBy(() -> LanceRecordedPlanningQualification.fromVerifiedCohorts(
                java.util.Set.of(LanceFinalizationQualification.COHORT), "a".repeat(64), inventory))
                .hasMessageContaining("original Lance S3 SDK planning cohort");
        var qualification = LanceRecordedPlanningQualification.fromVerifiedCohorts(
                java.util.Set.of(LanceRecordedPlanningQualification.COHORT), "a".repeat(64), inventory);
        var peers = new LanceRecordedPlanningPeers(List.of(
                new LanceRecordedPlanningPeers.Enrollment(planner, qualification, "b".repeat(64))), live::get);
        assertThat(peers.qualifiesFor(planner, "s3://bucket/warehouse/table")).isTrue();
        assertThat(peers.qualifiesFor(planner, "oss://bucket/warehouse/table")).isFalse();
        var original = peers.requireOriginal(planner);
        assertThat(original.endpoint().toString())
                .isEqualTo("https://worker-a:8443/v1/task/maintenance/lance-recorded-planning");
        assertThatThrownBy(() -> peers.requireOriginal(alternate)).hasMessageContaining("no matching");
        live.set(List.of(worker("planner", "worker-a", PRIVATE_PORT, 1, 3), alternate));
        assertThatThrownBy(original.requireCurrent()::run).hasMessageContaining("not the active Worker");
    }

    @Test
    void preflightEnrollmentDoesNotNeedASyntheticWorkerOrTrustDifferentLiveRegistration() {
        var active = worker("planner", "worker-a", PRIVATE_PORT, 1, 1);
        var inventory = Sha256Digests.sha256Hex(active.capabilityInventory().toByteArray());
        var enrollment = new LanceCompactionPeerIdentity("planner", active.workerExecutionIdentity(),
                "worker-a", active.httpPort(), PRIVATE_PORT, inventory);
        var qualified = new LanceRecordedPlanningQualification("a".repeat(64), inventory);
        var live = new AtomicReference<List<WorkerInfo>>(List.of());
        var peers = new LanceRecordedPlanningPeers(List.of(
                new LanceRecordedPlanningPeers.Enrollment(enrollment, qualified, "b".repeat(64))), live::get);
        assertThatThrownBy(() -> peers.requireOriginal(active)).hasMessageContaining("not the active Worker");
        live.set(List.of(active));
        assertThat(peers.requireOriginal(active).workerId()).isEqualTo("planner");
        live.set(List.of(worker("planner", "worker-replaced", PRIVATE_PORT, 1, 1)));
        assertThatThrownBy(() -> peers.requireOriginal(active)).hasMessageContaining("not the active Worker");
        assertThatThrownBy(() -> new LanceRecordedPlanningPeers.Enrollment(enrollment,
                new LanceRecordedPlanningQualification("a".repeat(64), "0".repeat(64)), "b".repeat(64)))
                .hasMessageContaining("accepted inventory");
    }

    @Test
    void recordedPlanningJournalKeepsOneOriginalEventAcrossSameOwnerRetries() throws java.io.IOException {
        var planner = worker("planner", "worker-a", PRIVATE_PORT, 1, 1);
        var run = UUID.randomUUID();
        var locator = new org.pangrova.protocol.catalog.LanceRecordedPlanningCommand(1, run, "a".repeat(64));
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(run.toString(), "coordinator",
                "original", 7, Instant.ofEpochMilli(1), Instant.ofEpochMilli(1_000));
        var identity = org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                .setOwnerId(anchor.ownerId()).setOwnerIncarnation(anchor.ownerIncarnation())
                .setFencingToken(anchor.fencingToken()).build();
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder()
                .setQueryOrJobId(anchor.executionId()).setTaskId(locator.taskId()).setPlanEpoch(1).setFencingToken(1)
                .setControlEpoch(1).setExecutionOwner(identity)
                .setWorkerExecutionIdentity(planner.workerExecutionIdentity().toProto()).build();
        var first = LanceRecordedPlanningIssuance.freeze(locator, anchor, planner, attempt, 500);
        var retry = LanceRecordedPlanningIssuance.freeze(locator, anchor, planner, attempt, 500);
        assertThat(retry).isEqualTo(first);
        assertThat(first.event().workerId()).isEqualTo(planner.workerId());
        assertThat(first.event().issuance().workerHttpPort()).isEqualTo(planner.httpPort());
        locator.requireSeal(first.seal(), 500);
        var absent = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.closedWithoutOwner(first.seal());
        assertThatThrownBy(() -> LanceRecordedPlanningDispatch.requireJoined(first,
                org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult.drained(absent)))
                .hasMessageContaining("has not proven its release");
        var joined = absent.toBuilder()
                .setExecutionDrainState(org.pangrova.protocol.v2.ExecutionDrainState
                        .EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setError(absent.getError().toBuilder()
                        .setCode(org.pangrova.protocol.catalog.LanceRecordedPlanningCommand.JOINED_CODE)).build();
        assertThat(LanceRecordedPlanningDispatch.requireJoined(first,
                org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult.drained(joined))).isEqualTo(joined);
        var finalRole = org.pangrova.protocol.catalog.enums.LanceFinalizationRole.PRODUCER;
        var command = new org.pangrova.protocol.catalog.LanceCompactionFinalCommand(1, finalRole,
                run, "a".repeat(64), "b".repeat(32), "c".repeat(64));
        var other = worker("observer", "worker-b", PRIVATE_PORT, 2, 2);
        var finalGrant = new org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease(anchor, 1, 500,
                new org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Target(
                        planner.workerId(), planner.workerExecutionIdentity()),
                new org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Target(
                        other.workerId(), other.workerExecutionIdentity()), finalRole, 4096, 4096);
        var finalSeal = command.seal(attempt.toBuilder().setTaskId(command.taskId()).build(), finalGrant);
        var finalizationExit = joined.toBuilder().setAttempt(finalSeal.getAttempt()).setError(joined.getError()
                .toBuilder().setCode(org.pangrova.protocol.catalog.LanceCompactionFinalCommand.JOINED_CODE)).build();
        assertThatThrownBy(() -> LanceFinalizationTaskLifecycle.requireJoined(finalSeal,
                org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult.drained(joined)))
                .hasMessageContaining("has not proven its release");
        assertThat(LanceFinalizationTaskLifecycle.requireJoined(finalSeal,
                org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult.drained(finalizationExit)))
                .isEqualTo(finalizationExit);
        var restarted = worker("planner", "worker-a", PRIVATE_PORT, 1, 2);
        assertThatThrownBy(() -> LanceRecordedPlanningIssuance.freeze(locator, anchor, restarted, attempt, 500))
                .hasMessageContaining("exact admitted execution and Worker");
        assertThatThrownBy(() -> LanceRecordedPlanningIssuance.freeze(locator, anchor, planner, attempt, 1_001))
                .hasMessageContaining("exact admitted execution and Worker");
    }

    private static WorkerInfo worker(String id, String host, int port, long domain, long process) {
        return new WorkerInfo(id, host, 8080, 0, 0, HealthState.ACTIVE, MemoryPressure.NONE,
                0.1, 0, 4096, Instant.EPOCH, 0.9, null, 2, null, List.of(), null,
                TestWorkerInfoBuilder.canonicalInventory(), port, new WorkerExecutionIdentity(
                        new UUID(1, domain).toString(), new UUID(2, process).toString()));
    }
}
