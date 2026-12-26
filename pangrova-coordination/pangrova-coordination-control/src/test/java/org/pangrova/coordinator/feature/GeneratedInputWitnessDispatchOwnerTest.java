package org.pangrova.coordinator.feature;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessReadRole;
import org.pangrova.protocol.rest.task.GeneratedInputWitnessProofWire;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Clock;
import java.time.Instant;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedInputWitnessDispatchOwnerTest {
    @Test
    void originalLeafFactoryBindsItsOwnExactGrantWithoutAnUntrustedOperator() {
        Instant now = Instant.now();
        var session = new QuerySession("child", Map.of("unrelated", "must-not-enter-native"),
                new UserIdentity("trainer", Set.of(), Map.of(), now), "tenant", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()),
                Map.of(), false, OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        var anchor = new ExecutionAnchor("child", "coordinator", "incarnation", 3, now, now.plusSeconds(60));
        var detail = GeneratedInputWitnessReadContract.detail("original", artifact());
        var offered = StageResourceGrant.newBuilder().setGrantId("original-budget").setCpuSlots(2)
                .setNativeMemoryBytes(1024 * 1024).setObjectStoreReadBytes(1000).setObjectStoreWriteBytes(999)
                .setShuffleBufferBytes(1024).setShuffleSendBytes(999).setShuffleReceiveBytes(999)
                .setProviderConcurrency(8).setProviderItems(100).setProviderAttempts(100)
                .setProviderRequestBytes(1000).setProviderResponseBytes(1000).setMediaBytes(1000).build();
        var task = GeneratedInputWitnessDispatchOwner.task(session, anchor, detail, offered,
                now.plusSeconds(30).toEpochMilli(), now).taskRequest();
        assertThat(GeneratedInputWitnessReadContract.directLeaf(task.getSubstraitPlan())).contains(detail);
        assertThat(task.getResourceGrant().getFillKeys()).isEqualTo(2);
        assertThat(task.getResourceGrant().getObjectStoreReadBytes()).isEqualTo(200);
        assertThat(task.getResourceGrant().getObjectStoreWriteBytes()).isZero();
        assertThat(task.getResourceGrant().getProviderConcurrency()).isZero();
        assertThat(task.getResourceGrant().getMediaBytes()).isZero();
        assertThat(task.getResourceGrant().getShuffleSendBytes()).isZero();
        assertThat(task.getResourceGrant().getShuffleReceiveBytes()).isZero();
        assertThat(task.getExecutionOptions().getSessionPropertiesMap()).isEmpty();
        assertThat(task.getExecutionOptions().getDirectResultOutput()).isTrue();
        assertThat(task.getOperatorBindingsCount()).isZero();
        assertThat(task.getSplitsCount()).isZero();
        assertThat(task.getAttempt().getExecutionOwner().getFencingToken()).isEqualTo(3);
    }

    @Test
    void onlyEnteredSourceFreeWitnessMayUseOriginalHeldCustodyProof(@TempDir Path root) {
        Instant now = Instant.now();
        var worker = TestWorkerInfoBuilder.active("worker", "localhost", 8001, 8002);
        var foreign = TestWorkerInfoBuilder.active("foreign", "localhost", 8003, 8004);
        var role = new GeneratedInputWitnessReadRole("worker", "tenant", root, "11".repeat(32),
                Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()));
        var tracker = new CoordinatorTaskTracker();
        var state = new QueryStateMachine();
        TaskDispatcher transport = (request, target) -> { throw new AssertionError("No transport in tracker test"); };
        var owner = new GeneratedInputWitnessDispatchOwner(() -> {
            throw new AssertionError("No placement");
        }, () -> transport, new DispatchCanceller(transport, tracker), tracker, ignored -> {}, role, Clock.systemUTC());
        var detail = GeneratedInputWitnessReadContract.detail("original", artifact());
        var template = org.pangrova.coordinator.CanonicalTaskRequestTestFixture.builder("task", "child", 0, 0,
                org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ,
                GeneratedInputWitnessReadContract.plan(detail).toByteArray());
        var task = template.setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                .setGrantId("task:grant").setCpuSlots(2).setNativeMemoryBytes(1_048_576)
                .setObjectStoreReadBytes(detail.getObjectReadBytes()).setFillKeys(detail.getRowCount())
                .setShuffleBufferBytes(1024))
                .setExecutionOptions(org.pangrova.protocol.v2.TaskExecutionOptions.newBuilder().setDirectResultOutput(true))
                .setDeadlineEpochMs(now.plusSeconds(60).toEpochMilli()).build();
        var bound = transport.bindWorkerIdentity(SubmitTaskRequest.from(task), worker);
        var retained = bound.taskRequest();
        var wire = GeneratedInputWitnessProofWire.request(retained, detail);
        tracker.openQueryIssuance("child");
        tracker.prepareTaskDispatch(bound, worker);
        assertThat(tracker.enteredGeneratedWitnessReadTarget("child", "task")).isNull();
        assertThatThrownBy(() -> owner.prove(worker.workerExecutionIdentity(), wire, retained))
                .isInstanceOf(IllegalStateException.class);
        tracker.enterTaskDispatch(bound);
        assertThat(tracker.enteredRetainedReadTarget("child", "task")).isNull();
        assertThat(tracker.enteredGeneratedWitnessReadTarget("wrong", "task")).isNull();
        assertThat(tracker.enteredGeneratedWitnessReadTarget("child", "task")).isNotNull();
        var current = new AtomicBoolean(true);
        var checks = new AtomicInteger();
        var source = new GeneratedInputWitnessDispatchOwner.SourceHold() {
            @Override public void retain(String child) {}
            @Override public void requireCurrent() {
                checks.incrementAndGet();
                if (!current.get()) throw new IllegalStateException("Original generation pin was lost");
            }
        };
        owner.enterHeld("child", state, bound, worker, detail, source);
        assertThat(GeneratedInputWitnessProofWire.requireReply(wire,
                owner.prove(worker.workerExecutionIdentity(), wire, retained)))
                .isEqualTo(GeneratedInputWitnessProofWire.facts(detail));
        assertThat(checks.get()).isGreaterThan(1);
        assertThatThrownBy(() -> owner.prove(foreign.workerExecutionIdentity(), wire, retained))
                .isInstanceOf(IllegalStateException.class);
        current.set(false);
        assertThatThrownBy(() -> owner.prove(worker.workerExecutionIdentity(), wire, retained))
                .hasMessage("Original generation pin was lost");
    }

    @Test
    void originalResultMustBeAtItsRegisteredTlsWorkerEndpoint() {
        var worker = TestWorkerInfoBuilder.withResultServerPort("worker", "localhost", 8001, 8002, 8002);
        GeneratedInputWitnessDispatchOwner.requireOriginalEndpoint(worker,
                new org.pangrova.common.client.result.ResultEndpoint("localhost", 8002, "ticket", "grpc+tls"));
        for (var foreign : java.util.List.of(
                new org.pangrova.common.client.result.ResultEndpoint("foreign", 8002, "ticket", "grpc+tls"),
                new org.pangrova.common.client.result.ResultEndpoint("localhost", 8003, "ticket", "grpc+tls"),
                new org.pangrova.common.client.result.ResultEndpoint("localhost", 8002, "ticket", "grpc"))) {
            assertThatThrownBy(() -> GeneratedInputWitnessDispatchOwner.requireOriginalEndpoint(worker, foreign))
                    .hasMessageContaining("registered authenticated Worker");
        }
    }

    private static ArtifactBinding artifact() {
        return PublishedGenerationBindingChecksum.sign(ArtifactBinding.newBuilder()
                .setArtifactId("artifact").setArtifactType("GENERATED_COLUMN_VALUES").setGeneration("11".repeat(32))
                .setSourceId("table").setSourceSnapshot("42").setReadEpoch("00".repeat(32)).setManifestChecksum(digest())
                .addProperties(org.pangrova.protocol.v2.NamedValue.newBuilder().setName("vector_dimension")
                        .setValue(org.pangrova.protocol.v2.TypedValue.newBuilder().setInt64Value(2)))
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .addSplitObjects(object("GENERATED_VALUES", 0)).addSplitObjects(object("ROW_LOCATORS", 1)).build());
    }

    private static ArtifactObject object(String role, int ordinal) {
        return ArtifactObject.newBuilder().setObjectId(role).setObjectRole(role).setOrdinal(ordinal)
                .setSourceObjectId("source").setOpaqueUri("/tmp/original/" + role).setRowCount(2).setSizeBytes(100)
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT).setChecksum(digest()).build();
    }

    private static Checksum digest() {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(new byte[32])).build();
    }
}
