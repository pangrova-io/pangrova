package org.pangrova.protocol.task.admission;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedInputWitnessReadContractTest {
    private static final WorkerExecutionIdentity WORKER = new WorkerExecutionIdentity(
            "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002");

    @Test
    void publicOutputSchemaIsDetachedFromTheAdmissionTemplate() {
        var detail = GeneratedInputWitnessReadContract.detail("private-witness", artifact());
        var schema = GeneratedInputWitnessReadContract.outputSchema();
        assertThat(schema).isEqualTo(detail.getOutputSchema()).isNotSameAs(detail.getOutputSchema());
        assertThat(GeneratedInputWitnessReadContract.outputSchema()).isEqualTo(schema).isNotSameAs(schema);
    }

    @Test
    void exactPrivateTaskAndCompleteArtifactRosterRoundTrip() {
        var original = artifact();
        var detail = GeneratedInputWitnessReadContract.detail("private-witness", original);
        var task = task(detail);
        assertThat(org.pangrova.protocol.substrait.SubstraitRelationLayout.rootSchema(
                GeneratedInputWitnessReadContract.plan(detail).getRelations(0).getRoot()))
                .isEqualTo(detail.getOutputSchema());
        var accepted = GeneratedInputWitnessAdmission.requireOriginal(task, "tenant", "test-user", WORKER, original);
        assertThat(accepted).isEqualTo(detail);
        assertThat(CanonicalTaskRequests.requiresOriginalWorkerPlacement(task)).isTrue();
        assertThat(detail.getOutputSchema().getNamesList()).containsExactly("source_object_id", "ordinal",
                "physical_position", "input_sha256", "input_present", "output_present");
        assertThat(accepted.getRowCount()).isEqualTo(1);
        assertThat(accepted.getObjectReadBytes()).isEqualTo(200);
    }

    @Test
    void canonicalLeafDoesNotGrantTaskAdmission() {
        var original = artifact();
        var detail = GeneratedInputWitnessReadContract.detail("private-witness", original);
        var unassigned = task(detail).toBuilder().clearAttempt().build();
        assertThat(GeneratedInputWitnessReadContract.directLeaf(unassigned.getSubstraitPlan())).contains(detail);
        assertThat(CanonicalTaskRequests.requiresOriginalWorkerPlacement(unassigned)).isTrue();
        assertThatThrownBy(() -> GeneratedInputWitnessAdmission.requireOriginal(unassigned,
                "tenant", "test-user", WORKER, original)).hasMessageContaining("execution-owner identity");
        var injected = task(detail).toBuilder();
        injected.getWorkerLocalGeneratedInputWitnessReadBuilder().setRowCount(detail.getRowCount());
        assertThatThrownBy(() -> GeneratedInputWitnessAdmission.requireOriginal(injected.build(),
                "tenant", "test-user", WORKER, original)).hasMessageContaining("Worker-local storage bindings");
    }

    @Test
    void unrelatedPlanIsNotAWitnessAndConflictingWitnessCannotBeReclassified() {
        assertThat(GeneratedInputWitnessReadContract.directLeaf(ByteString.EMPTY)).isEmpty();
        var original = artifact();
        var detail = GeneratedInputWitnessReadContract.detail("private-witness", original);
        var changed = GeneratedInputWitnessReadContract.plan(detail).toBuilder();
        changed.getRelationsBuilder(0).getRootBuilder().setNames(0, "other_source");
        var task = task(detail).toBuilder().setSubstraitPlan(changed.build().toByteString()).build();
        assertThatThrownBy(() -> CanonicalTaskRequests.requiresOriginalWorkerPlacement(task))
                .hasMessageContaining("canonical direct result leaf");
        assertThatThrownBy(() -> GeneratedInputWitnessAdmission.requireOriginal(task,
                "tenant", "test-user", WORKER, original)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsBindingSubstitutionAndIrrelevantTaskPrivileges() {
        var original = artifact();
        var task = task(GeneratedInputWitnessReadContract.detail("private-witness", original));
        for (var changed : java.util.List.of(
                task.toBuilder().setSecurity(task.getSecurity().toBuilder().setTenantId("foreign")).build(),
                task.toBuilder().setSecurity(task.getSecurity().toBuilder().setPrincipal("foreign")).build(),
                task.toBuilder().setAttempt(task.getAttempt().toBuilder().clearWorkerExecutionIdentity()).build(),
                task.toBuilder().setResourceGrant(task.getResourceGrant().toBuilder().setObjectStoreReadBytes(201)).build(),
                task.toBuilder().setResourceGrant(task.getResourceGrant().toBuilder().setFillKeys(2)).build(),
                task.toBuilder().setResourceGrant(task.getResourceGrant().toBuilder().setProviderAttempts(1)).build(),
                task.toBuilder().setResourceGrant(task.getResourceGrant().toBuilder().setObjectStoreWriteBytes(1)).build(),
                task.toBuilder().setExecutionOptions(task.getExecutionOptions().toBuilder()
                        .putSessionProperties("unsafe", "value")).build())) {
            assertThatThrownBy(() -> GeneratedInputWitnessAdmission.requireOriginal(changed,
                    "tenant", "test-user", WORKER, original)).isInstanceOf(IllegalArgumentException.class);
        }
        var other = PublishedGenerationBindingChecksum.sign(original.toBuilder().setGeneration("22".repeat(32)).build());
        assertThatThrownBy(() -> GeneratedInputWitnessAdmission.requireOriginal(task,
                "tenant", "test-user", WORKER, other)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesUnsignedOrMutatedArtifactAndWrongOutputSchema() {
        var original = artifact();
        var detail = GeneratedInputWitnessReadContract.detail("private-witness", original);
        assertThatThrownBy(() -> GeneratedInputWitnessReadContract.detail("private-witness",
                original.toBuilder().clearBindingChecksum().build())).hasMessageContaining("binding checksum");
        assertThatThrownBy(() -> GeneratedInputWitnessReadContract.plan(detail.toBuilder()
                .setObjectReadBytes(199).build())).hasMessageContaining("artifact extent");
        assertThatThrownBy(() -> GeneratedInputWitnessReadContract.plan(detail.toBuilder()
                .clearOutputSchema().build())).hasMessageContaining("canonical result schema");
        var forged = PublishedGenerationBindingChecksum.sign(original.toBuilder().setSplitObjects(0,
                original.getSplitObjects(0).toBuilder().setOpaqueUri("s3://foreign/object")).build());
        assertThatThrownBy(() -> GeneratedInputWitnessReadContract.detail("private-witness", forged))
                .hasMessageContaining("original qualified provider version");
    }

    private static TaskRequest task(org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail detail) {
        var task = CanonicalTaskRequestTestFixture.builder("proof-task", "proof-owner",
                TaskKind.TASK_KIND_READ, GeneratedInputWitnessReadContract.plan(detail).toByteArray());
        return task.setAttempt(task.getAttempt().toBuilder().setWorkerExecutionIdentity(WORKER.toProto()))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setDirectResultOutput(true))
                .setResourceGrant(task.getResourceGrant().toBuilder().setFillKeys(detail.getRowCount())
                        .setObjectStoreReadBytes(detail.getObjectReadBytes()).setShuffleBufferBytes(1024 * 1024)).build();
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
                .setSourceObjectId("source").setOpaqueUri("/tmp/original/" + role).setRowCount(1).setSizeBytes(100)
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT).setChecksum(digest()).build();
    }

    private static Checksum digest() {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(new byte[32])).build();
    }
}
