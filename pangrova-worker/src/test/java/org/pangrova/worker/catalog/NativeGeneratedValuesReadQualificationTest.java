package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.admission.WorkerAdmissionFences;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeGeneratedValuesReadQualificationTest {
    private static final String WAREHOUSE = "s3://fixture-bucket/generated";
    private static final String ENDPOINT = "https://s3.us-east-1.amazonaws.com";
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("generated").setConnectorProvider("lance").setCatalogIncarnationId("fixture")
            .setCatalogRevision(1).setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();

    @Test
    void distinctOriginalOverlaysCannotMultiplyOneWorkerRoleMaximum(@TempDir Path root) throws Exception {
        var fences = new WorkerAdmissionFences(ProcessIncarnationStore.open(Files.createDirectory(root.resolve("owner"))),
                () -> true);
        fences.observeEpoch(1);
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                .setOwnerIncarnation("incarnation").setFencingToken(1).build();
        fences.verifyExecution("query", owner);
        var first = artifact("2");
        var second = artifact("3");
        var original = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setAttempt(
                TaskAttemptId.newBuilder().setTaskId("task").setQueryOrJobId("query").setPlanEpoch(1)
                        .setControlEpoch(1).setFencingToken(1L << 32 | 1).setExecutionOwner(owner)
                        .setWorkerExecutionIdentity(fences.currentOwner().workerExecutionIdentity().toProto()))
                .setTaskKind(TaskKind.TASK_KIND_READ).setSecurity(SecurityContext.newBuilder()
                        .setTenantId("tenant").setPrincipal("user"))
                .setSubstraitPlan(ByteString.copyFrom(new byte[]{1}))
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(new byte[]{1}))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1024 * 1024).setObjectStoreReadBytes(400).setFillKeys(2))
                .setDeadlineEpochMs(System.currentTimeMillis() + 30_000)
                .addOperatorBindings(operator("first", first)).build();
        var credentialCalls = new AtomicInteger();
        var qualifier = qualifier(fences, 256, credentialCalls);
        assertThat(qualifier.appendTo(original, original).getWorkerLocalStorageBindings(0)
                .getQualifiedGeneratedValuesReadsCount()).isOne();
        var duplicated = original.toBuilder().addOperatorBindings(operator("second", first)).build();
        assertThat(qualifier.appendTo(duplicated, duplicated).getWorkerLocalStorageBindings(0)
                .getQualifiedGeneratedValuesReadsCount()).isEqualTo(2);
        var distinct = original.toBuilder().addOperatorBindings(operator("second", second)).build();
        credentialCalls.set(0);
        assertThatThrownBy(() -> qualifier.appendTo(distinct, distinct)).isInstanceOf(IllegalArgumentException.class);
        assertThat(credentialCalls).hasValue(0);
        var wider = qualifier(fences, 400, credentialCalls);
        var lowGrant = distinct.toBuilder().setResourceGrant(distinct.getResourceGrant().toBuilder()
                .setObjectStoreReadBytes(399)).build();
        assertThatThrownBy(() -> wider.appendTo(lowGrant, lowGrant)).isInstanceOf(IllegalArgumentException.class);
        assertThat(credentialCalls).hasValue(0);
        var permitted = wider.appendTo(distinct, distinct);
        assertThat(permitted.getWorkerLocalStorageBindings(0).getQualifiedGeneratedValuesReadsCount()).isEqualTo(2);
        assertThat(permitted.toBuilder().clearWorkerLocalStorageBindings().build()).isEqualTo(distinct);
    }

    private static NativeGeneratedValuesReadQualification qualifier(WorkerAdmissionFences fences, long maximum,
            AtomicInteger credentials) {
        return new NativeGeneratedValuesReadQualification(fences.currentOwner(), (task, node) -> {
            var authority = task.getOperatorBindingsList().stream().filter(op -> op.getPlanNodeId().equals(node))
                    .findFirst().orElseThrow().getArtifacts(0).getOriginalGeneratedValuesStorage();
            return new NativeGeneratedValuesReadQualification.OriginalRead("tenant", authority, maximum, () -> {
                credentials.incrementAndGet();
                return NativeGeneratedValuesReadQualification.readOnlyBinding("tenant", CATALOG, WAREHOUSE,
                        location(WAREHOUSE).profile());
            });
        });
    }

    private static OperatorBinding operator(String node, ArtifactBinding artifact) {
        return OperatorBinding.newBuilder().setPlanNodeId(node)
                .setCapability(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef()).addArtifacts(artifact)
                .setResources(OperatorResourceRequirement.newBuilder().setObjectStoreReadBytes(200).setFillKeys(1))
                .build();
    }

    private static ArtifactBinding artifact(String identity) {
        String id = "generated-values-" + identity.repeat(64);
        String generation = "a".repeat(64);
        String root = WAREHOUSE + "/v2/tenants/" + Sha256Digests.sha256Hex("tenant").substring(0, 32)
                + "/artifacts/" + id + "/generation-" + generation;
        var scope = ByteString.copyFrom(HexFormat.of().parseHex(location(root).revisionScopeSha256()));
        var authority = ArtifactStorageAuthority.newBuilder().setRootUri(root).setCatalog(CATALOG)
                .setRequireS3Version(true).setExactRevisionScopeSha256(scope).build();
        return PublishedGenerationBindingChecksum.sign(ArtifactBinding.newBuilder().setArtifactId(id)
                .setGeneration(generation).setArtifactType("GENERATED_COLUMN_VALUES").setSourceId("source")
                .setSourceSnapshot("42").setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setOriginalGeneratedValuesStorage(authority)
                .addSplitObjects(object(root, scope, "GENERATED_VALUES", 0))
                .addSplitObjects(object(root, scope, "ROW_LOCATORS", 1)).build());
    }

    private static ArtifactObject object(String root, ByteString scope, String role, int ordinal) {
        byte[] bytes = {(byte) ordinal, 1, 2};
        String uri = root + "/attempt-" + "4".repeat(64) + "/" + role + "-"
                + Sha256Digests.sha256Hex(bytes) + ".bin";
        return ArtifactObject.newBuilder().setObjectId(role).setObjectRole(role).setOrdinal(ordinal)
                .setSourceObjectId("source-object").setOpaqueUri(uri).setSizeBytes(100).setRowCount(1)
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT)
                .setChecksum(ProtocolChecksums.sha256(bytes)).setS3VersionId("original")
                .setExactRevision(ExactObjectRevisionRef.newBuilder().setProvider(ExactObjectRevisionRef.Provider.PROVIDER_S3)
                        .setScopeSha256(scope).setObjectKey(uri.substring("s3://fixture-bucket/".length()))
                        .setVersionId("original").setSizeBytes(100)).build();
    }

    private static ObjectLocation location(String root) {
        return ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, StorageType.S3,
                root, ENDPOINT, "us-east-1", Map.of("access-key-id", "fixture-key", "secret-access-key", "fixture-secret"),
                Map.of());
    }
}
