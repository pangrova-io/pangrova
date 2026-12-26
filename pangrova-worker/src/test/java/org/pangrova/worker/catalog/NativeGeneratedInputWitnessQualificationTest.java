package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessVersionedRole;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.rest.task.GeneratedInputWitnessProofWire;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.admission.WorkerAdmissionFences;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeGeneratedInputWitnessQualificationTest {
    @Test
    void originalReadInjectsOnlyItsPrivateMarkerAndRejectsNetworkReplay(@TempDir Path temp) throws Exception {
        var fixture = fixture(temp);
        var confirmations = new AtomicInteger();
        var qualification = new NativeGeneratedInputWitnessQualification(fixture.fences().currentOwner(),
                (task, detail) -> {
                    confirmations.incrementAndGet();
                    return GeneratedInputWitnessProofWire.facts(detail);
                }, "tenant", fixture.root());
        var local = qualification.prepare(fixture.task());
        assertThat(confirmations.get()).isEqualTo(2);
        assertThat(local.hasWorkerLocalGeneratedInputWitnessRead()).isTrue();
        assertThat(local.getWorkerLocalGeneratedInputWitnessRead().getTaskSha256())
                .isEqualTo(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(fixture.task())));
        assertThat(local.getWorkerLocalGeneratedInputWitnessRead().getOriginalGenerationRoot())
                .isEqualTo(fixture.generation().toString());
        assertThat(local.toBuilder().clearWorkerLocalGeneratedInputWitnessRead().build()).isEqualTo(fixture.task());
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(local))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CanonicalTaskAdmissionSeals.digest(local))
                .isInstanceOf(IllegalArgumentException.class);

        var foreign = new NativeGeneratedInputWitnessQualification(fixture.fences().currentOwner(),
                (task, read) -> GeneratedInputWitnessProofWire.facts(read), "foreign", fixture.root());
        assertThatThrownBy(() -> foreign.prepare(fixture.task())).isInstanceOf(IllegalArgumentException.class);
        var detail = GeneratedInputWitnessReadContract.directLeaf(fixture.task().getSubstraitPlan()).orElseThrow();
        var proof = GeneratedInputWitnessProofWire.request(fixture.task(), detail);
        var good = GeneratedInputWitnessProofWire.reply(proof, GeneratedInputWitnessProofWire.facts(detail));
        assertThat(GeneratedInputWitnessProofWire.requireReply(proof, good)).isEqualTo(good.getGeneratedInputWitness());
        assertThatThrownBy(() -> GeneratedInputWitnessProofWire.requireReply(proof, good.toBuilder()
                .setRequestSha256(ByteString.copyFrom(new byte[32])).build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GeneratedInputWitnessProofWire.require(proof.toBuilder().setFileBytes(1).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsSymbolicLinkToAnOtherwiseValidArtifactRoot(@TempDir Path temp) throws Exception {
        var fixture = fixture(temp);
        var alias = Files.createSymbolicLink(temp.toRealPath().resolve("alias"), fixture.root());
        assertThatThrownBy(() -> new NativeGeneratedInputWitnessQualification(fixture.fences().currentOwner(),
                (task, detail) -> GeneratedInputWitnessProofWire.facts(detail), "tenant", alias))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("canonical original local directory");
    }

    @Test
    void wrongPathBudgetOrReadOwnerNeverGainsMarker(@TempDir Path temp) throws Exception {
        var fixture = fixture(temp);
        var qualification = new NativeGeneratedInputWitnessQualification(fixture.fences().currentOwner(),
                (task, detail) -> GeneratedInputWitnessProofWire.facts(detail), "tenant", fixture.root());
        var detail = GeneratedInputWitnessReadContract.directLeaf(fixture.task().getSubstraitPlan()).orElseThrow();
        var artifact = detail.getArtifact();
        var wrong = PublishedGenerationBindingChecksum.sign(artifact.toBuilder().setSplitObjects(0,
                artifact.getSplitObjects(0).toBuilder().setOpaqueUri(temp.resolve("outside.bin").toString())).build());
        var badPlan = GeneratedInputWitnessReadContract.plan(GeneratedInputWitnessReadContract.detail("proof", wrong));
        var pathTask = fixture.task().toBuilder().setSubstraitPlan(badPlan.toByteString())
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(badPlan.toByteArray())).build();
        assertThatThrownBy(() -> qualification.prepare(pathTask)).hasMessageContaining("local layout");
        Path originalPath = Path.of(artifact.getSplitObjects(0).getOpaqueUri());
        Path displaced = originalPath.resolveSibling("displaced.bin");
        Files.move(originalPath, displaced);
        Files.createSymbolicLink(originalPath, displaced);
        try {
            assertThatThrownBy(() -> qualification.prepare(fixture.task())).hasMessageContaining("local layout");
        } finally {
            Files.delete(originalPath);
            Files.move(displaced, originalPath);
        }
        var wrongProof = new NativeGeneratedInputWitnessQualification(fixture.fences().currentOwner(),
                (task, read) -> GeneratedInputWitnessProofWire.facts(read).toBuilder().setRowCount(2).build(),
                "tenant", fixture.root());
        assertThatThrownBy(() -> wrongProof.prepare(fixture.task())).hasMessageContaining("unconfirmed");
        assertThatThrownBy(() -> qualification.prepare(fixture.task().toBuilder().setResourceGrant(
                fixture.task().getResourceGrant().toBuilder().setObjectStoreReadBytes(detail.getObjectReadBytes() + 1))
                .build())).isInstanceOf(IllegalArgumentException.class);
        var expired = fixture.task().toBuilder().setDeadlineEpochMs(System.currentTimeMillis() - 1).build();
        assertThatThrownBy(() -> qualification.prepare(expired)).hasMessageContaining("expired");

        var confirmations = new AtomicInteger();
        var stale = new NativeGeneratedInputWitnessQualification(fixture.fences().currentOwner(), (task, read) -> {
            if (confirmations.incrementAndGet() == 2) {
                var replacement = task.getAttempt().getExecutionOwner().toBuilder().setOwnerIncarnation("replacement")
                        .setFencingToken(2).build();
                fixture.fences().verifyExecution(task.getAttempt().getQueryOrJobId(), replacement);
            }
            return GeneratedInputWitnessProofWire.facts(read);
        }, "tenant", fixture.root());
        assertThatThrownBy(() -> stale.prepare(fixture.task()))
                .isInstanceOf(org.pangrova.worker.exception.ExecutionOwnerFenceException.class);
    }

    @Test
    void s3ExactPairRequiresPrivateRoleAndHeldProofBeforeReadingCredentials(@TempDir Path temp) throws Exception {
        remoteExactPairRequiresPrivateRoleAndHeldProofBeforeReadingCredentials(temp, false);
    }

    @Test
    void ossExactPairRequiresPrivateRoleAndHeldProofBeforeReadingCredentials(@TempDir Path temp) throws Exception {
        remoteExactPairRequiresPrivateRoleAndHeldProofBeforeReadingCredentials(temp, true);
    }

    private void remoteExactPairRequiresPrivateRoleAndHeldProofBeforeReadingCredentials(Path temp, boolean oss)
            throws Exception {
        var fixture = fixture(temp);
        var old = GeneratedInputWitnessReadContract.directLeaf(fixture.task().getSubstraitPlan())
                .orElseThrow().getArtifact();
        String prefix = oss ? "oss://fixture-bucket/" : "s3://fixture-bucket/";
        String warehouse = prefix + "generated";
        String root = warehouse + "/v2/tenants/" + Sha256Digests.sha256Hex("tenant").substring(0, 32)
                + "/artifacts/" + old.getArtifactId() + "/generation-" + old.getGeneration();
        var location = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                oss ? StorageType.OSS : StorageType.S3, root,
                oss ? "https://oss-cn-hangzhou.aliyuncs.com" : "https://s3.us-east-1.amazonaws.com",
                oss ? "cn-hangzhou" : "us-east-1",
                Map.of("access-key-id", "fixture-key", "secret-access-key", "fixture-secret"), Map.of());
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("generated").setConnectorProvider("lance")
                .setCatalogIncarnationId("fixture").setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var scope = ByteString.copyFrom(HexFormat.of().parseHex(location.revisionScopeSha256()));
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root)
                .setRequireS3Version(!oss).setExactRevisionScopeSha256(scope)
                .setExactRevisionProvider(oss ? ExactObjectRevisionRef.Provider.PROVIDER_OSS
                        : ExactObjectRevisionRef.Provider.PROVIDER_UNSPECIFIED).build();
        var builder = old.toBuilder().setOriginalGeneratedValuesStorage(authority).clearSplitObjects();
        for (var object : old.getSplitObjectsList()) {
            String uri = root + "/attempt-" + "44".repeat(32) + "/" + object.getObjectRole() + "-"
                    + HexFormat.of().formatHex(object.getChecksum().getDigest().toByteArray()) + ".bin";
            builder.addSplitObjects(object.toBuilder().setOpaqueUri(uri).setS3VersionId(oss ? "" : "retained-version")
                    .setExactRevision(ExactObjectRevisionRef.newBuilder()
                            .setProvider(oss ? ExactObjectRevisionRef.Provider.PROVIDER_OSS
                                    : ExactObjectRevisionRef.Provider.PROVIDER_S3)
                            .setVersionId("retained-version").setScopeSha256(scope)
                            .setObjectKey(uri.substring(prefix.length()))
                            .setSizeBytes(object.getSizeBytes())));
        }
        var artifact = PublishedGenerationBindingChecksum.sign(builder.build());
        var plan = GeneratedInputWitnessReadContract.plan(GeneratedInputWitnessReadContract.detail("proof", artifact));
        var task = fixture.task().toBuilder().setSubstraitPlan(plan.toByteString())
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan.toByteArray())).build();
        var role = new GeneratedInputWitnessVersionedRole("worker", "tenant", "11".repeat(32), "22".repeat(32),
                6, (id, generation) -> authority);
        var credentialCalls = new AtomicInteger();
        var confirmations = new AtomicInteger();
        var qualifier = new NativeGeneratedInputWitnessQualification(fixture.fences().currentOwner(), (request, read) -> {
            confirmations.incrementAndGet();
            return GeneratedInputWitnessProofWire.facts(read);
        }, role, () -> {
            credentialCalls.incrementAndGet();
            return NativeGeneratedValuesReadQualification.readOnlyBinding("tenant", catalog, warehouse,
                    location.profile());
        });
        var prepared = qualifier.prepare(task);
        assertThat(confirmations.get()).isEqualTo(2);
        assertThat(credentialCalls.get()).isEqualTo(1);
        assertThat(prepared.getWorkerLocalStorageBindingsCount()).isEqualTo(1);
        assertThat(prepared.getWorkerLocalStorageBindings(0).hasOss()).isEqualTo(oss);
        assertThat(prepared.getWorkerLocalStorageBindings(0).hasS3()).isEqualTo(!oss);
        assertThat(prepared.getWorkerLocalGeneratedInputWitnessRead().getOriginalRemoteScopeSha256()).isEqualTo(scope);
        assertThat(prepared.getWorkerLocalGeneratedInputWitnessRead().getOriginalGenerationRoot()).isEqualTo(root);
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(prepared))
                .isInstanceOf(IllegalArgumentException.class);
        var wrong = new NativeGeneratedInputWitnessQualification(fixture.fences().currentOwner(),
                (request, read) -> GeneratedInputWitnessProofWire.facts(read), "tenant", fixture.root());
        assertThatThrownBy(() -> wrong.prepare(task)).hasMessageContaining("storage role");
        var tooSmall = new GeneratedInputWitnessVersionedRole("worker", "tenant", "11".repeat(32), "22".repeat(32),
                5, (id, generation) -> authority);
        assertThatThrownBy(() -> tooSmall.requireArtifact(artifact)).hasMessageContaining("scope");
        var unconfirmed = new NativeGeneratedInputWitnessQualification(fixture.fences().currentOwner(),
                (request, read) -> GeneratedInputWitnessProofWire.facts(read).toBuilder().setRowCount(2).build(),
                role, () -> { throw new AssertionError("Credentials cannot resolve before held proof"); });
        assertThatThrownBy(() -> unconfirmed.prepare(task)).hasMessageContaining("unconfirmed");
        var missingVersion = PublishedGenerationBindingChecksum.sign(artifact.toBuilder().setSplitObjects(0,
                artifact.getSplitObjects(0).toBuilder().clearExactRevision()).build());
        assertThatThrownBy(() -> role.requireArtifact(missingVersion)).isInstanceOf(IllegalArgumentException.class);
    }

    private record Fixture(WorkerAdmissionFences fences, Path root, Path generation, TaskRequest task) {}

    private static Fixture fixture(Path temp) throws Exception {
        var root = Files.createDirectory(temp.resolve("generated")).toRealPath();
        var process = ProcessIncarnationStore.open(Files.createDirectory(temp.resolve("owner")));
        var fences = new WorkerAdmissionFences(process);
        fences.observeEpoch(1L);
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                .setOwnerIncarnation("incarnation").setFencingToken(1).build();
        fences.verifyExecution("proof-owner", owner);
        String id = "generated-values-" + "1".repeat(64);
        String generationId = "2".repeat(64);
        String tenant = Sha256Digests.sha256Hex("tenant").substring(0, 32);
        var generation = Files.createDirectories(root.resolve("v2/tenants").resolve(tenant)
                .resolve("artifacts").resolve(id).resolve("generation-" + generationId));
        var artifact = PublishedGenerationBindingChecksum.sign(ArtifactBinding.newBuilder()
                .setArtifactId(id).setArtifactType("GENERATED_COLUMN_VALUES").setGeneration(generationId)
                .setSourceId("table").setSourceSnapshot("42").setReadEpoch("00".repeat(32))
                .setManifestChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32])))
                .addProperties(org.pangrova.protocol.v2.NamedValue.newBuilder().setName("vector_dimension")
                        .setValue(org.pangrova.protocol.v2.TypedValue.newBuilder().setInt64Value(2)))
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .addSplitObjects(localObject(generation, "GENERATED_VALUES", 0))
                .addSplitObjects(localObject(generation, "ROW_LOCATORS", 1)).build());
        var detail = GeneratedInputWitnessReadContract.detail("proof", artifact);
        var plan = GeneratedInputWitnessReadContract.plan(detail);
        var task = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setAttempt(
                TaskAttemptId.newBuilder().setTaskId("proof-task").setQueryOrJobId("proof-owner").setPlanEpoch(1)
                        .setControlEpoch(1L).setFencingToken(1L << 32 | 1).setExecutionOwner(owner)
                        .setWorkerExecutionIdentity(fences.currentOwner().workerExecutionIdentity().toProto()))
                .setTaskKind(TaskKind.TASK_KIND_READ).setSecurity(SecurityContext.newBuilder()
                        .setTenantId("tenant").setPrincipal("user"))
                .setSubstraitPlan(plan.toByteString()).setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan.toByteArray()))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("proof-grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1024 * 1024).setShuffleBufferBytes(1024 * 1024)
                        .setObjectStoreReadBytes(detail.getObjectReadBytes()).setFillKeys(detail.getRowCount()))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setDirectResultOutput(true))
                .setDeadlineEpochMs(System.currentTimeMillis() + 30_000).build();
        return new Fixture(fences, root, generation, task);
    }

    private static ArtifactObject localObject(Path root, String role, int ordinal) throws Exception {
        byte[] data = new byte[]{(byte) ordinal, 1, 2};
        var digest = ProtocolChecksums.sha256(data);
        var path = root.resolve(role + "-" + Sha256Digests.sha256Hex(data) + ".bin");
        Files.write(path, data);
        return ArtifactObject.newBuilder().setObjectId(role).setObjectRole(role).setOrdinal(ordinal)
                .setSourceObjectId("source").setOpaqueUri(path.toString()).setSizeBytes(data.length).setRowCount(1)
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT).setChecksum(digest).build();
    }
}
