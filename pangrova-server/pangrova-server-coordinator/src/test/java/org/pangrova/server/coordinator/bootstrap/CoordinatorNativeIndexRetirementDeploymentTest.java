package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.generation.submission.GenerationStageGraphFactory;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredPublication;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorNativeIndexRetirementDeploymentTest {
    @TempDir
    Path root;

    @Test
    void noDefaultOrIncompleteStartup() throws Exception {
        assertThat(CoordinatorNativeIndexRetirementDeployment.load(new String[0], null)).isEmpty();
        assertThatIllegalArgumentException().isThrownBy(() -> CoordinatorNativeIndexRetirementDeployment.load(
                new String[] {"--native-index-retirement-settings", root.resolve("settings").toString()}, null));
    }

    @Test
    void signedStartupBindsCredentialReferenceAndDoesNotOpenItBeforeUse() throws Exception {
        var fixture = fixture();
        var deployment = CoordinatorNativeIndexRetirementDeployment.load(fixture.args(), fixture.coordinator())
                .orElseThrow();
        assertThat(deployment.geometry().root()).isEqualTo("s3://fixture-bucket/index");
        var lookups = new java.util.concurrent.atomic.AtomicInteger();
        org.pangrova.security.api.secret.SecretResolver resolver = reference -> {
            assertThat(reference.key()).isEqualTo("retirement");
            assertThat(reference.tenantId()).isEqualTo("tenant");
            lookups.incrementAndGet();
            return "{\"access-key-id\":\"fixture-only\",\"secret-access-key\":\"fixture-only\"}";
        };
        assertThatIllegalArgumentException().isThrownBy(() -> deployment.resolveCredential("env://writer", resolver));
        assertThat(lookups).hasValue(0);
        assertThat(deployment.resolveCredential("env://retirement", resolver))
                .containsEntry("access-key-id", "fixture-only");
        assertThat(lookups).hasValue(1);

        // A changed credential reference requires new evidence, even with identical artifacts and storage.
        Files.writeString(fixture.settings(), Files.readString(fixture.settings()).replace(
                "\"env://retirement\"", "\"env://output-writer\""));
        assertThatIllegalArgumentException().isThrownBy(() -> CoordinatorNativeIndexRetirementDeployment.load(
                fixture.args(), fixture.coordinator())).withMessageContaining("independent storage qualification");
    }

    @Test
    void retirementRejectsDifferentRecordedAttemptBeforeReadingCredentials() throws Exception {
        var fixture = fixture();
        var deployment = CoordinatorNativeIndexRetirementDeployment.load(fixture.args(), fixture.coordinator())
                .orElseThrow();
        String tenantScope = Sha256Digests.sha256Hex("tenant").substring(0, 32);
        String rootUri = deployment.geometry().root() + "/v2/tenants/" + tenantScope + "/artifacts/index-fixture";
        String jobId = NativeIndexDeploymentInputs.requireOriginalJobId(
                deployment.geometry().root(), "tenant", "index-fixture", "7", rootUri + "/attempt-a/generation-7");
        String source = "catalog.schema.items";
        var job = new org.pangrova.generation.api.job.GenerationJob("tenant", jobId, "index-fixture", "TEXT_INDEX", "7",
                source, "snapshot", org.pangrova.generation.api.enums.GenerationExecutionKind.BUILD,
                org.pangrova.generation.api.dependency.GenerationDependencySet.sourceSnapshot(source, "snapshot"),
                org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy.FORBID,
                rootUri + "/attempt-b/generation-7", "test-format", 1, 0, "a".repeat(64), "test-writer", "",
                "idempotency", 1, 1, org.pangrova.generation.api.enums.GenerationJobState.PUBLISHED, 1,
                Instant.EPOCH, Instant.EPOCH, Instant.EPOCH);
        var storeType = org.pangrova.persistence.generation.api.job.GenerationJobStore.class;
        var store = storeType.cast(java.lang.reflect.Proxy.newProxyInstance(storeType.getClassLoader(),
                new Class<?>[] {storeType}, (proxy, method, args) -> {
                    if (method.getName().equals("findJob") && List.of(args).equals(List.of("tenant", jobId))) {
                        return java.util.Optional.of(job);
                    }
                    throw new AssertionError("Mismatched original attempt must not reach dispatch");
                }));
        var owner = new TrustedNativeIndexRetirement(store, deployment.proof(), deployment.geometry(),
                deployment.credentialRef(), reference -> {
                    throw new AssertionError("Mismatched original attempt must not open credentials");
                });
        var published = new org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredPublication(
                "tenant", "index-fixture", 7, "pin", jobId, source, "snapshot", "b".repeat(64));
        assertThatThrownBy(() -> owner.requireOriginal(published)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("original qualified publication route");
    }

    @Test
    void retirementResolvesIndependentCredentialFromExactOriginalDispatch() throws Exception {
        var fixture = fixture();
        var deployment = CoordinatorNativeIndexRetirementDeployment.load(fixture.args(), fixture.coordinator())
                .orElseThrow();
        var geometry = deployment.geometry();
        String tenant = geometry.tenant();
        String tenantScope = Sha256Digests.sha256Hex(tenant).substring(0, 32);
        String uri = geometry.root() + "/v2/tenants/" + tenantScope + "/artifacts/index-fixture/attempt-a/generation-7";
        String jobId = NativeIndexDeploymentInputs.requireOriginalJobId(
                geometry.root(), tenant, "index-fixture", "7", uri);
        String source = "catalog.schema.items";
        var format = BuiltInCapabilityCatalog.bm25ArtifactFormat();
        var dependencies = GenerationDependencySet.sourceSnapshot(source, "snapshot");
        var job = new GenerationJob(tenant, jobId, "index-fixture", "TEXT_INDEX", "7", source, "snapshot",
                GenerationExecutionKind.BUILD, dependencies, GenerationEmptyPartitionPolicy.FORBID, uri,
                format.getFormatId(), format.getMajorVersion(), format.getMinorVersion(),
                java.util.HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()), format.getWriterBuildId(),
                "", "idempotency", 1, 1, GenerationJobState.PUBLISHED, 1, Instant.EPOCH, Instant.EPOCH, Instant.EPOCH);
        var original = ArtifactWriteBinding.newBuilder().setArtifactId(job.artifactId())
                .setArtifactType(job.artifactType())
                .setGeneration("7").setSourceId(source).setSourceSnapshot("snapshot").setStagingUri(uri)
                .setFormat(format).setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setExecutionKind(org.pangrova.protocol.v2.ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD)
                .setEmptyPartitionPolicy(org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                        .ARTIFACT_EMPTY_PARTITION_POLICY_FORBID)
                .addDependencies(ArtifactDependency.newBuilder().setKind("SOURCE_SNAPSHOT")
                        .setId(source).setVersion("snapshot"))
                .setDependencySetChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(java.util.HexFormat.of().parseHex(dependencies.sha256()))))
                .setStorageAuthority(geometry.authorityFor(uri)).build();
        var requested = new java.util.concurrent.atomic.AtomicReference<>(original);
        var store = GenerationJobStore.class.cast(java.lang.reflect.Proxy.newProxyInstance(
                GenerationJobStore.class.getClassLoader(), new Class<?>[] {GenerationJobStore.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "findJob" -> java.util.Optional.of(job);
                    case "findDispatchSpec" -> java.util.Optional.of(dispatch(job, requested.get()));
                    default -> throw new AssertionError("Retirement route must not mutate its original store");
                }));
        var resolved = new java.util.concurrent.atomic.AtomicInteger();
        var owner = new TrustedNativeIndexRetirement(store, deployment.proof(), geometry, deployment.credentialRef(),
                reference -> {
                    assertThat(reference).isEqualTo("env://retirement");
                    resolved.incrementAndGet();
                    return Map.of("access-key-id", "fixture-only", "secret-access-key", "fixture-only");
                });
        assertThat(owner.tenantId()).isEqualTo(tenant);
        var otherTenant = new NativeRetiredPublication("different-tenant", job.artifactId(), 7, "pin", jobId,
                source, "snapshot", "b".repeat(64));
        assertThatThrownBy(() -> owner.requireOriginal(otherTenant)).isInstanceOf(IllegalStateException.class);
        assertThat(resolved).hasValue(0);
        var publication = new NativeRetiredPublication(tenant, job.artifactId(), 7, "pin", jobId,
                source, "snapshot", "b".repeat(64));
        var location = owner.requireOriginal(publication);
        assertThat(location.profile().prefix()).endsWith("/attempt-a/generation-7");
        assertThat(resolved).hasValue(1);
        requested.set(original.toBuilder().setStorageAuthority(
                geometry.authorityFor(uri.replace("attempt-a", "attempt-b"))).build());
        assertThatThrownBy(() -> owner.requireOriginal(publication)).isInstanceOf(IllegalStateException.class);
        assertThat(resolved).hasValue(1);
    }

    private static GenerationDispatchSpec dispatch(GenerationJob job, ArtifactWriteBinding output) {
        var operator = OperatorBinding.newBuilder().setPlanNodeId("index-build").setOutputArtifact(output)
                .setCapability(BuiltInCapabilityCatalog.bm25ArtifactBuildPlanRef());
        var wire = OperatorBindingSet.newBuilder().addBindings(operator).build();
        var graph = GenerationStageGraphFactory.forArtifactPages(
                new byte[] {1}, wire.toByteArray(), List.of(), List.of());
        var table = new QualifiedTableName("catalog", "schema", "items");
        return GenerationDispatchSpecFactory.create(job.jobId(), graph, job.tenantId(), "fixture",
                DeferredAuthorizationScope.raw(table, Set.of("text"), table),
                new GenerationDispatchSpec.ResourceGrant(1, 1, 1, 1));
    }

    @Test
    void queryReaderUsesOnlyTheLiveEnrolledIdentityAndQualifiedGeneration() throws Exception {
        var geometry = geometry();
        var inventory = ActualNativeCatalogue.inventory();
        var identity = new WorkerExecutionIdentity("565c48b8-9cc4-4d11-96fc-b77bc2bb1515",
                "595c48b8-9cc4-4d11-96fc-b77bc2bb1515");
        String cohort = "NATIVE_INDEX:VERSIONED_READ_V1:" + NativeIndexDeploymentInputs.readConfigurationSha256(
                "index-worker", geometry, "env://index-reader");
        var settings = root.resolve("read-settings.json");
        JsonMapperFactory.create().writeValue(settings.toFile(),
                new CoordinatorNativeIndexReadDeployment.Settings(settings(geometry, "env://index-reader"),
                        "index-worker", identity));
        var proof = writeProof(TrustedReleaseRole.NATIVE_INDEX_VERSIONED_READ, cohort, inventory.toByteArray());
        var placement = CoordinatorNativeIndexReadDeployment.load(new String[] {
                "--native-index-read-trust-key", proof.publicKey().toString(),
                "--native-index-read-release", proof.manifest().toString(),
                "--native-index-read-settings", settings.toString()
        }, proof.coordinator()).orElseThrow();
        String tenantScope = Sha256Digests.sha256Hex(geometry.tenant()).substring(0, 32);
        String uri = geometry.root() + "/v2/tenants/" + tenantScope + "/artifacts/index-fixture/attempt-a/generation-7";
        var artifact = ArtifactBinding.newBuilder().setArtifactId("index-fixture")
                .setArtifactType("VECTOR_INDEX").setGeneration("7").setOriginalIndexStorage(geometry.authorityFor(uri));
        var binding = OperatorBinding.newBuilder().setPlanNodeId("index").addArtifacts(artifact)
                .setResources(OperatorResourceRequirement.newBuilder().setObjectStoreReadBytes(geometry.readBytes()));
        var exact = List.of(binding.build());
        var actual = worker(identity, inventory, 8443);
        assertThat(placement.supports(geometry.tenant(), exact, actual)).isTrue();
        assertThat(placement.supports("other", exact, actual)).isFalse();
        assertThat(placement.supports(geometry.tenant(), exact, worker(identity, inventory, 0))).isFalse();
        var replacement = new WorkerExecutionIdentity(identity.admissionDomainId(),
                "c95c48b8-9cc4-4d11-96fc-b77bc2bb1515");
        assertThat(placement.supports(geometry.tenant(), exact, worker(replacement, inventory, 8443))).isFalse();
        var distinctInventory = inventory.toBuilder().setProtocol(
                inventory.getProtocol().toBuilder().setRolloutEpoch("different-enrolled-release")).build();
        assertThat(placement.supports(geometry.tenant(), exact, worker(identity, distinctInventory, 8443))).isFalse();
        var incorrect = binding.setResources(OperatorResourceRequirement.newBuilder()
                .setObjectStoreReadBytes(geometry.readBytes() + 1)).build();
        assertThat(placement.supports(geometry.tenant(), List.of(incorrect), actual)).isFalse();
        var conflictingGeneration = binding.setResources(OperatorResourceRequirement.newBuilder()
                .setObjectStoreReadBytes(geometry.readBytes())).setArtifacts(0, artifact.setGeneration("8")).build();
        assertThat(placement.supports(geometry.tenant(), List.of(conflictingGeneration), actual)).isFalse();
    }

    private static WorkerInfo worker(WorkerExecutionIdentity identity, CapabilityInventory inventory, int port) {
        return new WorkerInfo("index-worker", "localhost", 8080, 9090, 0, HealthState.ACTIVE, MemoryPressure.NONE,
                0, 0, 1024, Instant.now(), 1, null, 2, null, List.of(), null, inventory, port, identity);
    }

    private Fixture fixture() throws Exception {
        var geometry = geometry();
        var settings = root.resolve("settings.json");
        JsonMapperFactory.create().writeValue(settings.toFile(), settings(geometry, "env://retirement"));
        String cohort = "NATIVE_INDEX:EXACT_RETIREMENT_V1:"
                + TrustedNativeIndexRetirement.configurationSha256(geometry, "env://retirement");
        var proof = writeProof(TrustedReleaseRole.NATIVE_INDEX_EXACT_RETIREMENT, cohort, new byte[] {1});
        return new Fixture(proof.coordinator(), settings, new String[] {
                "--native-index-retirement-trust-key", proof.publicKey().toString(),
                "--native-index-retirement-release", proof.manifest().toString(),
                "--native-index-retirement-settings", settings.toString()
        });
    }

    private static NativeIndexDeploymentInputs.Settings settings(
            NativeIndexOutputConfiguration geometry, String credentialRef) {
        return new NativeIndexDeploymentInputs.Settings(geometry.tenant(), geometry.root(),
                geometry.provider(), geometry.endpoint(), geometry.region(), geometry.routingOptions(),
                geometry.catalog().toByteArray(), geometry.readBytes(), geometry.writeBytes(), credentialRef);
    }

    private static NativeIndexOutputConfiguration geometry() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog")
                .setConnectorProvider("lance").setCatalogIncarnationId("fixture").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        return new NativeIndexOutputConfiguration("tenant", "s3://fixture-bucket/index", StorageType.S3,
                "https://s3.us-east-1.amazonaws.com", "us-east-1", Map.of(), catalog, 1024, 2048);
    }

    private ProofFixture writeProof(TrustedReleaseRole role, String cohort, byte[] inventoryBytes) throws Exception {
        Path coordinator = write("coordinator"), worker = write("worker");
        Path library = write("library"), report = write("report");
        Path inventory = Files.write(root.resolve("inventory"), inventoryBytes);
        var release = new TrustedReleaseEvidence.Release(
                "a".repeat(40), "retirement-fixture", "linux-x86_64", "7", "1");
        var artifacts = new TrustedReleaseEvidence.Artifacts(
                digest(coordinator), digest(worker), digest(library), digest(inventory));
        var acceptance = new TrustedReleaseEvidence.Acceptance(role,
                release, artifacts, "retirement-fixture", digest(report), Set.of(cohort));
        var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signature = Signature.getInstance("Ed25519");
        signature.initSign(key.getPrivate());
        signature.update(acceptance.canonicalPayload());
        Path publicKey = Files.write(root.resolve("trusted-key"), key.getPublic().getEncoded());
        Path manifest = root.resolve("manifest.json");
        JsonMapperFactory.create().writeValue(manifest.toFile(), Map.of("version", 1, "release", release,
                "workerArtifact", worker.toString(), "nativeLibrary", library.toString(),
                "registeredWorkerInventory", inventory.toString(), "proofs", List.of(Map.of(
                        "acceptance", acceptance, "report", report.toString(),
                        "signature", Base64.getEncoder().encodeToString(signature.sign())))));
        return new ProofFixture(coordinator, publicKey, manifest);
    }

    private Path write(String file) throws Exception {
        return Files.writeString(root.resolve(file), "fixture-" + file);
    }

    private static String digest(Path file) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(file));
    }

    private record ProofFixture(Path coordinator, Path publicKey, Path manifest) {}

    private record Fixture(Path coordinator, Path settings, String[] args) {}
}
