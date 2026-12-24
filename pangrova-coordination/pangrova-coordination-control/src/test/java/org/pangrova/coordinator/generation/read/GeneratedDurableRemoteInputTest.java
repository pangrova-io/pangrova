package org.pangrova.coordinator.generation.read;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildMetadataStore;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.OperatorResourceRequirement;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exact original provider metadata and role contract, without claiming live provider or Native execution. */
class GeneratedDurableRemoteInputTest {
    private static final String TENANT = "tenant";
    private static final String SOURCE = "lake.db.docs";
    private static final String ARTIFACT = "generated-values-" + "1".repeat(64);
    private static final String GENERATION = "2".repeat(64);
    private static final String SHA = "3".repeat(64);
    private static final ByteString DIGEST = ByteString.copyFrom(HexFormat.of().parseHex(SHA));

    @Test
    void originalVersionedOwnersRemainBoundAcrossThreeBoundedWindowsAndActualWorkerIdentity() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var fixture = new Fixture(provider, 257);
            var original = fixture.resolver(Optional.of(fixture.enrollment(65536)));
            var observed = new java.util.HashMap<String, Long>();
            original.requireDurableOutput(TENANT, fixture.read, fixture.splits, (source, bytes) ->
                    assertThat(observed.putIfAbsent(source, bytes)).isNull());
            assertThat(observed).hasSize(257);
            assertThat(observed.values()).allMatch(bytes -> bytes == 200);
            assertThat(fixture.windows).containsExactly(128, 128, 1);
            var binding = fixture.read.bind("generated-export");
            assertThat(original.supportsDurableWorker(TENANT, List.of(binding), fixture.worker)).isTrue();
            var small = fixture.resolver(Optional.of(fixture.enrollment(300)));
            assertThat(small.supportsDurableWorker(TENANT, List.of(binding), fixture.worker)).isFalse();
            assertThat(small.supportsDurableWorker(TENANT, List.of(binding), fixture.worker, 200)).isTrue();
            assertThat(small.supportsDurableWorker(TENANT, List.of(binding), fixture.worker, 301)).isFalse();
            assertThat(original.supportsDurableWorker("another-tenant", List.of(binding), fixture.worker)).isFalse();
            assertThat(original.supportsDurableWorker(TENANT, List.of(binding), fixture.worker("successor"))).isFalse();
            assertThat(fixture.resolver(Optional.empty()).supportsDurableWorker(TENANT, List.of(binding), fixture.worker))
                    .isFalse();
            assertThatThrownBy(() -> fixture.resolver(Optional.empty()).requireDurableOutput(
                    TENANT, fixture.read, fixture.splits)).hasMessageContaining("independently enrolled remote reader");
        }
    }

    @Test
    void missingOriginalVersionRolePeerOrWholeCoverageCannotBecomeDurableAdmission() {
        var fixture = new Fixture(StorageType.S3, 2);
        var original = fixture.resolver(Optional.of(fixture.enrollment(65536)));
        var wrong = fixture.read.artifact().toBuilder().setOriginalGeneratedValuesStorage(
                fixture.authority.toBuilder().setRootUri("s3://bucket/different")).build();
        assertThatThrownBy(() -> original.requireDurableOutput(TENANT,
                new GeneratedValueGenerationBindingResolver.ResolvedRead(wrong, fixture.read.resources(), Optional.empty()),
                fixture.splits)).hasMessageContaining("independent reader scope");
        var alias = fixture.splits.get(0).toBuilder().setCatalog(fixture.authority.getCatalog().toBuilder()
                .setCatalogRevision(2)).build();
        assertThatThrownBy(() -> original.requireDurableOutput(TENANT, fixture.read,
                List.of(alias, fixture.splits.get(1)))).hasMessageContaining("separate remote owner");
        var wrongSnapshot = fixture.splits.get(0).toBuilder().setSourceSnapshot("43").build();
        assertThatThrownBy(() -> original.requireDurableOutput(TENANT, fixture.read,
                List.of(wrongSnapshot, fixture.splits.get(1)))).hasMessageContaining("complete source cohort");
        assertThatThrownBy(() -> original.requireDurableOutput(TENANT, fixture.read, fixture.splits.subList(0, 1)))
                .hasMessageContaining("resource coverage changed");
        assertThatThrownBy(() -> fixture.resolver(Optional.of(fixture.enrollment(199))).requireDurableOutput(
                TENANT, fixture.read, fixture.splits)).hasMessageContaining("qualified reader budget");
        var originalMember = fixture.outputs.get(0);
        fixture.outputs.set(0, new GenerationOutput(originalMember.objectId(), originalMember.opaqueUri(),
                originalMember.objectRole(), originalMember.sourceObjectId(), originalMember.ordinal(),
                originalMember.scope(), originalMember.sizeBytes(), originalMember.rowCount(), originalMember.checksumSha256(),
                ""));
        assertThatThrownBy(() -> original.requireDurableOutput(TENANT, fixture.read, fixture.splits))
                .isInstanceOf(IllegalArgumentException.class);
        fixture.outputs.set(0, originalMember);
        fixture.outputs.remove(1);
        assertThatThrownBy(() -> original.requireDurableOutput(TENANT, fixture.read, fixture.splits))
                .hasMessageContaining("two original members");
    }

    private static final class Fixture {
        final ArtifactStorageAuthority authority;
        final List<DataSplit> splits = new ArrayList<>();
        final List<GenerationOutput> outputs = new ArrayList<>();
        final List<Integer> windows = new ArrayList<>();
        final GenerationManifest manifest;
        final GenerationJob job;
        final GeneratedValueGenerationBindingResolver.ResolvedRead read;
        final WorkerInfo worker = worker("original");

        Fixture(StorageType provider, int count) {
            var format = BuiltInCapabilityCatalog.generatedValuesArtifactFormat();
            String prefix = "generated/v2/tenants/" + Sha256Digests.sha256Hex(TENANT).substring(0, 32)
                    + "/artifacts/" + ARTIFACT + "/generation-" + GENERATION;
            String uri = (provider == StorageType.S3 ? "s3://" : "oss://") + "bucket/" + prefix;
            var authorityBuilder = ArtifactStorageAuthority.newBuilder().setRootUri(uri)
                    .setExactRevisionScopeSha256(DIGEST).setRequireS3Version(provider == StorageType.S3)
                    .setCatalog(catalog("gen-store"));
            if (provider == StorageType.OSS) authorityBuilder.setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS);
            authority = authorityBuilder.build();
            var dependency = GenerationDependencySet.sourceSnapshot(SOURCE, "42");
            manifest = new GenerationManifest(TENANT, "job", ARTIFACT, "GENERATED_COLUMN_VALUES", GENERATION,
                    SOURCE, "42", GenerationExecutionKind.BUILD, dependency, GenerationEmptyPartitionPolicy.FORBID,
                    format.getFormatId(), format.getMajorVersion(), format.getMinorVersion(),
                    HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()), format.getWriterBuildId(),
                    "metadata://artifact-generation/" + SHA, SHA, 2L * count, count, 200L * count, Instant.EPOCH);
            job = new GenerationJob(TENANT, "job", ARTIFACT, manifest.artifactType(), GENERATION, SOURCE, "42",
                    GenerationExecutionKind.BUILD, dependency, GenerationEmptyPartitionPolicy.FORBID, uri,
                    manifest.formatId(), manifest.formatMajor(), manifest.formatMinor(), manifest.schemaSha256(),
                    manifest.writerBuildId(), "", "job", count, count, GenerationJobState.PUBLISHED, 0,
                    Instant.EPOCH, Instant.EPOCH, Instant.EPOCH);
            var artifact = ArtifactBinding.newBuilder().setArtifactId(ARTIFACT).setArtifactType(manifest.artifactType())
                    .setGeneration(GENERATION).setSourceId(SOURCE).setSourceSnapshot("42").setReadEpoch(SHA)
                    .setFormat(format).setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                    .setOriginalGeneratedValuesStorage(authority).build();
            read = new GeneratedValueGenerationBindingResolver.ResolvedRead(artifact,
                    OperatorResourceRequirement.newBuilder().setObjectStoreReadBytes(manifest.totalBytes())
                            .setFillKeys(manifest.rowCount()).build(), Optional.empty());
            for (int i = 0; i < count; i++) {
                String id = "source-" + i;
                splits.add(DataSplit.newBuilder().setSourceId(SOURCE).setSourceSnapshot("42").setDataObjectId(id)
                        .setCatalog(catalog("lake")).build());
                outputs.add(output(uri, prefix, provider, id, "GENERATED_VALUES", 0));
                outputs.add(output(uri, prefix, provider, id, "ROW_LOCATORS", 1));
            }
        }

        Enrollment enrollment(long maximum) {
            return new Enrollment(TENANT, worker.workerId(), worker.workerExecutionIdentity(),
                    Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()), maximum, (id, generation) -> authority);
        }

        WorkerInfo worker(String incarnation) {
            return new WorkerInfo("reader", "localhost", 8080, 9090, 0,
                    org.pangrova.scheduler.api.enums.HealthState.ACTIVE, org.pangrova.common.enums.MemoryPressure.NONE,
                    0, 0, 1024, Instant.now(), 1, null, 2, null, List.of(), null,
                    TestWorkerInfoBuilder.canonicalInventory(), 8443, TestWorkerInfoBuilder.executionIdentity(incarnation));
        }

        GeneratedValueGenerationBindingResolver resolver(Optional<Enrollment> reader) {
            var store = (GenerationJobStore) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{GenerationJobStore.class}, (proxy, method, args) -> switch (method.getName()) {
                        case "findPublishedGeneration" -> Optional.of(manifest);
                        case "findJob" -> Optional.of(job);
                        case "loadPublishedOutputs" -> {
                            @SuppressWarnings("unchecked") Set<String> requested = (Set<String>) args[2];
                            windows.add(requested.size());
                            yield outputs.stream().filter(output -> requested.contains(output.sourceObjectId())).toList();
                        }
                        default -> throw new AssertionError(method);
                    });
            var metadata = (GeneratedValueBuildMetadataStore) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{GeneratedValueBuildMetadataStore.class}, (proxy, method, args) -> {
                        throw new AssertionError(method);
                    });
            return new GeneratedValueGenerationBindingResolver(metadata, store, ignored -> {}, reader);
        }
    }

    private static CatalogExecutionBinding catalog(String name) {
        return CatalogExecutionBinding.newBuilder().setCatalogName(name).setConnectorProvider("iceberg")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(1).setConfigurationFingerprint(
                        Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(DIGEST)).build();
    }

    private static GenerationOutput output(String root, String prefix, StorageType provider, String source,
            String role, int ordinal) {
        String suffix = "/attempt-" + Sha256Digests.sha256Hex(source) + "/" + role + "-" + SHA + ".bin";
        var revision = new ExactObjectRevision(provider, SHA, prefix + suffix, "original-version", 100);
        return new GenerationOutput(source + ":" + role, root + suffix, role, source, ordinal,
                GenerationOutputScope.SOURCE_OBJECT, 100, 1, SHA, "",
                provider == StorageType.S3 ? revision.versionId() : "", Optional.of(revision));
    }
}
