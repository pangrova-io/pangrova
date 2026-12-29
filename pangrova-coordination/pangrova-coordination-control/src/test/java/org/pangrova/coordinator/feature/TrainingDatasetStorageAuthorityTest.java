package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.file.api.profile.StorageProfileRevision;
import org.pangrova.metadata.api.catalog.CatalogArtifactProfileReference;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetStorageAuthorityTest {
    @Test
    void generationOwnershipRequiresExactSchemeBucketAndPathBoundary() {
        var scope = ArtifactStorageAuthority.newBuilder().setRootUri("s3://bucket/warehouse/export/generation")
                .setRequireS3Version(true).build();
        assertThat(TrainingDatasetStorageAuthority.ownsObject(scope,
                "s3://bucket/warehouse/export/generation/object.bin")).isTrue();
        assertThat(TrainingDatasetStorageAuthority.ownsObject(scope,
                "s3://bucket/warehouse/export/generation-other/object.bin")).isFalse();
        assertThat(TrainingDatasetStorageAuthority.ownsObject(scope,
                "s3://other/warehouse/export/generation/object.bin")).isFalse();
        assertThatThrownBy(() -> TrainingDatasetStorageAuthority.ownsObject(scope,
                "s3://bucket/warehouse/export/generation/../other.bin")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void publicationAndReadPageRequireTheSameExactScopedWriteReceipt() {
        var scope = ArtifactStorageAuthority.newBuilder().setRootUri("s3://bucket/warehouse/export/generation")
                .setRequireS3Version(true).build();
        var accepted = new GenerationOutput("object", "s3://bucket/warehouse/export/generation/object.bin",
                "TABULAR_DATA", "work-unit", 0, GenerationOutputScope.WORK_UNIT, 64, 4,
                "a".repeat(64), "", "write-version");
        var unresolved = new GenerationOutput(accepted.objectId(), accepted.opaqueUri(),
                accepted.objectRole(), accepted.sourceObjectId(), accepted.ordinal(), accepted.scope(),
                accepted.sizeBytes(), accepted.rowCount(), accepted.checksumSha256(), "");
        assertThatCode(() -> TrainingDatasetStorageAuthority.requireOutput(scope, accepted)).doesNotThrowAnyException();
        assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireOutput(scope, unresolved))
                .hasMessageContaining("exact scoped immutable object receipts");
    }

    @Test
    void refusesAmbiguousAndEncodedLocations() {
        for (String value : java.util.List.of("relative/object", "s3://bucket/a%2fb", "s3://bucket/a/../b",
                "s3://bucket/a?versionId=other", "s3://bucket/a#fragment", "file://remote/warehouse", "oss://bucket/a")) {
            assertThatThrownBy(() -> TrainingDatasetStorageAuthority.canonicalRoot(value))
                    .as(value).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(TrainingDatasetStorageAuthority.canonicalRoot("/fixture/warehouse").getScheme()).isEqualTo("file");
    }
    @Test
    void frozenScopeUsesExactCatalogRouteAndExcludesCredentialRotation() {
        var properties = java.util.Map.of("warehouse", "s3://bucket/warehouse",
                "native.storage.s3.endpoint", "https://localhost:9000",
                "native.storage.s3.region", "us-east-1",
                "native.storage.s3.path-style-access", "true",
                "native.storage.s3.tls-enabled", "true");
        var descriptor = new org.pangrova.metadata.api.catalog.CatalogDescriptor("lake",
                org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "iceberg",
                org.pangrova.metadata.api.enums.CatalogState.ACTIVE, properties, "", java.util.Set.of("tenant"),
                "instance", 1);
        var authority = ArtifactStorageAuthority.newBuilder()
                .setCatalog(org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor))
                .setRootUri("s3://bucket/warehouse/generation/").setRequireS3Version(true).build();
        var initial = TrainingDatasetStorageAuthority.exactLocation(authority, descriptor, java.util.Map.of());
        var scoped = authority.toBuilder().setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(
                java.util.HexFormat.of().parseHex(initial.revisionScopeSha256()))).build();
        var rotated = TrainingDatasetStorageAuthority.exactLocation(scoped, descriptor,
                java.util.Map.of("access-key-id", "rotated", "secret-access-key", "fixture"));
        assertThat(rotated.revisionScopeSha256()).isEqualTo(initial.revisionScopeSha256());
        assertThatThrownBy(() -> TrainingDatasetStorageAuthority.exactLocation(scoped.toBuilder()
                .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(new byte[32])).build(),
                descriptor, java.util.Map.of())).hasMessageContaining("persisted scope");
    }
    @Test
    void qualifiedOssAuthorityDerivesSameCanonicalRouteAndRetainsOriginalRevision() {
        var properties = java.util.Map.of("warehouse", "oss://bucket/warehouse",
                "native.storage.oss.endpoint", "https://127.0.0.1:9000",
                "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "true",
                "native.storage.oss.tls-enabled", "true");
        var descriptor = new org.pangrova.metadata.api.catalog.CatalogDescriptor("lake",
                org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "iceberg",
                org.pangrova.metadata.api.enums.CatalogState.ACTIVE, properties, "", java.util.Set.of("tenant"),
                "instance", 1);
        String root = "oss://bucket/warehouse/generation-001";
        // The same independent canonical C++ artifact-generation-v2 fixture.
        String scope = "7c46c1bc61d7f1dac6e037f0a2c15191077ddafd0befb404259091a52f8a0c03";
        var authority = ArtifactStorageAuthority.newBuilder()
                .setCatalog(org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor))
                .setRootUri(root).setExactRevisionProvider(org.pangrova.protocol.v2.ExactObjectRevisionRef
                        .Provider.PROVIDER_OSS)
                .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(scope))).build();
        var location = TrainingDatasetStorageAuthority.exactLocation(authority, descriptor, java.util.Map.of());
        assertThat(location.revisionScopeSha256()).isEqualTo(scope);
        assertThat(location.profile().type()).isEqualTo(org.pangrova.common.enums.StorageType.OSS);
        var original = location.exactRevision("artifact.bin", "original", 17);
        var output = new GenerationOutput("object", root + "/artifact.bin", "TABULAR_DATA", "work-unit", 0,
                GenerationOutputScope.WORK_UNIT, 17, 3, "b".repeat(64), "", "",
                java.util.Optional.of(original));
        assertThatCode(() -> TrainingDatasetStorageAuthority.requireOutput(authority, output))
                .doesNotThrowAnyException();
        assertThat(TrainingDatasetStorageAuthority.ownsObject(authority, output.opaqueUri())).isTrue();
    }

    @Test
    void newOssExportChecksDeclaredProfileAndLeavesOriginalReceiptScopeUnchanged() {
        var reference = UUID.randomUUID();
        var descriptor = declaredOssCatalog(reference);
        var authority = ossOutput(descriptor);
        var location = TrainingDatasetStorageAuthority.exactLocation(authority, descriptor, Map.of());
        var original = location.exactRevision("chunk.arrow", "original", 17);
        var profile = new StorageProfile("export-profile", StorageType.OSS, "bucket", "warehouse/exports/v2/",
                "https://localhost:9000", "cn-hangzhou", Map.of(),
                Map.of("path-style-access", "true", StorageProfile.ARTIFACT_WRITE_MODE,
                        StorageProfile.VERIFIED_MULTIPART, StorageProfile.SSE_TYPE, "AES256"));
        var current = new StorageProfileRevision(profile, reference.toString(), 1);
        var policy = TrainingDatasetStorageAuthority.requireDeclaredProfile(authority, descriptor,
                name -> name.equals(profile.name()) ? Optional.of(current) : Optional.empty());
        assertThat(policy.orElseThrow().reference()).isEqualTo(descriptor.artifactProfileReference().orElseThrow());
        assertThat(policy.orElseThrow().multipartWrite()).isEqualTo(current.multipartWrite());
        assertThat(TrainingDatasetStorageAuthority.exactLocation(authority, descriptor, Map.of())
                .exactRevision("chunk.arrow", "original", 17)).isEqualTo(original);
        // The historical receipt still reopens without any current profile lookup.
        assertThat(TrainingDatasetStorageAuthority.ownsObject(authority,
                authority.getRootUri() + "/chunk.arrow")).isTrue();
    }

    @Test
    void aNewExportRequiresItsCurrentExactDefinitionButDoesNotInferAReplacement() {
        var reference = UUID.randomUUID();
        var descriptor = declaredOssCatalog(reference);
        var authority = ossOutput(descriptor);
        var profile = new StorageProfile("export-profile", StorageType.OSS, "bucket", "warehouse/exports",
                "https://localhost:9000", "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
        var replacement = new StorageProfileRevision(profile, UUID.randomUUID().toString(), 1);
        assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireDeclaredProfile(authority, descriptor,
                name -> Optional.of(replacement))).hasMessageContaining("revision is unavailable or changed");
        var otherRoute = new StorageProfileRevision(new StorageProfile("export-profile", StorageType.OSS,
                "bucket", "warehouse/other", "https://localhost:9000", "cn-hangzhou", Map.of(),
                Map.of("path-style-access", "true")), reference.toString(), 1);
        assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireDeclaredProfile(authority, descriptor,
                name -> Optional.of(otherRoute))).hasMessageContaining("differs from the original catalog route");
    }

    @Test
    void newS3ExportUsesItsOwnExactDeclaredProfileAndOriginalPolicy() {
        var id = UUID.randomUUID();
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/warehouse",
                        "native.storage.s3.endpoint", "https://localhost:9000",
                        "native.storage.s3.region", "us-east-1",
                        "native.storage.s3.path-style-access", "true",
                        "native.storage.s3.tls-enabled", "true",
                        CatalogArtifactProfileReference.NAME, "export-profile",
                        CatalogArtifactProfileReference.INCARNATION, id.toString(),
                        CatalogArtifactProfileReference.REVISION, "1"), "", Set.of("tenant"), "instance", 1);
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(CatalogExecutionBindingFactory.from(descriptor))
                .setRootUri("s3://bucket/warehouse/exports/v2").setRequireS3Version(true).build();
        var location = TrainingDatasetStorageAuthority.exactLocation(authority, descriptor, Map.of());
        var scoped = authority.toBuilder().setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(
                java.util.HexFormat.of().parseHex(location.revisionScopeSha256()))).build();
        var profile = new StorageProfile("export-profile", StorageType.S3, "bucket", "warehouse/exports/",
                "https://localhost:9000", "us-east-1", Map.of(),
                Map.of("path-style-access", "true", StorageProfile.ARTIFACT_WRITE_MODE,
                        StorageProfile.VERIFIED_MULTIPART, StorageProfile.SSE_TYPE, "AES256",
                        StorageProfile.EXPECTED_BUCKET_OWNER, "123456789012"));
        var current = new StorageProfileRevision(profile, id.toString(), 1);
        var declared = TrainingDatasetStorageAuthority.requireDeclaredProfile(scoped, descriptor,
                name -> Optional.of(current)).orElseThrow();
        assertThat(declared.multipartWrite()).isEqualTo(current.multipartWrite());
        assertThat(TrainingDatasetStorageAuthority.exactLocation(scoped, descriptor, Map.of()).revisionScopeSha256())
                .isEqualTo(location.revisionScopeSha256());
    }

    @Test
    void ordinaryUndeclaredOutputDoesNotConsultStorageProfiles() {
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", "file:/warehouse"), "", Set.of("tenant"), "instance", 1);
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(CatalogExecutionBindingFactory.from(descriptor))
                .setRootUri("file:/warehouse/exports/v2").build();
        assertThat(TrainingDatasetStorageAuthority.requireDeclaredProfile(authority, descriptor,
                name -> { throw new AssertionError("Undeclared ordinary storage must not query profiles"); })).isEmpty();
    }

    @Test
    void singletonStorageRejectsAReplacedCatalogEvenWhileItsServingHandleIsCached() {
        var store = new TestDeployments();
        var catalogs = new org.pangrova.metadata.catalog.registry.CatalogRegistry(
                org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores(), store,
                TestHandle::new, null, null);
        String warehouse = "s3://source-bucket/warehouse";
        try {
            catalogs.register(s3Catalog("source", warehouse, 1));
            var source = new org.pangrova.connector.api.metadata.table.QualifiedTableName("source", "raw", "docs");
            var session = new org.pangrova.connector.api.session.ConnectorSession() {
                @Override public String getUser() { return "builder"; }
                @Override public Optional<String> getCatalog() { return Optional.of("source"); }
                @Override public Optional<String> getSchema() { return Optional.of("raw"); }
                @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
                @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority>
                        getQueryAuthority() { return Optional.empty(); }
            };
            var selected = new TrainingDatasetSourceRetention.SourceContext(
                    new TrainingDatasetDefinitionValidator.SourceSelector(source, "7"), session,
                    org.pangrova.coordinator.metadata.RetainedCatalogDeployment.open(catalogs, "source", "tenant"),
                    Optional.empty(), false);
            var planner = new DurableTabularExportPlanner(
                    new org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner(catalogs),
                    warehouse + "/exports", catalogs);
            planner.validateTrainingStorage(selected);
            var bound = TrainingDatasetStorageAuthority.bindDeployment(
                    selected.deployment(), warehouse + "/exports/v2/generation", false);
            var version = typedVersion(bound);
            var member = version.definition().source();
            String expected = selected.deployment().fingerprint();
            assertThat(TrainingDatasetSourceRetention.physicalDeployment(catalogs, version, member, expected))
                    .contains(selected.deployment().descriptor());
            assertThat(TrainingDatasetSourceRetention.physicalDeployment(catalogs, version, member, "a".repeat(64)))
                    .isEmpty();
            store.saveCatalogDescriptor(s3Catalog("source", warehouse, 2));
            assertThat(TrainingDatasetSourceRetention.physicalDeployment(catalogs, version, member, expected))
                    .isEmpty();
            assertThat(catalogs.getCatalog("source").getDescriptor().revision()).isEqualTo(1);
            assertThatThrownBy(() -> planner.validateTrainingStorage(selected))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("deployment changed");
            var original = catalogs.getCatalog("source").getDescriptor();
            store.saveCatalogDescriptor(new CatalogDescriptor("source", CatalogType.CONNECTOR, "iceberg",
                    CatalogState.ACTIVE, original.properties(), "", Set.of("tenant"), "new-instance", 1));
            assertThat(TrainingDatasetSourceRetention.physicalDeployment(catalogs, version, member, expected))
                    .isEmpty();
            store.saveCatalogDescriptor(new CatalogDescriptor("source", CatalogType.CONNECTOR, "iceberg",
                    CatalogState.ACTIVE, original.properties(), "", Set.of("another"), "new-instance", 2));
            assertThatThrownBy(() -> TrainingDatasetSourceRetention.physicalDeployment(
                    catalogs, version, member, expected))
                    .isInstanceOf(org.pangrova.metadata.api.exception.CatalogAccessDeniedException.class);
        } finally {
            catalogs.shutdown();
        }
    }

    @Test
    void independentTypedS3TargetReopensOnlyItsFrozenDeployment() {
        var source = s3Catalog("source", "s3://source-bucket/warehouse", 1);
        var target = s3Catalog("target", "s3://target-bucket/warehouse", 1);
        var changed = s3Catalog("target", "s3://target-bucket/warehouse", 2);
        var store = new TestDeployments();
        var catalogs = new org.pangrova.metadata.catalog.registry.CatalogRegistry(
                org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores(), store,
                TestHandle::new, null, null);
        try {
            catalogs.register(source);
            catalogs.register(target);
            var bound = TrainingDatasetStorageAuthority.bindDeployment(
                    org.pangrova.coordinator.metadata.RetainedCatalogDeployment.open(catalogs, "target", "tenant"),
                    target.properties().get("warehouse") + "/exports/v2/generation", false);
            String marker = org.pangrova.common.crypto.Sha256Digests.sha256Hex(bound.getCatalog().toByteArray());
            var version = typedVersion(bound);
            assertThat(TrainingDatasetStorageAuthority.requireCurrent(catalogs, version, 1, Optional.of(marker)))
                    .isEqualTo(bound);
            assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireCurrent(catalogs, version, 1))
                    .hasMessageContaining("frozen owner");
            assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireCurrent(catalogs, version, 1,
                    Optional.of("b".repeat(64)))).hasMessageContaining("frozen storage authority");
            assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireCurrent(catalogs, version, 2,
                    Optional.of(marker))).hasMessageContaining("frozen storage authority");
            var old = TrainingDatasetStorageAuthority.bindDeployment(
                    org.pangrova.coordinator.metadata.RetainedCatalogDeployment.open(catalogs, "source", "tenant"),
                    source.properties().get("warehouse") + "/exports/v2/generation", false);
            assertThat(TrainingDatasetStorageAuthority.requireCurrent(catalogs, typedVersion(old), 1))
                    .isEqualTo(old);
            assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireCurrent(catalogs, typedVersion(old), 1,
                    Optional.of(marker))).hasMessageContaining("frozen storage authority");
            store.saveCatalogDescriptor(changed);
            assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireCurrent(catalogs, version, 1,
                    Optional.of(marker))).isInstanceOf(RuntimeException.class);
        } finally {
            catalogs.shutdown();
        }
    }

    @Test
    void independentTypedOssTargetReopensExactProviderNotS3OrPrivateAlias() {
        var source = s3Catalog("source", "s3://source-bucket/warehouse", 1);
        var target = new CatalogDescriptor("target", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", "oss://target-bucket/warehouse",
                        "native.storage.oss.endpoint", "https://localhost:9000", "native.storage.oss.region", "cn-hangzhou",
                        "native.storage.oss.path-style-access", "true", "native.storage.oss.tls-enabled", "true"),
                "", Set.of("tenant"), "target-instance", 1);
        var store = new TestDeployments();
        var catalogs = new org.pangrova.metadata.catalog.registry.CatalogRegistry(
                org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores(), store,
                TestHandle::new, null, null);
        try {
            catalogs.register(source);
            catalogs.register(target);
            var bound = TrainingDatasetStorageAuthority.bindDeployment(
                    org.pangrova.coordinator.metadata.RetainedCatalogDeployment.open(catalogs, "target", "tenant"),
                    "oss://target-bucket/warehouse/exports/v2/generation", true);
            String marker = org.pangrova.common.crypto.Sha256Digests.sha256Hex(bound.getCatalog().toByteArray());
            var version = typedVersion(bound);
            var declared = new org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification.IndependentTarget(
                    marker, true);
            assertThat(TrainingDatasetStorageAuthority.requireCurrentTarget(catalogs, version, 1,
                    Optional.of(declared))).isEqualTo(bound);
            assertThat(TrainingDatasetStorageAuthority.exactLocation(bound, target, Map.of()).profile().type())
                    .isEqualTo(StorageType.OSS);
            assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireCurrent(catalogs, version, 1,
                    Optional.of(marker))).hasMessageContaining("frozen storage authority");
            assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireCurrent(catalogs, version, 1))
                    .hasMessageContaining("frozen owner");
        } finally {
            catalogs.shutdown();
        }
    }

    private static CatalogDescriptor s3Catalog(String name, String warehouse, long revision) {
        return new CatalogDescriptor(name, CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", warehouse, "native.storage.s3.endpoint", "https://localhost:9000",
                        "native.storage.s3.region", "us-east-1", "native.storage.s3.path-style-access", "true",
                        "native.storage.s3.tls-enabled", "true"), "", Set.of("tenant"), name + "-instance", revision);
    }

    private static org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version typedVersion(
            ArtifactStorageAuthority authority) {
        var key = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key(
                new org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId(
                        "tenant", "target", "ml", "dataset"), 1);
        var source = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(
                "source.raw.docs", "7", "ICEBERG", "uuid", "s3://source-bucket/warehouse/docs", "schema");
        byte[] schema = {1};
        var definition = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition(
                key, source, java.util.List.of("payload"), java.util.Base64.getEncoder().encodeToString(schema),
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(schema), java.time.Instant.EPOCH, "pin",
                org.pangrova.ai.control.enums.TrainingDatasetReadStrategy.MATERIALIZED, "a".repeat(64));
        var export = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Export(
                "artifact", "generation", "job", java.util.Base64.getEncoder().encodeToString(authority.toByteArray()));
        return new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version(definition,
                org.pangrova.ai.control.enums.TrainingDatasetState.PUBLISHING,
                org.pangrova.ai.control.enums.TrainingDatasetPinState.PINNED,
                Optional.empty(), Optional.of(export), Optional.empty());
    }

    private static final class TestDeployments
            implements org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository {
        private final Map<String, CatalogDescriptor> descriptors = new java.util.HashMap<>();

        @Override public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
            descriptors.put(descriptor.name(), descriptor);
        }
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
            return Optional.ofNullable(descriptors.get(name));
        }
        @Override public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
                String name, String incarnationId, long revision) {
            return getCatalogDescriptor(name).filter(value -> value.incarnationId().equals(incarnationId)
                    && value.revision() == revision);
        }
        @Override public boolean deleteCatalogDescriptor(
                org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity expected) {
            return descriptors.values().removeIf(value -> value.identity().equals(expected));
        }
        @Override public java.util.List<CatalogDescriptor> listAllCatalogDescriptors() {
            return java.util.List.copyOf(descriptors.values());
        }
    }

    private record TestHandle(CatalogDescriptor descriptor) implements org.pangrova.metadata.api.catalog.CatalogHandle {
        @Override public CatalogDescriptor getDescriptor() { return descriptor; }

        @Override public CatalogState getState() { return descriptor.state(); }
        @Override public void setState(CatalogState state) { throw new UnsupportedOperationException(); }
        @Override public org.pangrova.connector.api.metadata.ConnectorMetadata getMetadata(
                org.pangrova.connector.api.session.ConnectorSession session) {
            throw new UnsupportedOperationException();
        }
        @Override public org.pangrova.connector.api.metadata.ConnectorSplitManager getSplitManager() {
            throw new UnsupportedOperationException();
        }
        @Override public org.pangrova.connector.api.data.ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException();
        }
        @Override public org.pangrova.metadata.api.catalog.CatalogHealthStatus checkHealth() {
            return org.pangrova.metadata.api.catalog.CatalogHealthStatus.healthy();
        }
        @Override public void shutdown() {}
    }

    private static CatalogDescriptor declaredOssCatalog(UUID reference) {
        return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", "oss://bucket/warehouse",
                        "native.storage.oss.endpoint", "https://localhost:9000",
                        "native.storage.oss.region", "cn-hangzhou",
                        "native.storage.oss.path-style-access", "true",
                        "native.storage.oss.tls-enabled", "true",
                        CatalogArtifactProfileReference.NAME, "export-profile",
                        CatalogArtifactProfileReference.INCARNATION, reference.toString(),
                        CatalogArtifactProfileReference.REVISION, "1"), "", Set.of("tenant"), "instance", 1);
    }

    private static ArtifactStorageAuthority ossOutput(CatalogDescriptor descriptor) {
        var initial = ArtifactStorageAuthority.newBuilder().setCatalog(CatalogExecutionBindingFactory.from(descriptor))
                .setRootUri("oss://bucket/warehouse/exports/v2")
                .setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        // Existing qualified OSS authority requires a scope; derive it from the same original route.
        var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.protocol.storage.ArtifactStorageAuthorityContract.REVISION_PROFILE,
                StorageType.OSS, "oss://bucket/warehouse/exports/v2", "https://localhost:9000", "cn-hangzhou",
                Map.of(), Map.of("path-style-access", "true"));
        return initial.setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(
                java.util.HexFormat.of().parseHex(location.revisionScopeSha256()))).build();
    }

}
