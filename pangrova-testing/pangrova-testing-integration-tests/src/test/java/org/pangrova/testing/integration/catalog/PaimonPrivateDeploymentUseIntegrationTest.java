package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.coordinator.metadata.TestMetadataBootstrap;
import org.pangrova.coordinator.testinfra.TestCatalogDeployments;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.testinfra.TableStoreFixtures;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.secret.SecretResolver;

import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Connector deployment-use startup, peer reconciliation and serving-boundary regressions. */
@Isolated
class PaimonPrivateDeploymentUseIntegrationTest {
    private static final SecretResolver LITERAL_ONLY = ignored -> {
        throw new AssertionError("Literal fixture declaration needs no secret lookup");
    };

    @TempDir Path directory;

    @Test
    void privateDeclarationIsExplicitImmutableRestartableAndAbsentFromOrdinaryMetadata() throws Exception {
        exercise(directory);
    }

    static void exercise(Path scratch) throws Exception {
        var repository = new TestCatalogDeployments();
        var ordinary = new CatalogDescriptor("ice_serving", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", scratch.resolve("warehouse").toUri().toString(), "type", "hadoop"),
                "ordinary", Set.of("tenant"));
        var privateDeclaration = privateDescriptor("lake", CatalogState.ACTIVE, UUID.randomUUID().toString(), 1);
        repository.saveCatalogDescriptor(ordinary);
        repository.saveCatalogDescriptor(privateDeclaration);
        verifyImmutableUse(repository, privateDeclaration);
        try (var first = startup(repository, true)) {
            verifyVisibility(first, privateDeclaration);
            assertThat(first.metadata().catalogRegistry().reconcileFromStore().isEmpty()).isTrue();
        }
        try (var restarted = startup(repository, true)) {
            verifyVisibility(restarted, privateDeclaration);
            verifyReconciliation(repository, restarted, privateDeclaration);
        }
        verifyFailureIsolation(repository);
    }

    private static CatalogDescriptor privateDescriptor(String name, CatalogState state, String incarnation, long revision) {
        return new CatalogDescriptor(name, CatalogType.CONNECTOR, "paimon", state,
                Map.of("warehouse", "oss://session-test/warehouse", "native.storage.oss.endpoint", "https://localhost:1",
                        "native.storage.oss.region", "cn-hangzhou", "native.storage.oss.path-style-access", "true",
                        "native.storage.oss.tls-enabled", "true", "native.storage.oss.access-key", "fixture",
                        "native.storage.oss.secret-key", "fixture"), "private", Set.of("tenant"), incarnation, revision,
                CatalogDeploymentUse.PRIVATE_RETAINED_METADATA);
    }

    private static void verifyImmutableUse(TestCatalogDeployments repository,
            CatalogDescriptor declaration) throws Exception {
        assertThat(repository.getCatalogDescriptor(declaration.name())).contains(declaration);
        assertThat(repository.findCatalogDescriptorRevision(declaration.name(), declaration.incarnationId(), 1))
                .contains(declaration);
        var wrong = new CatalogDescriptor(declaration.name(), declaration.type(), declaration.provider(),
                declaration.state(), declaration.properties(), "wrong mode", declaration.allowedTenants(),
                declaration.incarnationId(), 2);
        assertThatThrownBy(() -> repository.saveCatalogDescriptor(wrong))
                .hasMessageContaining("does not extend the active deployment");
        var currentModeChange = new CatalogDescriptor(declaration.name(), declaration.type(), declaration.provider(),
                declaration.state(), declaration.properties(), declaration.comment(), declaration.allowedTenants(),
                declaration.incarnationId(), declaration.revision(), CatalogDeploymentUse.SERVING);
        assertThatThrownBy(() -> repository.saveCatalogDescriptor(currentModeChange))
                .hasMessageContaining("does not extend the active deployment");
        assertThat(repository.getCatalogDescriptor(declaration.name())).contains(declaration);
        assertThat(repository.findCatalogDescriptorRevision(declaration.name(), declaration.incarnationId(), 2)).isEmpty();
    }

    private static void verifyVisibility(Started started, CatalogDescriptor declaration) {
        var registry = started.metadata().catalogRegistry();
        assertThat(registry.listCatalogNames()).containsExactly("ice_serving");
        assertThat(registry.getCatalogDescriptor(declaration.name())).isEmpty();
        assertThat(TestMetadataBootstrap.metadataService(started.metadata()).getCatalogDescriptor(declaration.name())).isEmpty();
        assertThatThrownBy(() -> registry.getCatalog(declaration.name())).hasMessageContaining("not found");
        assertThatThrownBy(() -> registry.requireVisibleDescriptor(declaration.name(), "tenant"))
                .hasMessageContaining("not found");
        var actor = new UserIdentity("alice", Set.of(), Map.of(), Instant.now());
        var session = new QuerySession("describe-private", Map.of(), actor, "tenant", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var describe = new ShowDescribeExecutor(registry);
        assertThatThrownBy(() -> describe.describeCatalog(declaration.name(), session))
                .hasMessageContaining("not found");
        assertThat(registry.requireRetainedSourceDescriptor(declaration.name(), "tenant")).isEqualTo(declaration);
        assertThatThrownBy(() -> registry.requireRetainedSourceDescriptor(declaration.name(), "other"))
                .hasMessageContaining("not found");
        assertThatThrownBy(() -> registry.register(declaration)).hasMessageContaining("serving declaration");
        assertThatThrownBy(() -> started.serving().create(declaration)).hasMessageContaining("no serving connector");
        RetainedCatalogDeployment.openPaimonMetadata(registry, declaration.name(), "tenant").verifyCurrent();
    }

    private static void verifyReconciliation(TestCatalogDeployments repository, Started started,
            CatalogDescriptor original) {
        var registry = started.metadata().catalogRegistry();
        var originalOwner = RetainedCatalogDeployment.openPaimonMetadata(registry, original.name(), "tenant");
        var suspended = privateDescriptor(original.name(), CatalogState.SUSPENDED, original.incarnationId(), 2);
        repository.saveCatalogDescriptor(suspended);
        assertThatThrownBy(originalOwner::verifyCurrent).hasMessageContaining("not locally verified");
        assertThat(registry.reconcileFromStore().loaded()).containsExactly(original.name());
        assertThat(registry.requireRetainedSourceDescriptor(original.name(), "tenant")).isEqualTo(suspended);
        assertThatThrownBy(() -> RetainedCatalogDeployment.openPaimonMetadata(registry, original.name(), "tenant"))
                .hasMessageContaining("deployment changed");
        assertThat(registry.listCatalogNames()).containsExactly("ice_serving");
        assertThat(repository.deleteCatalogDescriptor(suspended.identity())).isTrue();
        assertThat(registry.reconcileFromStore().removed()).containsExactly(original.name());
        assertThat(repository.findCatalogDescriptorRevision(original.name(), original.incarnationId(), 1))
                .contains(original);
        assertThat(repository.findCatalogDescriptorRevision(original.name(), original.incarnationId(), 2))
                .contains(suspended);
        var replacement = privateDescriptor(original.name(), CatalogState.ACTIVE, UUID.randomUUID().toString(), 1);
        repository.saveCatalogDescriptor(replacement);
        assertThatThrownBy(() -> registry.requireRetainedSourceDescriptor(original.name(), "tenant"))
                .hasMessageContaining("not locally verified");
        assertThat(registry.reconcileFromStore().loaded()).containsExactly(original.name());
        verifyVisibility(started, replacement);
        assertThatThrownBy(originalOwner::verifyCurrent).hasMessageContaining("deployment changed");
    }

    private static void verifyFailureIsolation(TestCatalogDeployments repository) {
        assertThatThrownBy(() -> {
            try (var started = startup(repository, false)) {
                assertThat(started.metadata()).isNotNull();
            }
        }).hasStackTraceContaining("No installed Paimon metadata authority");
        var privateDeclaration = repository.getCatalogDescriptor("lake").orElseThrow();
        var invalidPrivate = new CatalogDescriptor("private_invalid", CatalogType.CONNECTOR, "paimon",
                CatalogState.ACTIVE, Map.of("warehouse", "file:///isolated/private-invalid"), "invalid private",
                Set.of("tenant"), UUID.randomUUID().toString(), 1, CatalogDeploymentUse.PRIVATE_RETAINED_METADATA);
        repository.saveCatalogDescriptor(invalidPrivate);
        assertThatThrownBy(() -> {
            try (var started = startup(repository, true)) {
                assertThat(started.metadata()).isNotNull();
            }
        }).hasStackTraceContaining("Expected an exclusive Paimon object-storage warehouse");
        assertThat(repository.getCatalogDescriptor(invalidPrivate.name())).contains(invalidPrivate);
        assertThat(repository.deleteCatalogDescriptor(invalidPrivate.identity())).isTrue();
        var ordinaryInvalid = new CatalogDescriptor("ordinary_invalid", CatalogType.CONNECTOR, "paimon",
                CatalogState.ACTIVE, privateDeclaration.properties(), "ordinary invalid", Set.of("tenant"));
        repository.saveCatalogDescriptor(ordinaryInvalid);
        assertThatThrownBy(() -> {
            try (var started = startup(repository, true)) {
                assertThat(started.metadata()).isNotNull();
            }
        }).hasStackTraceContaining("Paimon object storage is not qualified for scoped Native execution");
        assertThat(repository.getCatalogDescriptor(ordinaryInvalid.name())).contains(ordinaryInvalid);
        assertThat(repository.deleteCatalogDescriptor(ordinaryInvalid.identity())).isTrue();
        try (var recovered = startup(repository, true)) {
            verifyVisibility(recovered, privateDeclaration);
        }
    }

    private static Started startup(TestCatalogDeployments repository, boolean withAuthority) {
        ClassLoader loader = PaimonPrivateDeploymentUseIntegrationTest.class.getClassLoader();
        var serving = new PluginConnectorHandleFactory(loader, LITERAL_ONLY, descriptor -> Optional.empty());
        try {
            var installed = withAuthority && serving.bundledService("paimon", PaimonCatalogFormat.class).isPresent();
            var metadata = TestMetadataBootstrap.connector(TableStoreFixtures.memoryTableStores(), repository,
                    new ConnectorHandleFactory() {
                        @Override public CatalogHandle create(CatalogDescriptor descriptor) {
                            return serving.create(descriptor);
                        }

                        @Override public CatalogDescriptor sealForPublication(CatalogDescriptor descriptor) {
                            return serving.sealForPublication(descriptor);
                        }

                        @Override public void verifyPrivateMetadata(CatalogDescriptor descriptor) {
                            if (!installed) throw new IllegalStateException("No installed Paimon metadata authority");
                            if (descriptor.deploymentUse() != CatalogDeploymentUse.PRIVATE_RETAINED_METADATA
                                    || !repository.getCatalogDescriptor(descriptor.name()).equals(Optional.of(descriptor))) {
                                throw new IllegalStateException("Authoritative Paimon catalog deployment changed");
                            }
                            if (descriptor.storageContract() != null) serving.sealForPublication(descriptor);
                            CatalogStorageRoutingContract.validateRaw(descriptor.provider(), descriptor.properties());
                            var root = descriptor.properties().getOrDefault("warehouse", "");
                            if (!root.startsWith("s3://") && !root.startsWith("oss://")) {
                                throw new IllegalArgumentException("Expected an exclusive Paimon object-storage warehouse");
                            }
                        }
                    });
            return new Started(metadata, serving);
        } catch (RuntimeException | Error failure) {
            serving.shutdown();
            throw failure;
        }
    }

    private record Started(MetadataBootstrap metadata, PluginConnectorHandleFactory serving) implements AutoCloseable {
        @Override public void close() {
            try {
                metadata.shutdown();
            } finally {
                serving.shutdown();
            }
        }
    }
}
