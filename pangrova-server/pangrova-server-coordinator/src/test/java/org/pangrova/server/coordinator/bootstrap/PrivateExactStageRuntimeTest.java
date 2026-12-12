package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.security.api.secret.SecretReference;
import org.pangrova.security.audit.AuditEventEmitter;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.secret.file.FileSecretProvider;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual installed storage SPI, cluster secret generation and current Coordinator repository graph; no public entry. */
class PrivateExactStageRuntimeTest {
    @TempDir Path directory;

    @Test
    void privateHostOwnsActualInstalledOssScopeAndNeverRegistersPublicOrChildPorts() throws Exception {
        var db = MigratedPostgres.create();
        var catalog = new CatalogRegistry(CoordinatorBootstrap.loadTableStores(getClass().getClassLoader(), db),
                new PostgresCatalogDeploymentRepository(db));
        var access = new DynamicRbacAccessControl(new JdbcGrantStore(db), new JdbcRoleStore(db),
                new RowLevelSecurityFilter(new JdbcRowPolicyStore(db)), new ColumnMaskingProcessor(new JdbcColumnMaskStore(db)));
        var defaults = CoordinatorBootstrapConfig.withDefaults("private-fixture", 0);
        var config = new CoordinatorBootstrapConfig(defaults.core(), defaults.featureFlags(), defaults.query(),
                defaults.transport(), defaults.workerHealth(), null,
                new CoordinatorBootstrapConfig.SecurityConfig(Optional.empty(), "fixture-internal-secret", Map.of()),
                null);
        var keys = keyReferences();
        var file = new FileStorageConfig(Map.of("file.storage-backend", "oss",
                "file.storage.oss.bucket", "stage-fixture", "file.storage.oss.region", "cn-hangzhou",
                "file.storage.oss.endpoint", "https://storage.example.test", "file.storage.oss.prefix", "managed",
                "file.storage.oss.sse", "AES256", "file.storage.oss.path-style-access", "true"));
        try (var owner = new HighAvailabilityCoordinationService(
                    new org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease(db),
                    new JdbcExecutionAnchorStore(db));
                var remote = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider(),
                        "fixture-internal-secret");
                var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 50, 24, 1000));
                var runtime = StageImportRuntime.createPrivateExact(new StageImportRuntime.Dependencies(db, catalog,
                        access, config, new WorkerManager(new InMemoryWorkerRegistry()), new AuditEventEmitter(e -> {}),
                        new TenantResolver(new JdbcTenantStore(db)), owner), file, keys, new FileSecretProvider(directory))) {
            runtime.start(null, journal, null, remote);
            assertThat(runtime.publicResource()).isNull();
            assertThat(runtime.writeAdmission()).isNull();
            assertThat(runtime.privateResource()).isNotNull();
            assertThat(runtime.privateExactResource()).isNotNull();
            assertThatThrownBy(() -> runtime.start(null, journal, null, remote)).isInstanceOf(IllegalStateException.class);
            runtime.poll();
        } finally {
            catalog.shutdown();
        }
    }

    @Test
    void signedPreparationMatchesInstalledOssRootAndOriginalWorkerInventory() throws Exception {
        var file = new FileStorageConfig(Map.of("file.storage-backend", "oss",
                "file.storage.oss.bucket", "stage-fixture", "file.storage.oss.region", "cn-hangzhou",
                "file.storage.oss.endpoint", "https://storage.example.test", "file.storage.oss.prefix", "managed",
                "file.storage.oss.sse", "AES256", "file.storage.oss.path-style-access", "true"));
        var scope = StageImportRuntime.exactDestination(file, Optional.empty()).revisionScopeSha256();
        var release = new TrustedReleaseEvidence.Release("e".repeat(40), "file-fixture", "linux-x86_64", "7", "1");
        Path coordinator = Files.writeString(directory.resolve("coordinator"), "fixture coordinator");
        Path worker = Files.writeString(directory.resolve("worker"), "fixture worker");
        Path nativeArtifact = Files.writeString(directory.resolve("native"), "fixture native");
        var actual = TestWorkerInfoBuilder.canonicalInventory();
        Path inventory = Files.write(directory.resolve("inventory"), actual.toByteArray());
        Path report = Files.writeString(directory.resolve("report"), "fixture exact FILE preparation");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeArtifact), digest(inventory));
        var acceptance = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.FILE_EXACT_STAGE_PREPARATION,
                release, artifacts, "exact-file-fixture", digest(report), java.util.Set.of(scope));
        var keys = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signature = java.security.Signature.getInstance("Ed25519");
        signature.initSign(keys.getPrivate());
        signature.update(acceptance.canonicalPayload());
        var verified = TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, signature.sign(),
                new TrustedReleaseEvidence.Observation(
                        release, coordinator, worker, nativeArtifact, inventory, report));
        var exact = new TrustedExactStageRelease(verified, file, keyReferences());
        var role = exact.qualification();
        assertThat(role.matchesInventory(actual)).isTrue();
        assertThat(StageImportRuntime.exactDestination(exact.file(), Optional.of(role)).revisionScopeSha256())
                .isEqualTo(scope);
        assertThat(CoordinatorQueryReleasePolicies.unavailable().exactStage()).isEmpty();
    }

    private static String digest(Path artifact) throws java.io.IOException {
        return Sha256Digests.sha256Hex(Files.readAllBytes(artifact));
    }

    private FileCapabilityKeys keyReferences() throws Exception {
        byte[] key = new byte[32];
        new java.security.SecureRandom().nextBytes(key);
        try {
            Files.writeString(directory.resolve("first"), Base64.getEncoder().encodeToString(key));
        } finally {
            Arrays.fill(key, (byte) 0);
        }
        UUID generation = UUID.randomUUID();
        return new FileCapabilityKeys(generation, Map.of(generation, SecretReference.parse("file://first")));
    }
}
