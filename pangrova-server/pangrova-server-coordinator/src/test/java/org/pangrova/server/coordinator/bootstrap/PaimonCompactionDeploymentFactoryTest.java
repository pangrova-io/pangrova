package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.CoordinatorOptions;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.coordinator.query.statement.PaimonWorkerStageOperations;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Deployment assembly, not SDK execution or a declaration of full physical acceptance. */
class PaimonCompactionDeploymentFactoryTest {
    @TempDir
    Path directory;

    private static final CompactionPlan.Budget BUDGET =
            new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096);
    private static final PaimonCompactionDeploymentFactory.Run RUN =
            new PaimonCompactionDeploymentFactory.Run(2, 30000, BUDGET, 60000, 2, 2, 200, 100);

    @Test
    void roleClasspathLoadsConcreteConfiguredProviderAndStartsItsActualTlsOwner() throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var identity = ca.issue("coordinator", "localhost", false);
            int port;
            try (var reserved = new ServerSocket(0, 1, InetAddress.getByName("localhost"))) {
                port = reserved.getLocalPort();
            }
            var listener = new PaimonCompactionDeploymentFactory.Listener("localhost", port,
                    identity.certificateChain().toString(), identity.privateKey().toString(), ca.root().toString(),
                    4, 2, 4, 5000);
            var peerCredential = UUID.randomUUID().toString();
            var worker = worker(Files.writeString(directory.resolve("deployment-peer"), peerCredential));
            var manifest = new PaimonCompactionDeploymentFactory.Manifest(1, listener, RUN,
                    List.of(catalog()), List.of(worker));
            var file = directory.resolve("qualified-deployment.json");
            JsonMapperFactory.writer().writeValue(file.toFile(), manifest);
            var configured = PangrovaConfiguration.fromYaml(Map.of(
                    CoordinatorOptions.COMPACTION_DEPLOYMENT_PROVIDER.key(), "paimon-static",
                    "coordinator.compaction.deployment.properties.manifest-file", file.toString()));
            var config = CoordinatorBootstrapConfig.withDefaults("coordinator", 0);
            var deployment = CoordinatorCompactionDeployments.prepare(configured, config).orElseThrow();
            assertThat(deployment.maxActiveRuns()).isEqualTo(2);
            // Merely starting transport does not execute any durable stage operation.
            var tasks = (CompactionWorkerTaskAuthority) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[] {CompactionWorkerTaskAuthority.class},
                    (proxy, method, arguments) -> { throw new AssertionError("No stage was admitted"); });
            try (var operations = new PaimonWorkerStageOperations(tasks,
                    catalog -> { throw new AssertionError("No format authority is opened"); })) {
                var conflicting = new CoordinatorBootstrapConfig(config.core(), config.featureFlags(), config.query(),
                        config.transport(), config.workerHealth(), null,
                        CoordinatorBootstrapConfig.SecurityConfig.internalRequestsOnly(peerCredential), null);
                var invalid = CoordinatorCompactionDeployments.prepare(configured, conflicting).orElseThrow();
                assertThatThrownBy(() -> invalid.stageControl().start(operations))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("independently provisioned");
                try (var transport = deployment.stageControl().start(operations)) {
                    assertThat(transport).isInstanceOf(PaimonStageControlTransport.class);
                    assertThat(((PaimonStageControlTransport) transport).address().getPort()).isEqualTo(port);
                }
            }
        }
    }

    @Test
    void stageGrantUsesTheExactConfiguredCatalogWorkerIncarnationAndFiniteBudget() {
        var catalog = catalog();
        var worker = worker(directory.resolve("provisioned"));
        var policy = new PaimonCompactionDeploymentPolicy(RUN.limits(), List.of(catalog), List.of(worker));
        var work = work(catalog);
        var grant = policy.grant(worker.key(), HealthState.ACTIVE, 8192, "tenant", work).orElseThrow();
        assertThat(grant.getCpuSlots()).isEqualTo(1);
        assertThat(grant.getJvmHeapBytes()).isEqualTo(8192);
        assertThat(grant.getSpillBytes()).isEqualTo(16384);
        assertThat(grant.getObjectStoreReadBytes()).isEqualTo(16384);
        assertThat(grant.getObjectStoreWriteBytes()).isEqualTo(16384);
        assertThat(policy.grant(worker.key(), HealthState.ACTIVE, 4096, "tenant", work)).isEmpty();
    }

    @Test
    void deploymentCannotPrepareWhenPhysicalEnvelopeIsSmallerThanItsAdmittedBudget() {
        var worker = worker(directory.resolve("provisioned"));
        var smaller = new PaimonCompactionDeploymentPolicy.PeerResources(worker.workerId(),
                worker.admissionDomainId(), worker.incarnationId(), worker.credentialFile(), worker.tenants(),
                1, 1024, 16384, 16384, 16384);
        assertThatThrownBy(() -> new PaimonCompactionDeploymentPolicy(
                RUN.limits(), List.of(catalog()), List.of(smaller)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("does not cover");
    }

    private static PaimonCompactionDeploymentPolicy.CatalogScope catalog() {
        return new PaimonCompactionDeploymentPolicy.CatalogScope(
                "catalog", UUID.randomUUID().toString(), 1, "a".repeat(64), "tenant");
    }

    private static PaimonCompactionDeploymentPolicy.PeerResources worker(Path credential) {
        return new PaimonCompactionDeploymentPolicy.PeerResources("worker", UUID.randomUUID().toString(),
                UUID.randomUUID().toString(), credential.toString(), Set.of("tenant"),
                1, 8192, 16384, 16384, 16384);
    }

    private static CompactionStageCodec.Work work(PaimonCompactionDeploymentPolicy.CatalogScope catalog) {
        var source = new TableVersionToken("PAIMON", "1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, source.token());
        var plan = new CompactionPlan(run, new TableIdentity("PAIMON", "physical", "warehouse", "schema"),
                source, "b".repeat(64), BUDGET);
        var group = new CompactionPlan.Group(0,
                new CompactionPlan.Scope("c".repeat(64), "d".repeat(64), OptionalInt.of(0)),
                "e".repeat(64), "inventory", 1, 10, 4096);
        return new CompactionStageCodec.Work(catalog.binding(), "schema", "table", 0,
                new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
    }
}
