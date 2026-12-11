package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonMowPlacementTest {
    @Test
    void independentlyProvisionedCatalogKeepsTheExactExistingDeclaration() {
        var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("catalog",
                UUID.randomUUID().toString(), 1), "paimon", Map.of("metastore", "pangrova"), Set.of("tenant"));
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(declaration.deployment().catalog())
                .setCatalogIncarnationId(declaration.deployment().incarnation()).setCatalogRevision(1)
                .setConnectorProvider(declaration.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
        var peer = new PaimonMowCompactionQualification.Peer("mow-worker",
                new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(UUID.randomUUID().toString(),
                        UUID.randomUUID().toString()));
        var placement = new PaimonMowPlacement(List.of(new PaimonMowCompactionQualification(catalog, "tenant",
                Set.of(peer))));
        assertThat(placement.catalogPolicy().qualifies(declaration, "tenant")).isTrue();
    }

    @Test
    void originalQualifiedMowRoleRetainsTheExistingGrantAndCatalogFingerprint() {
        var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("catalog",
                UUID.randomUUID().toString(), 1), "paimon", Map.of("metastore", "pangrova"), Set.of("tenant"));
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(declaration.deployment().catalog())
                .setCatalogIncarnationId(declaration.deployment().incarnation()).setCatalogRevision(1)
                .setConnectorProvider(declaration.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
        var worker = TestWorkerInfoBuilder.active("mow-worker", "localhost", 8080, 8181);
        var peer = new PaimonMowCompactionQualification.Peer(worker.workerId(), worker.workerExecutionIdentity());
        var role = new PaimonMowCompactionQualification(catalog, "tenant", Set.of(peer));
        var placement = new PaimonMowPlacement(List.of(role));
        var original = StageResourceGrant.newBuilder().setGrantId("original").setCpuSlots(2)
                .setJvmHeapBytes(4096).setSpillBytes(16384).setObjectStoreReadBytes(8393)
                .setObjectStoreWriteBytes(4096).build();
        var tenant = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor").build();
        var work = work(catalog, true);
        var grants = placement.grants((selected, security, stage) -> Optional.of(original));
        assertThat(placement.catalogPolicy().qualifies(declaration, "tenant")).isTrue();
        assertThat(grants.forPlacement(tenant, work).apply(worker)).contains(original);
        assertThat(grants.grant(worker, tenant, work)).contains(original);
        var ordinary = new PaimonMowPlacement(List.of()).grants((selected, security, stage) -> Optional.of(original));
        assertThat(ordinary.grant(worker, tenant, work(catalog, false))).contains(original);
    }

    @Test
    void skipsExactInsufficientWorkerWithoutChangingTheNextEligibleGrant() {
        var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("catalog",
                UUID.randomUUID().toString(), 1), "paimon", Map.of("metastore", "pangrova"), Set.of("tenant"));
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(declaration.deployment().catalog())
                .setCatalogIncarnationId(declaration.deployment().incarnation()).setCatalogRevision(1)
                .setConnectorProvider(declaration.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
        var low = TestWorkerInfoBuilder.active("low", "localhost", 8080, 8181);
        var next = TestWorkerInfoBuilder.active("next", "localhost", 8081, 8182);
        var role = new PaimonMowCompactionQualification(catalog, "tenant", Set.of(
                new PaimonMowCompactionQualification.Peer(low.workerId(), low.workerExecutionIdentity()),
                new PaimonMowCompactionQualification.Peer(next.workerId(), next.workerExecutionIdentity())));
        var original = StageResourceGrant.newBuilder().setGrantId("unchanged").setCpuSlots(2)
                .setJvmHeapBytes(4096).setSpillBytes(16384).setObjectStoreReadBytes(8392)
                .setObjectStoreWriteBytes(4096).build();
        var legal = original.toBuilder().setObjectStoreReadBytes(8393).build();
        var secured = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor").build();
        var work = work(catalog, true);
        var policy = new PaimonMowPlacement(List.of(role)).grants((worker, security, stage) ->
                Optional.of(worker.equals(low) ? original : legal));
        var candidates = policy.forPlacement(secured, work);

        assertThat(candidates.apply(low)).isEmpty();
        assertThat(policy.grant(low, secured, work)).isEmpty();
        assertThat(Stream.of(low, next).filter(worker -> candidates.apply(worker).isPresent()).findFirst())
                .contains(next);
        assertThat(candidates.apply(next)).containsSame(legal);
        assertThat(policy.grant(next, secured, work)).containsSame(legal);
        assertThat(policy.grant(low, secured, work(catalog, false))).containsSame(original);

        assertThat(PaimonMowCompactionReference.metadataReadBytes(work.attempt(), 8391)).isZero();
        assertThat(PaimonMowCompactionReference.metadataReadBytes(work.attempt(), 8392)).isZero();
        assertThat(PaimonMowCompactionReference.metadataReadBytes(work.attempt(), 8393)).isOne();
        assertThat(PaimonMowCompactionReference.metadataReadBytes(work.attempt(), Long.MAX_VALUE))
                .isEqualTo(Long.MAX_VALUE - 8392);
    }

    private static CompactionStageCodec.Work work(CatalogExecutionBinding catalog, boolean mow) {
        var source = new TableVersionToken("PAIMON", "1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, source.token());
        var plan = new CompactionPlan(run, new TableIdentity("PAIMON", "physical", "/tmp/table", "schema"),
                source, "a".repeat(64), new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        var reference = new PaimonMowCompactionReference(1, 0, 2, 3, 100, "e".repeat(64), "f".repeat(64));
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope("b".repeat(64), "c".repeat(64),
                OptionalInt.of(0)), mow ? reference.digest() : "d".repeat(64),
                mow ? reference.wire() : "inventory", 2, 100, 4096);
        return new CompactionStageCodec.Work(catalog, "schema", "table", 0,
                new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
    }
}
