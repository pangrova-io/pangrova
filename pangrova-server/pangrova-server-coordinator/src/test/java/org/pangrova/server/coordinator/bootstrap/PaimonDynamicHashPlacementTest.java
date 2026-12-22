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
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonDynamicHashCompactionReference;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonDynamicHashPlacementTest {
    @Test
    void onlyTheOriginalRootAndWorkerIncarnationMayBorrowTheOriginalGrant() {
        var deployment = new SourceCatalogDeployment("lake", UUID.randomUUID().toString(), 1);
        var declaration = new SourceCatalogDeclaration(deployment, "paimon", Map.of("metastore", "pangrova"),
                Set.of("tenant"));
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider(declaration.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
        var scope = new CatalogObjectMembership.Scope("a".repeat(64), "s3://bucket/tables/events");
        var root = root(deployment, "tenant", scope);
        var worker = TestWorkerInfoBuilder.active("qualified", "localhost", 8080, 8181);
        var restarted = TestWorkerInfoBuilder.active("qualified", "localhost", 8081, 8182,
                TestWorkerInfoBuilder.executionIdentity("qualified-new-incarnation"));
        var unrelated = TestWorkerInfoBuilder.active("unrelated", "localhost", 8082, 8183);
        var role = new PaimonDynamicHashCompactionQualification(catalog, root, Set.of(
                new PaimonDynamicHashCompactionQualification.Peer(worker.workerId(), worker.workerExecutionIdentity())));
        var placement = new PaimonDynamicHashPlacement(List.of(role));
        assertThat(placement.catalogPolicy().qualifies(declaration, publication(root))).isTrue();
        var otherRoot = root(deployment, "tenant", scope);
        assertThat(placement.catalogPolicy().qualifies(declaration, publication(otherRoot))).isFalse();
        var changed = new SourceCatalogDeclaration(deployment, "paimon",
                Map.of("metastore", "pangrova", "warehouse", "s3://other"), Set.of("tenant"));
        assertThat(placement.catalogPolicy().qualifies(changed, publication(root))).isFalse();

        var secured = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor").build();
        var grant = StageResourceGrant.newBuilder().setGrantId("original").setCpuSlots(2)
                .setObjectStoreReadBytes(8393).build();
        var grants = placement.grants((who, security, original) -> Optional.of(grant));
        var dynamic = work(catalog, root, true);
        var tooSmall = placement.grants((who, security, original) ->
                Optional.of(grant.toBuilder().setObjectStoreReadBytes(8392).build()));
        assertThat(tooSmall.grant(worker, secured, dynamic)).isEmpty();
        assertThat(grants.grant(worker, secured, dynamic)).containsSame(grant);
        assertThat(grants.forPlacement(secured, dynamic).apply(restarted)).isEmpty();
        assertThat(grants.grant(unrelated, secured, dynamic)).isEmpty();
        assertThat(grants.grant(worker, secured, work(catalog, otherRoot, true))).isEmpty();
        assertThat(grants.grant(worker, secured.toBuilder().setTenantId("other").build(), dynamic)).isEmpty();
        assertThat(grants.grant(worker, secured,
                work(catalog.toBuilder().setCatalogRevision(2).build(), root, true))).isEmpty();
        assertThat(grants.grant(unrelated, secured, work(catalog, root, false))).containsSame(grant);
        var disabled = new PaimonDynamicHashPlacement(List.of()).grants((who, security, original) -> Optional.of(grant));
        assertThat(disabled.grant(worker, secured, dynamic)).isEmpty();
    }

    private static PaimonRetainedPublication.Root root(SourceCatalogDeployment deployment, String tenant,
            CatalogObjectMembership.Scope scope) {
        return new PaimonRetainedPublication.Root(deployment, tenant, UUID.randomUUID(), "main", "db",
                "events", scope, 0, "b".repeat(64));
    }

    private static PaimonRetainedPublication publication(PaimonRetainedPublication.Root root) {
        return new PaimonRetainedPublication(root, UUID.randomUUID(), 1,
                "c".repeat(64), "d".repeat(64), "e".repeat(64), 1);
    }

    private static CompactionStageCodec.Work work(CatalogExecutionBinding catalog,
            PaimonRetainedPublication.Root root, boolean dynamic) {
        var source = new TableVersionToken("PAIMON", "1");
        var run = new ConnectorMaintenanceRun(root.tableUuid(), UUID.randomUUID(), "leader", 1, source.token());
        var plan = new CompactionPlan(run, new TableIdentity("PAIMON", root.tableUuid().toString(),
                root.scope().tableRoot(), root.schemaFingerprint()), source, "a".repeat(64),
                new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        int version = dynamic ? PaimonDynamicHashCompactionReference.WIRE_VERSION : 1;
        String header = Base64.getEncoder().encodeToString(ByteBuffer.allocate(8).putInt(version).putInt(0).array());
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope("b".repeat(64), "c".repeat(64),
                OptionalInt.of(0)), "d".repeat(64), header, 2, 100, 4096);
        return new CompactionStageCodec.Work(catalog, "db", "events", 0,
                new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
    }
}
