package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionAuthority;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.postgresql.ds.PGSimpleDataSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonLookupMorPlacementTest {
    @Test
    void onlyTheOriginalRootAndWorkerIncarnationMayBorrowTheOriginalGrant() throws Exception {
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
        var role = new PaimonLookupMorCompactionQualification(catalog, root, Set.of(
                new PaimonLookupMorCompactionQualification.Peer(worker.workerId(), worker.workerExecutionIdentity())));
        var placement = new PaimonLookupMorPlacement(List.of(role));
        assertThat(placement.catalogPolicy().qualifies(declaration, publication(root))).isTrue();
        var otherRoot = root(deployment, "tenant", scope);
        assertThat(placement.catalogPolicy().qualifies(declaration, publication(otherRoot))).isFalse();
        var changed = new SourceCatalogDeclaration(deployment, "paimon",
                Map.of("metastore", "pangrova", "warehouse", "s3://other"), Set.of("tenant"));
        assertThat(placement.catalogPolicy().qualifies(changed, publication(root))).isFalse();
        assertRecoveryAuthority(declaration, publication(root), publication(otherRoot), changed,
                placement.catalogPolicy());

        var secured = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor").build();
        var grant = StageResourceGrant.newBuilder().setGrantId("original").setCpuSlots(2)
                .setObjectStoreReadBytes(8393).build();
        var grants = placement.grants((who, security, original) -> Optional.of(grant));
        var lookup = work(catalog, root, true);
        var tooSmall = placement.grants((who, security, original) ->
                Optional.of(grant.toBuilder().setObjectStoreReadBytes(8392).build()));
        assertThat(tooSmall.grant(worker, secured, lookup)).isEmpty();
        assertThat(grants.grant(worker, secured, lookup)).containsSame(grant);
        assertThat(grants.forPlacement(secured, lookup).apply(restarted)).isEmpty();
        assertThat(grants.grant(unrelated, secured, lookup)).isEmpty();
        var otherName = new CompactionStageCodec.Work(catalog, "db", "wrong", 0, lookup.attempt());
        assertThat(grants.grant(worker, secured, otherName)).isEmpty();
        assertThat(grants.grant(worker, secured, work(catalog, otherRoot, true))).isEmpty();
        assertThat(grants.grant(worker, secured.toBuilder().setTenantId("other").build(), lookup)).isEmpty();
        assertThat(grants.grant(worker, secured,
                work(catalog.toBuilder().setCatalogRevision(2).build(), root, true))).isEmpty();
        assertThat(grants.grant(unrelated, secured, work(catalog, root, false))).containsSame(grant);
        var disabled = new PaimonLookupMorPlacement(List.of()).grants((who, security, original) -> Optional.of(grant));
        assertThat(disabled.grant(worker, secured, lookup)).isEmpty();
    }

    private static void assertRecoveryAuthority(SourceCatalogDeclaration original,
            PaimonRetainedPublication publication, PaimonRetainedPublication unrelated,
            SourceCatalogDeclaration changed, PaimonCompactionAuthority.LookupMorQualification policy)
            throws Exception {
        var data = new PGSimpleDataSource();
        try (var inventory = ConnectorPluginInventory.open(PaimonLookupMorPlacementTest.class.getClassLoader(),
                ConnectorRole.COORDINATOR, Optional.empty(), ConnectorServiceContracts.INSTANCE)) {
            var format = inventory.bundledService("paimon", PaimonCatalogFormat.class);
            var store = new JdbcTableControlStore(data);
            var active = PaimonAuthoritativeCatalogFactory.create(data, ignored -> {
                throw new AssertionError("Constructing HA authority must not resolve a credential");
            }, new JdbcCurrentModelAuthority(), format, store, PaimonCompactionAuthority.MowQualification.NONE,
                    PaimonCompactionAuthority.DynamicHashQualification.NONE, policy).orElseThrow();
            var field = JdbcPaimonCompactionAuthority.class.getDeclaredField("lookupMor");
            field.setAccessible(true);
            var installed = (PaimonCompactionAuthority.LookupMorQualification)
                    field.get(active.recoveryAuthority(original.deployment()));
            assertThat(installed).isSameAs(policy);
            assertThat(installed.qualifies(original, publication)).isTrue();
            assertThat(installed.qualifies(original, unrelated)).isFalse();
            assertThat(installed.qualifies(changed, publication)).isFalse();
            var inactive = PaimonAuthoritativeCatalogFactory.create(data, ignored -> {
                throw new AssertionError("Constructing HA authority must not resolve a credential");
            }, new JdbcCurrentModelAuthority(), format, store).orElseThrow();
            var withheld = (PaimonCompactionAuthority.LookupMorQualification)
                    field.get(inactive.recoveryAuthority(original.deployment()));
            assertThat(withheld).isSameAs(PaimonCompactionAuthority.LookupMorQualification.NONE);
            assertThat(withheld.qualifies(original, publication)).isFalse();
        }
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
            PaimonRetainedPublication.Root root, boolean lookup) {
        var source = new TableVersionToken("PAIMON", "1");
        var run = new ConnectorMaintenanceRun(root.tableUuid(), UUID.randomUUID(), "leader", 1, source.token());
        var plan = new CompactionPlan(run, new TableIdentity("PAIMON", root.tableUuid().toString(),
                root.scope().tableRoot(), root.schemaFingerprint()), source, "a".repeat(64),
                new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        var reference = new PaimonLookupMorCompactionReference(
                1, UUID.randomUUID(), 0, 2, 3, 100, "d".repeat(64), "e".repeat(64));
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope("b".repeat(64), "c".repeat(64),
                OptionalInt.of(0)), lookup ? reference.digest() : "f".repeat(64),
                lookup ? reference.wire() : "ordinary-paimon-group", 2, 100, 4096);
        return new CompactionStageCodec.Work(catalog, "db", "events", 0,
                new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
    }
}
