package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceRecordedPlanningDeploymentTest {
    @Test
    void hostedResolutionRejectsChangedServingScopeBeforeBorrowingAnyOwner() {
        var catalog = new org.pangrova.metadata.api.catalog.CatalogDescriptor("lance_source",
                org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "lance",
                org.pangrova.metadata.api.enums.CatalogState.ACTIVE, Map.of("warehouse", "s3://warehouse"),
                "", Set.of("tenant"), "owner", 7);
        var binding = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(catalog);
        var profile = new LanceOrdinaryRewriteGroup.Profile(64, 4096, 4096, 16, 4, 4096, 0, 4,
                1024, 1024, 4, 64, 4096, 0);
        for (var scope : List.of(new LanceCompactionCatalogs.Scope(binding, "other", profile),
                new LanceCompactionCatalogs.Scope(binding.toBuilder().setCatalogRevision(8).build(),
                        "tenant", profile))) {
            assertThatThrownBy(() -> LanceCompactionCatalogs.resolve(scope, name -> Optional.of(catalog),
                    null, null, ignored -> { throw new AssertionError("Rejected scope opened an authority"); }))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("exact qualified Lance catalog is not serving");
        }
    }

    @Test
    void catalogQualificationCannotExtendTenantOrReuseAnotherDeploymentRevision() {
        var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lance_source", "owner", 7),
                "lance", Map.of("warehouse", "s3://warehouse"), Set.of("tenant"));
        var typed = CatalogExecutionBinding.newBuilder().setCatalogName("lance_source")
                .setCatalogIncarnationId("owner").setCatalogRevision(7).setConnectorProvider("lance")
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
        var owner = ManagedSourceCatalog.class.cast(Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{ManagedSourceCatalog.class},
                (ignored, method, arguments) -> { throw new AssertionError(method); }));
        var profile = new LanceOrdinaryRewriteGroup.Profile(64, 4096, 4096, 16, 4, 4096, 0, 4,
                1024, 1024, 4, 64, 4096, 0);
        var options = new HashMap<>(Map.of("warehouse", "s3://warehouse"));
        var qualified = new LanceRecordedCompactionDeployment.Catalog(typed, "tenant", declaration, owner,
                options, profile);
        options.put("warehouse", "s3://another");
        assertThat(qualified.originalOptions()).containsEntry("warehouse", "s3://warehouse");
        assertThatThrownBy(() -> new LanceRecordedCompactionDeployment.Catalog(typed, "another", declaration,
                owner, options, profile)).hasMessageContaining("exact qualified deployment and tenant");
        assertThatThrownBy(() -> new LanceRecordedCompactionDeployment.Catalog(
                typed.toBuilder().setCatalogRevision(8).build(), "tenant", declaration, owner, options, profile))
                .hasMessageContaining("exact qualified deployment and tenant");
    }

    @Test
    void rewriteRequiresTheProvisionedProfileAndRoomForBothMemoryPools() {
        var profile = new LanceOrdinaryRewriteGroup.Profile(64, 4096, 4096, 16, 4, 4096, 0, 4,
                1024, 1024, 4, 64, 4096, 0);
        var budget = new CompactionPlan.Budget(4, 65536, 8, 4096, profile.nativeBytes(), 4, 4096);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId(UUID.randomUUID().toString()).setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1}))
                .setConnectorProvider("lance").build();
        var template = stage(catalog, "LANCE", "s3://warehouse/table", budget).attempt();
        var typed = new LanceOrdinaryRewriteGroup("a".repeat(64), template.plan().fingerprint(), 0,
                "b".repeat(64), "d".repeat(64), 1, 10, 1, profile);
        var group = new CompactionPlan.Group(0, template.group().scope(), typed.inventorySha256(),
                typed.inputReference(), 1, 10, profile.nativeBytes());
        var attempt = new CompactionStage.Attempt(template.plan(), group, template.attemptId());
        var base = StageResourceGrant.newBuilder().setJvmHeapBytes(profile.nativeBytes()).setCpuSlots(1).build();
        long available = base.getJvmHeapBytes() + profile.nativeBytes();
        assertThat(LanceCompactionDeploymentFactory.rewriteGrant(base, available, attempt, profile))
                .contains(base.toBuilder().setNativeMemoryBytes(profile.nativeBytes()).build());
        assertThat(LanceCompactionDeploymentFactory.rewriteGrant(base, available - 1, attempt, profile)).isEmpty();
        var changed = new LanceOrdinaryRewriteGroup.Profile(64, 4096, 4096, 16, 4, 4096, 0, 8,
                1024, 1024, 4, 64, 4096, 0);
        assertThatThrownBy(() -> LanceCompactionDeploymentFactory.rewriteGrant(base, available, attempt, changed))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("provisioned rewrite profile");
    }

    @Test
    void lanceUsesOnlyItsExplicitScopedPhysicalGrantAndKeepsOtherFormatPolicy() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId(UUID.randomUUID().toString()).setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1}))
                .setConnectorProvider("lance").build();
        var tenant = SecurityContext.newBuilder().setTenantId("tenant").build();
        var budget = new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096);
        var limits = new WorkerCompactionRunHost.Limits(budget, Duration.ofSeconds(60),
                1, 1, Duration.ofSeconds(1), Duration.ofSeconds(1));
        var original = StageResourceGrant.newBuilder().setCpuSlots(2).build();
        var lance = StageResourceGrant.newBuilder().setCpuSlots(3).build();
        var stages = new LanceRecordedCompactionDeployment.StageAdmission(limits,
                (worker, security, work) -> Optional.of(lance));
        var grants = LanceRecordedCompactionDeployment.qualifiedStageGrants(
                (worker, security, work) -> Optional.of(original), stages,
                Set.of(new LanceRecordedCompactionDeployment.CatalogTenant(catalog, "tenant")));
        var work = stage(catalog, "LANCE", "s3://warehouse/table", budget);
        assertThat(grants.grant(null, tenant, work)).contains(lance);
        assertThat(grants.forPlacement(tenant, work).apply(null)).contains(lance);
        assertThat(grants.grant(null, tenant.toBuilder().setTenantId("other").build(), work)).isEmpty();
        assertThat(grants.forPlacement(tenant, stage(catalog.toBuilder().setCatalogRevision(2).build(),
                "LANCE", "s3://warehouse/table", budget)).apply(null)).isEmpty();
        assertThat(grants.grant(null, tenant, stage(catalog, "LANCE", "oss://warehouse/table", budget))).isEmpty();
        assertThat(grants.grant(null, tenant, stage(catalog, "LANCE", "s3://warehouse/table",
                new CompactionPlan.Budget(4, 65536, 8, 8192, 4096, 4, 4096)))).isEmpty();
        var iceberg = catalog.toBuilder().setConnectorProvider("iceberg").build();
        assertThat(grants.grant(null, tenant, stage(iceberg, "ICEBERG", "s3://warehouse/table", budget)))
                .contains(original);
    }

    private static CompactionStageCodec.Work stage(CatalogExecutionBinding catalog, String format,
            String location, CompactionPlan.Budget budget) {
        var source = new TableVersionToken(format, "1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, source.token());
        var plan = new CompactionPlan(run, new TableIdentity(format, "physical", location, "schema"),
                source, "a".repeat(64), budget);
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope("b".repeat(64), "c".repeat(64),
                OptionalInt.of(0)), "d".repeat(64), "inventory", 1, 10, 4096);
        return new CompactionStageCodec.Work(catalog, "schema", "table", 0,
                new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
    }
}
