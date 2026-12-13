package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceRecordedPlanningDeploymentTest {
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
}
