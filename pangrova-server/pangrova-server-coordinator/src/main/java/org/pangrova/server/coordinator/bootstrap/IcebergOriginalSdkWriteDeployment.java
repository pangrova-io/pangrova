package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;

import java.util.Objects;
import java.util.function.BiPredicate;

/** Independently qualified private Iceberg original write role; ordinary startup does not install it. */
@Internal
public record IcebergOriginalSdkWriteDeployment(BiPredicate<CatalogExecutionBinding, String> qualification,
        long spoolLimit) {
    public IcebergOriginalSdkWriteDeployment {
        Objects.requireNonNull(qualification);
        if (spoolLimit <= 0) {
            throw new IllegalArgumentException("Expected original Iceberg SDK draft bounds");
        }
    }

    void requireQualified(CatalogDescriptor descriptor, String tenant) {
        if (tenant == null || tenant.isBlank() || !"iceberg".equals(descriptor.provider())
                || !descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant)
                || !qualification.test(CatalogExecutionBindingFactory.from(descriptor), tenant)) {
            throw new SecurityException("Managed INSERT is outside the qualified Iceberg deployment");
        }
    }
}
