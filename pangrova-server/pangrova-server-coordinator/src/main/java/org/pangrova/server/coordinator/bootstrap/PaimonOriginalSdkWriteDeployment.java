package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;

import java.nio.file.Path;
import java.util.Objects;
import java.util.function.BiPredicate;

/** Explicit trusted deployment role; ordinary startup neither installs nor discovers this qualification. */
@Internal
public record PaimonOriginalSdkWriteDeployment(BiPredicate<CatalogExecutionBinding, String> qualification,
        Path drafts) {
    public PaimonOriginalSdkWriteDeployment {
        Objects.requireNonNull(qualification);
        Objects.requireNonNull(drafts);
        if (!drafts.isAbsolute()) throw new IllegalArgumentException("Expected an owned original SDK draft directory");
    }

    void requireQualified(CatalogDescriptor descriptor, String tenant) {
        if (tenant == null || tenant.isBlank() || !ConnectorFormat.PAIMON.connectorId().equals(descriptor.provider())
                || !descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant)
                || !qualification.test(CatalogExecutionBindingFactory.from(descriptor), tenant)) {
            throw new SecurityException("Managed INSERT is outside the qualified Paimon deployment");
        }
    }

    /** Borrow the exact installed artifact for this pre-existing trusted role. */
    public ConnectorServiceLease<PaimonCatalogFormat> acquireFormat(ConnectorServiceAccess services) {
        return Objects.requireNonNull(services).acquireService(ConnectorFormat.PAIMON.connectorId(),
                PaimonCatalogFormat.class)
                .orElseThrow(() -> new IllegalStateException(
                        "Original SDK writes require the installed Paimon format"));
    }
}
