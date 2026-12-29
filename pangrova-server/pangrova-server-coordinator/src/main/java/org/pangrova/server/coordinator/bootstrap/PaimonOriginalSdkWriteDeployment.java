package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import javax.sql.DataSource;

import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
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

    /** Install against the original durable host with its explicit authoritative current-owner reader. */
    public OriginalSdkWriteRuntime open(PaimonAuthoritativeCatalogFactory catalogs, DataSource data,
            Function<String, Optional<ExecutionAnchor>> currentOwner) {
        return openRuntime(catalogs, data, currentOwner);
    }

    PaimonOriginalSdkWriteRuntime openRuntime(PaimonAuthoritativeCatalogFactory catalogs, DataSource data,
            Function<String, Optional<ExecutionAnchor>> currentOwner) {
        return new PaimonOriginalSdkWriteRuntime(this, catalogs, currentOwner,
                new org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications(data));
    }

    /** The same installed role borrows the exact original registered task tracker. */
    public org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange readExchange(
            OriginalSdkWriteRuntime installed,
            java.util.function.Function<String, org.pangrova.protocol.rest.task.SubmitTaskRequest> tasks,
            java.util.function.Function<String, String> workers) {
        if (!(installed instanceof PaimonOriginalSdkWriteRuntime runtime) || !runtime.owns(this)) {
            throw new IllegalArgumentException("Original read requires the same installed Paimon role");
        }
        return runtime.readExchange(tasks, workers);
    }
}
