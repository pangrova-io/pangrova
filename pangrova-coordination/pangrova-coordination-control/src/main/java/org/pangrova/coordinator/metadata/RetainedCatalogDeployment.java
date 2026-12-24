package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.enums.RetainedCatalogScope;
import java.util.Objects;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;

/** Current deployment authority surrounding retained source operations, never the cached handle alone. */
public final class RetainedCatalogDeployment {
    private final CatalogRegistry registry;
    private final String name;
    private final String tenant;
    private final String fingerprint;
    private final RetainedCatalogScope scope;


    private RetainedCatalogDeployment(CatalogRegistry registry, String name, String tenant,
            CatalogDescriptor observed, RetainedCatalogScope scope) {
        this.registry = registry;
        this.name = name;
        this.tenant = tenant;
        this.fingerprint = digest(observed);
        this.scope = scope;
        verifyCurrent();
    }

    /** Borrows the serving handle and checks its immutable descriptor against the tenant-visible deployment. */
    public static RetainedCatalogDeployment open(CatalogRegistry registry, String name, String tenant) {
        if (tenant == null || tenant.isBlank()) throw new IllegalArgumentException("Retained source lacks a tenant");
        return new RetainedCatalogDeployment(registry, name, tenant, registry.getCatalog(name).getDescriptor(),
                RetainedCatalogScope.SERVING_CONNECTOR);
    }

    /** The private authoritative Paimon host proves its own exact root without a public serving handle. */
    public static RetainedCatalogDeployment openPaimonMetadata(CatalogRegistry registry, String name, String tenant) {
        if (tenant == null || tenant.isBlank()) throw new IllegalArgumentException("Retained source lacks a tenant");
        var descriptor = registry.requireRetainedSourceDescriptor(name, tenant);
        if (!ConnectorFormat.PAIMON.connectorId().equals(descriptor.provider())) {
            throw new IllegalStateException("Authoritative retained metadata requires its exact Paimon deployment");
        }
        return new RetainedCatalogDeployment(registry, name, tenant, descriptor,
                RetainedCatalogScope.PAIMON_AUTHORITATIVE_METADATA);
    }

    /** Reopening a registered source requires its original exact deployment, never an initial capture. */
    public RetainedCatalogDeployment requireExpected(String expected) {
        if (!Sha256Digests.isSha256Hex(expected)) {
            throw new IllegalArgumentException("Retained source requires its original catalog deployment digest");
        }
        if (!expected.equals(fingerprint)) {
            throw new IllegalStateException("Retained source catalog differs from its admitted deployment");
        }
        return this;
    }

    /** Borrow the current serving handle. The captured authority itself owns no mutable plugin handle. */
    public CatalogHandle serving() {
        requireServingScope();
        var handle = registry.getCatalog(name);
        if (handle.getState() != CatalogState.ACTIVE || !fingerprint.equals(digest(handle.getDescriptor()))) {
            throw new IllegalStateException("Retained source catalog deployment changed");
        }
        return handle;
    }

    /** Retains the same query-owned handle and metadata, fenced by this exact current deployment. */
    public CatalogRegistry.QueryCatalog queryCatalog(ConnectorSession session) {
        requireServingScope();
        verifyCurrent();
        var selected = registry.queryCatalog(name, session);
        if (selected.handle().getState() != CatalogState.ACTIVE
                || !fingerprint.equals(digest(selected.handle().getDescriptor()))) {
            throw new IllegalStateException("Retained query catalog deployment changed");
        }
        verifyCurrent();
        return selected;
    }

    public String fingerprint() { return fingerprint; }

    /** Returns only the exact tenant-visible current declaration, not a connector handle. */
    public CatalogDescriptor descriptor() {
        var descriptor = scope == RetainedCatalogScope.PAIMON_AUTHORITATIVE_METADATA
                ? registry.requireRetainedSourceDescriptor(name, tenant)
                : registry.requireVisibleDescriptor(name, tenant);
        if (descriptor.state() != CatalogState.ACTIVE || !fingerprint.equals(digest(descriptor))) {
            throw new IllegalStateException("Retained source catalog deployment changed");
        }
        if (scope == RetainedCatalogScope.SERVING_CONNECTOR) serving();
        return descriptor;
    }

    private void requireServingScope() {
        if (scope != RetainedCatalogScope.SERVING_CONNECTOR) {
            throw new IllegalStateException("Authoritative Paimon metadata is not a serving connector");
        }
    }

    /** Must be called after connector I/O, including a successful empty enumeration. */
    public void verifyCurrent() {
        descriptor();
    }

    private static String digest(CatalogDescriptor descriptor) {
        return Sha256Digests.sha256Hex(CatalogExecutionBindingFactory.from(
                Objects.requireNonNull(descriptor)).toByteArray());
    }
}
