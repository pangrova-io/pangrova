package org.pangrova.coordinator.metadata;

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

    private RetainedCatalogDeployment(CatalogRegistry registry, String name, String tenant, CatalogHandle serving) {
        this.registry = registry;
        this.name = name;
        this.tenant = tenant;
        this.fingerprint = digest(serving.getDescriptor());
        verifyCurrent();
    }

    /** Borrows the serving handle and checks its immutable descriptor against the tenant-visible deployment. */
    public static RetainedCatalogDeployment open(CatalogRegistry registry, String name, String tenant) {
        if (tenant == null || tenant.isBlank()) throw new IllegalArgumentException("Retained source lacks a tenant");
        return new RetainedCatalogDeployment(registry, name, tenant, registry.getCatalog(name));
    }

    /** A null requested digest is used only by pre-enrollment legacy versions or for the initial capture. */
    public RetainedCatalogDeployment requireExpected(String expected) {
        if (expected != null && !expected.equals(fingerprint)) {
            throw new IllegalStateException("Retained source catalog differs from its admitted deployment");
        }
        return this;
    }

    /** Borrow the current serving handle. The captured authority itself owns no mutable plugin handle. */
    public CatalogHandle serving() {
        var handle = registry.getCatalog(name);
        if (handle.getState() != CatalogState.ACTIVE || !fingerprint.equals(digest(handle.getDescriptor()))) {
            throw new IllegalStateException("Retained source catalog deployment changed");
        }
        return handle;
    }

    /** Retains the same query-owned handle and metadata, fenced by this exact current deployment. */
    public CatalogRegistry.QueryCatalog queryCatalog(ConnectorSession session) {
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

    /** Must be called after connector I/O, including a successful empty enumeration. */
    public void verifyCurrent() {
        var descriptor = registry.requireVisibleDescriptor(name, tenant);
        if (descriptor.state() != CatalogState.ACTIVE || !fingerprint.equals(digest(descriptor))) {
            throw new IllegalStateException("Retained source catalog deployment changed");
        }
        serving();
    }

    private static String digest(CatalogDescriptor descriptor) {
        return Sha256Digests.sha256Hex(CatalogExecutionBindingFactory.from(
                Objects.requireNonNull(descriptor)).toByteArray());
    }
}
