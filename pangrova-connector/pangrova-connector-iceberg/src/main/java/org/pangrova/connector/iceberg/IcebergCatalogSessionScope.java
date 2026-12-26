package org.pangrova.connector.iceberg;

import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.apache.iceberg.catalog.Catalog;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * Scoped per-call catalog session identity for the Meta-managed Iceberg
 * catalog. The SDK Catalog object is shared by the catalog owner, while each
 * metadata/DDL operation carries its own authenticated ConnectorSession.
 * No context is cached across calls or inherited by another session.
 */
public final class IcebergCatalogSessionScope {
    private static final ThreadLocal<ManagedTableCatalogAuthority.Actor> CURRENT = new ThreadLocal<>();

    private IcebergCatalogSessionScope() {}

    /** Runs an action under the authenticated session actor and restores any enclosing scope. */
    public static <T> T run(ConnectorSession session, Supplier<T> action) {
        Objects.requireNonNull(action, "action");
        ManagedTableCatalogAuthority.Actor actor = actor(session);
        ManagedTableCatalogAuthority.Actor previous = CURRENT.get();
        if (previous != null && !previous.equals(actor)) {
            throw new SecurityException("Nested Iceberg catalog session differs from the active session");
        }
        CURRENT.set(actor);
        try {
            return action.get();
        } finally {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        }
    }

    /** Runs an action under the authenticated session actor and restores any enclosing scope. */
    public static void run(ConnectorSession session, Runnable action) {
        run(session, () -> {
            action.run();
            return null;
        });
    }

    /** Runs an SDK catalog operation under the session actor only for the Meta-managed catalog. */
    public static <T> T withCatalog(Catalog catalog, ConnectorSession session, Supplier<T> action) {
        Objects.requireNonNull(action, "action");
        if (catalog instanceof MetaIcebergCatalog) return run(session, action);
        return action.get();
    }

    /** Runs an SDK catalog action under the session actor only for the Meta-managed catalog. */
    public static void withCatalog(Catalog catalog, ConnectorSession session, Runnable action) {
        Objects.requireNonNull(action, "action");
        if (catalog instanceof MetaIcebergCatalog) run(session, action);
        else action.run();
    }

    /** Requires an explicit authenticated actor scope for a Meta-managed catalog operation. */
    public static ManagedTableCatalogAuthority.Actor requireCurrent() {
        ManagedTableCatalogAuthority.Actor actor = CURRENT.get();
        if (actor == null) {
            throw new SecurityException("Managed Iceberg catalog operation requires an authenticated session scope");
        }
        return actor;
    }

    /** Returns the active actor when already inside a scope, or null outside one. */
    public static ManagedTableCatalogAuthority.Actor currentOrNull() {
        return CURRENT.get();
    }

    /** Runs an action under one explicit actor and restores any enclosing identical scope. */
    public static <T> T run(ManagedTableCatalogAuthority.Actor actor, Supplier<T> action) {
        Objects.requireNonNull(actor, "actor");
        Objects.requireNonNull(action, "action");
        ManagedTableCatalogAuthority.Actor previous = CURRENT.get();
        if (previous != null && !previous.equals(actor)) {
            throw new SecurityException("Nested Iceberg catalog session differs from the active session");
        }
        CURRENT.set(actor);
        try {
            return action.get();
        } finally {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        }
    }

    /** Runs a runnable under one explicit actor and restores any enclosing identical scope. */
    public static void run(ManagedTableCatalogAuthority.Actor actor, Runnable action) {
        run(actor, () -> {
            action.run();
            return null;
        });
    }

    /** Runs a captured action under its original actor; absent actor stays unscoped. */
    public static void runCaptured(ManagedTableCatalogAuthority.Actor actor, Runnable action) {
        if (actor == null) {
            action.run();
        } else {
            run(actor, action);
        }
    }

    private static ManagedTableCatalogAuthority.Actor actor(ConnectorSession session) {
        if (session == null) {
            throw new SecurityException("Managed Iceberg catalog operation requires a ConnectorSession");
        }
        String tenant = session.getProperties().get("tenant_id");
        String principal = session.getUser();
        if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank()) {
            throw new SecurityException(
                    "Managed Iceberg catalog operation requires authenticated tenant_id and principal");
        }
        return new ManagedTableCatalogAuthority.Actor(tenant, principal);
    }
}
