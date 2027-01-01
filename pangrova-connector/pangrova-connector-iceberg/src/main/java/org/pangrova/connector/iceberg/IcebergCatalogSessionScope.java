package org.pangrova.connector.iceberg;

import org.apache.iceberg.catalog.Catalog;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Actor;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Objects;
import java.util.function.Supplier;

/** Per-call Meta catalog identity. Only a session with the original owner can enter its query. */
@ThreadSafe
public final class IcebergCatalogSessionScope {
    private static final ThreadLocal<SessionAdmission> CURRENT = new ThreadLocal<>();

    private IcebergCatalogSessionScope() {}

    private record SessionAdmission(Actor actor, ConnectorQueryAuthority owner, String queryId) {
        private static SessionAdmission from(ConnectorSession session) {
            if (session == null) {
                throw new SecurityException("Managed Iceberg catalog operation requires a ConnectorSession");
            }
            String tenant = session.getProperties().get("tenant_id");
            String principal = session.getUser();
            if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank()) {
                throw new SecurityException(
                        "Managed Iceberg catalog operation requires authenticated tenant_id and principal");
            }
            var query = session.getQueryAuthority().orElse(null);
            return new SessionAdmission(new Actor(tenant, principal), query, query == null ? null : query.queryId());
        }

        private void requireLive() {
            if (owner != null && (queryId == null || queryId.isBlank() || owner.isClosed()
                    || !queryId.equals(owner.queryId()))) {
                throw new SecurityException("Iceberg query admission closed or changed");
            }
        }

        private void requireSame(SessionAdmission next) {
            if (next == null || !actor.equals(next.actor) || owner != next.owner
                    || !Objects.equals(queryId, next.queryId)) {
                throw new SecurityException("Nested Iceberg catalog session differs from the active session");
            }
        }

        private void requireCommit(DistributedWriteCommitContext context) {
            if (!actor.tenant().equals(context.tenantId()) || !actor.principal().equals(context.principal())
                    || owner != null && !queryId.equals(context.executionId())) {
                throw new SecurityException("Iceberg catalog session differs from the original commit");
            }
        }
    }

    /** Runs an action under the authenticated session and restores any enclosing identical scope. */
    public static <T> T run(ConnectorSession session, Supplier<T> action) {
        return invoke(SessionAdmission.from(session), Objects.requireNonNull(action, "action"));
    }

    /** Runs an action under the authenticated session and restores any enclosing identical scope. */
    public static void run(ConnectorSession session, Runnable action) {
        run(session, () -> {
            action.run();
            return null;
        });
    }

    static <T> T publish(Catalog catalog, ConnectorSession session, DistributedWriteCommitContext context,
            Supplier<T> action) {
        if (context == null || context.publication() == null) return withCatalog(catalog, session, action);
        if (!(catalog instanceof MetaIcebergCatalog)) {
            throw new SecurityException("Managed write evidence requires the original Meta catalog");
        }
        var original = SessionAdmission.from(session);
        original.requireCommit(context);
        context.publication().requireCommit(context);
        var actor = new Actor(context.tenantId(), context.principal(), context.publication());
        return invoke(new SessionAdmission(actor, original.owner(), original.queryId()), action);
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

    /** Requires the explicitly scoped actor. An actor alone never supplies a query permit. */
    public static Actor requireCurrent() {
        var binding = CURRENT.get();
        if (binding == null) {
            throw new SecurityException("Managed Iceberg catalog operation requires an authenticated session scope");
        }
        binding.requireLive();
        return binding.actor();
    }

    /** Binds a deferred SDK action to its original session without retaining a thread or an open permit. */
    public static Runnable capture(Runnable action) {
        return captureCommit(null, action);
    }

    static Runnable captureCommit(DistributedWriteCommitContext context, Runnable action) {
        Objects.requireNonNull(action, "action");
        var binding = CURRENT.get();
        if (binding != null) {
            binding.requireLive();
            if (context != null) binding.requireCommit(context);
        }
        return () -> invoke(binding, () -> {
            action.run();
            return null;
        });
    }

    private static <T> T invoke(SessionAdmission binding, Supplier<T> action) {
        var active = CURRENT.get();
        if (active != null) {
            active.requireSame(binding);
            active.requireLive();
            return action.get();
        }
        if (binding == null) return action.get();
        binding.requireLive();
        // A caller timing out or cancelling a Future does not mean the SDK operation has exited.
        try (var permit = binding.owner() == null ? null : Objects.requireNonNull(binding.owner().enterOperation())) {
            binding.requireLive();
            CURRENT.set(binding);
            try {
                return action.get();
            } finally {
                CURRENT.remove();
            }
        }
    }
}
