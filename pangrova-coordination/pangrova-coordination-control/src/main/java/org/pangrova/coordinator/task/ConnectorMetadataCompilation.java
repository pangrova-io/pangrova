package org.pangrova.coordinator.task;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/**
 * Bounded owner of internal metadata-only compilation lifetimes.
 *
 * <p>Maintenance does not have a client QueryManager. Reuse the actual task
 * issuance and query-state metadata ownership implementations, without creating
 * a user query or granting a worker task. The caller has already reauthorized
 * its durable operation. Results must contain only detached immutable metadata.</p>
 */
@Internal
public final class ConnectorMetadataCompilation implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ConnectorMetadataCompilation.class);
    private static final int MAX_SCOPES = 128;

    private final TaskIdentityRegistry issuance = new TaskIdentityRegistry();
    private final Map<String, Scope> scopes = new LinkedHashMap<>();
    private final int maxScopes;
    private boolean closing;

    public ConnectorMetadataCompilation() {
        this(MAX_SCOPES);
    }

    ConnectorMetadataCompilation(int maxScopes) {
        if (maxScopes <= 0 || maxScopes > MAX_SCOPES) {
            throw new IllegalArgumentException("Invalid internal metadata compilation limit");
        }
        this.maxScopes = maxScopes;
    }

    /** Executes one reauthorized, synchronous metadata compilation and drains its exact owner before returning. */
    public <T> T execute(ConnectorSession session, Function<ConnectorSession, T> work) {
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(work, "work");
        retryCleanup();
        Scope scope = open();
        final T result;
        try (var operation = scope.authority.enterOperation()) {
            result = work.apply(CompilationSession.create(session, scope.authority));
        } catch (RuntimeException | Error failure) {
            try {
                finish(scope);
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        // The immutable result is not admitted if metadata ownership has not
        // actually converged, even if all connector reads succeeded.
        finish(scope);
        return result;
    }

    private synchronized Scope open() {
        if (closing) throw new IllegalStateException("Internal metadata compilation is closing");
        if (scopes.size() >= maxScopes) {
            throw new IllegalStateException("Internal metadata compilation ownership limit reached");
        }
        String id = "artifact-metadata-" + UUID.randomUUID();
        var state = new QueryStateMachine();
        var issued = issuance.openQuery(id);
        try {
            var scope = new Scope(state, state.bindConnectorAuthority(issued));
            scopes.put(id, scope);
            return scope;
        } catch (RuntimeException | Error failure) {
            try {
                issuance.sealQuery(id);
                issuance.retireQuery(id);
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void finish(Scope scope) {
        synchronized (scope) {
            if (!scope.sealed) {
                scope.state.tryTransition(QueryState.CANCELLED);
                if (!scope.state.isTerminal()) {
                    throw new IllegalStateException("Internal compilation admission did not close");
                }
                if (!issuance.sealQuery(scope.authority.queryId()).isEmpty()) {
                    throw new IllegalStateException("Metadata-only compilation issued worker tasks");
                }
                scope.sealed = true;
            }
        }
        cleanup(scope);
    }

    private void cleanup(Scope scope) {
        synchronized (scope) {
            if (!scope.sealed || scope.retired) return;
            scope.authority.cleanupMetadata().requireSuccess();
            issuance.retireQuery(scope.authority.queryId());
            scope.retired = true;
        }
        synchronized (this) {
            scopes.remove(scope.authority.queryId(), scope);
        }
    }

    private synchronized List<Scope> snapshot() {
        return List.copyOf(scopes.values());
    }

    /** Retry exact failed cleanup owners, never replace them with a new authority. */
    public void retryCleanup() {
        for (var scope : snapshot()) {
            if (!scope.sealed) continue;
            try {
                cleanup(scope);
            } catch (RuntimeException failure) {
                LOG.warn("event=metadata_compilation_cleanup_deferred queryId={}", scope.authority.queryId(), failure);
            }
        }
    }

    @Override
    public void close() {
        synchronized (this) {
            closing = true;
        }
        retryCleanup();
        if (!snapshot().isEmpty()) {
            // Active scopes retain their owner and finish themselves; retries
            // can establish shutdown only after every exact cleanup succeeds.
            throw new IllegalStateException("Internal metadata compilation still owns unfinished scopes");
        }
    }

    private static final class Scope {
        private final QueryStateMachine state;
        private final ConnectorMetadataScope authority;
        private volatile boolean sealed;
        private boolean retired;

        private Scope(QueryStateMachine state, ConnectorMetadataScope authority) {
            this.state = state;
            this.authority = authority;
        }
    }

    private record CompilationSession(String user, Optional<String> catalog, Optional<String> schema,
            Map<String, String> properties, ConnectorMetadataScope authority) implements ConnectorSession {
        static CompilationSession create(ConnectorSession source, ConnectorMetadataScope authority) {
            var properties = new HashMap<>(source.getProperties());
            properties.put("queryId", authority.queryId());
            return new CompilationSession(source.getUser(), source.getCatalog(), source.getSchema(),
                    Map.copyOf(properties), authority);
        }

        @Override public String getUser() { return user; }
        @Override public Optional<String> getCatalog() { return catalog; }
        @Override public Optional<String> getSchema() { return schema; }
        @Override public Map<String, String> getProperties() { return properties; }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(authority); }
    }
}
