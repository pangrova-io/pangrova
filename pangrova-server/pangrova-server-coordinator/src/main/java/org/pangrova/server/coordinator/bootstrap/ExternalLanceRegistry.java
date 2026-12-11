package org.pangrova.server.coordinator.bootstrap;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

/** Original external Lance owner using the existing registry and bounded official metadata observer. */
final class ExternalLanceRegistry implements ExternalSourceRegistrationService {
    /** Borrowed from the independent same-artifact release owner. Never from SQL or catalog properties. */
    interface ReleaseAuthority {
        ObservationBudget requireRegistration(CatalogDescriptor catalog, ConnectorSession session,
                SourceTableKey key, String location, long version);
        void requireUnregister(CatalogDescriptor catalog, ConnectorSession session,
                ExternalSourceRegistration original);
    }

    record ObservationBudget(long bytes, long deadlineEpochMs, String workerId,
            WorkerExecutionIdentity workerIdentity) {
        ObservationBudget {
            Objects.requireNonNull(workerIdentity);
            if (bytes <= 0 || deadlineEpochMs <= System.currentTimeMillis() || workerId == null || workerId.isBlank()) {
                throw new IllegalArgumentException("External observation requires its explicit bounded release budget");
            }
        }
    }

    @FunctionalInterface
    interface Observer {
        ExternalSourceRegistration observe(CatalogDescriptor catalog, ConnectorSession session,
                NativeDatasetControlBootstrap.ExternalLanceRegistration request,
                Runnable requireCurrent) throws IOException;
    }

    private final CatalogDescriptor catalog;
    private final ManagedSourceCatalog source;
    private final ReleaseAuthority release;
    private final Observer observer;
    private final Runnable requireCurrent;

    ExternalLanceRegistry(CatalogDescriptor catalog, ManagedSourceCatalog source, ReleaseAuthority release,
            Observer observer, Runnable requireCurrent) {
        this.catalog = Objects.requireNonNull(catalog);
        this.source = Objects.requireNonNull(source);
        this.release = Objects.requireNonNull(release);
        this.observer = Objects.requireNonNull(observer);
        this.requireCurrent = Objects.requireNonNull(requireCurrent);
    }

    @Override public void register(ConnectorSession session, SchemaTableName table, String location, long version) {
        var key = key(session, table);
        var currentOwner = currentOwner(session);
        var budget = release.requireRegistration(catalog, session, key, location, version);
        currentOwner.run();
        var current = source.loadExternal(key);
        String registrationId = current.map(old -> {
            if (!old.datasetUri().equals(location) || old.version() != version
                    || old.originRevision() != catalog.revision()) {
                throw new IllegalStateException("External table already has another immutable registration");
            }
            return old.registrationId();
        }).orElseGet(() -> UUID.randomUUID().toString());
        try {
            var request = new NativeDatasetControlBootstrap.ExternalLanceRegistration(key, registrationId,
                    location, version, budget.bytes(), budget.deadlineEpochMs(),
                    budget.workerId(), budget.workerIdentity());
            var registered = observer.observe(catalog, session, request, currentOwner);
            if (!key.equals(registered.key()) || !registrationId.equals(registered.registrationId())
                    || !location.equals(registered.datasetUri()) || registered.version() != version
                    || registered.originRevision() != catalog.revision()) {
                throw new IllegalStateException("External observation returned a different original registration");
            }
            currentOwner.run();
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot observe the original external source revision", failure);
        }
    }

    @Override public void unregister(ConnectorSession session, SchemaTableName table) {
        var key = key(session, table);
        var original = source.loadExternal(key).orElseThrow(
                () -> new IllegalStateException("External table is not registered"));
        release.requireUnregister(catalog, session, original);
        currentOwner(session).run();
        source.unregisterExternal(original);
    }

    private Runnable currentOwner(ConnectorSession session) {
        var query = session.getQueryAuthority().orElseThrow();
        return () -> {
            requireCurrent.run();
            if (query.isClosed()) {
                throw new IllegalStateException("Original external registration query has closed");
            }
        };
    }

    private SourceTableKey key(ConnectorSession session, SchemaTableName table) {
        requireCurrent.run();
        String tenant = session.getProperties().get("tenant_id");
        if (!"lance".equals(catalog.provider()) || tenant == null || tenant.isBlank() || session.getUser().isBlank()
                || !session.getCatalog().equals(Optional.of(catalog.name()))
                || !session.getSchema().equals(Optional.of(table.schema()))
                || session.getQueryAuthority().filter(owner -> !owner.isClosed()).isEmpty()
                || (!catalog.allowedTenants().isEmpty() && !catalog.allowedTenants().contains(tenant))) {
            throw new SecurityException("External registration requires its original live authorized table session");
        }
        return new SourceTableKey(tenant, table);
    }
}
