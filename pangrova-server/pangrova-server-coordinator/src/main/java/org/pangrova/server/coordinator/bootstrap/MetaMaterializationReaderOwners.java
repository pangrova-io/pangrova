package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.materialization.MaterializationReadPins;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.time.Clock;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/** Host-local lookup of the exact issued query's pins. The authoritative holds live only in MetaServer. */
final class MetaMaterializationReaderOwners {
    private record Entry(ConnectorQueryAuthority lifetime, MaterializationReadPins pins) { }
    private final ConcurrentHashMap<String, Entry> readers = new ConcurrentHashMap<>();
    private final CoordinatorMetaCatalogAuthority authority;
    private final MetaCatalogDeploymentProjection projection;
    private final org.pangrova.security.api.secret.SecretResolver secrets;
    private final Function<String, QueryStateMachine> states;
    private final Supplier<MetaQueryJournalPublisher> journal;

    MetaMaterializationReaderOwners(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection,
            org.pangrova.security.api.secret.SecretResolver secrets, Function<String, QueryStateMachine> states,
            Supplier<MetaQueryJournalPublisher> journal) {
        this.authority = java.util.Objects.requireNonNull(authority);
        this.projection = java.util.Objects.requireNonNull(projection);
        this.secrets = java.util.Objects.requireNonNull(secrets);
        this.states = java.util.Objects.requireNonNull(states);
        this.journal = java.util.Objects.requireNonNull(journal);
    }

    Optional<MaterializationReadPins> planning(ConnectorSession session, OptionalLong revision) {
        // Only the original admitted foreground query owns this placement. Kernel/internal or
        // convenience sessions cannot manufacture a pin using a queryId string.
        if (revision.isEmpty() || session.getQueryAuthority().isEmpty()) return Optional.empty();
        var lifetime = session.getQueryAuthority().orElseThrow();
        var state = states.apply(lifetime.queryId());
        if (state == null || state.connectorAuthority() != lifetime || lifetime.isClosed()
                || !state.hasJournalOwnership() || !state.isOwnedBy(session.getUser())) return Optional.empty();
        String tenant = state.getTenantId();
        if (!tenant.equals(session.getProperties().get("tenant_id"))) throw denied();
        var entry = readers.compute(lifetime.queryId(), (query, existing) -> {
            if (existing != null) {
                if (existing.lifetime() != lifetime) throw denied();
                return existing;
            }
            var result = authority.read(tenant, session.getUser());
            if (!(result instanceof CoordinatorMetaCatalogAuthority.Access access)) throw denied();
            access.requireLive();
            var accepted = state.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
            var acceptance = state.journalAcceptanceSha256(accepted);
            var actor = MetaQueryOwner.from(access.runtime()).requireOwner(state.journalGrant(), query, access.deadline());
            var owner = new MetaMaterializationReadAuthority(actor, acceptance, revision.getAsLong(), access,
                    access.deadline(), new MetaMaterializationNativeRead(projection, secrets, access),
                    selected -> journal.get().materializationReaderRetirement(selected));
            var pins = new MaterializationReadPins(lifetime, owner.originalOwner(), owner, Clock.systemUTC());
            return new Entry(lifetime, pins);
        });
        return Optional.of(entry.pins());
    }

    MaterializationReadPins.Pin pin(ConnectorQueryAuthority lifetime, SelectedTableRead selected) {
        var entry = readers.get(lifetime.queryId());
        if (entry == null || entry.lifetime() != lifetime || lifetime.isClosed()) throw denied();
        return entry.pins().pinForTask(selected);
    }

    // Only the real execution retirement listener removes this host-local index.
    // The server's same-CAS terminal/drain path owns the actual hold release.
    void retire(String query) { readers.remove(query); }

    private static org.pangrova.security.api.exception.AccessDeniedException denied() {
        return new org.pangrova.security.api.exception.AccessDeniedException("Missing original materialization reader owner");
    }
}
