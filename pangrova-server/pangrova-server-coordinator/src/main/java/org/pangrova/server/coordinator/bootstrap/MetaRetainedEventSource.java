package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.streaming.api.checkpoint.StreamState;

import java.io.IOException;
import java.util.Optional;
import java.util.function.BiFunction;

/** Keep the event target and its protected stream definition stable across the authorized journal read. */
record MetaRetainedEventSource(CoordinatorMetaCatalogAuthority catalog, MetaSourceObjects objects) {
    <T> Optional<T> select(QuerySession session, String name,
            BiFunction<QualifiedTableName, String, Optional<T>> lookup) {
        var identity = session.userIdentity();
        var access = catalog.read(identity);
        if (!session.tenantId().equals(access.tenant())) {
            throw new AccessDeniedException("Event history requires the current tenant");
        }
        var scope = new Scope(session.tenantId(), identity.principal(), access.revision());
        var definitions = access.runtime().streamDefinitions();
        try {
            var result = observe(() -> {
                access.requireLive();
                var rows = definitions.read(scope, Optional.of(name), access.deadline(), access.workflow());
                access.requireLive();
                return rows.stream().findFirst();
            }, row -> MetaStreamDefinitions.readOriginal(scope, row, objects, access.workflow(), access::requireLive),
                    lookup);
            access.requireLive();
            return result;
        } catch (IOException unavailable) {
            throw new CatalogBackendException("Cannot verify the retained event stream", unavailable);
        }
    }

    @FunctionalInterface
    interface Reader {
        Optional<Definition> current() throws IOException;
    }

    @FunctionalInterface
    interface Original {
        StreamState read(Definition row) throws IOException;
    }

    static <T> Optional<T> observe(Reader reader, Original original,
            BiFunction<QualifiedTableName, String, Optional<T>> lookup) throws IOException {
        var initial = reader.current();
        if (initial.isEmpty()) return Optional.empty();
        var row = initial.orElseThrow();
        var state = original.read(row);
        if (state.targetKind() != CdcTargetKind.EVENT_TABLE) return Optional.empty();
        var target = row.table();
        var name = new QualifiedTableName(target.catalog(), target.schema(), target.table());
        var result = lookup.apply(name, state.checkpointId());
        return reader.current().filter(current -> sameDefinition(row, current)).isPresent()
                ? result : Optional.empty();
    }

    /** Enrollment and offset progress can advance without changing the original definition. */
    private static boolean sameDefinition(Definition first, Definition current) {
        return first.name().equals(current.name()) && first.checkpoint().equals(current.checkpoint())
                && first.epoch() == current.epoch() && first.suspended() == current.suspended()
                && first.table().equals(current.table()) && first.original().equals(current.original())
                && first.digest().equals(current.digest()) && first.created().equals(current.created())
                && first.updated().equals(current.updated());
    }
}
