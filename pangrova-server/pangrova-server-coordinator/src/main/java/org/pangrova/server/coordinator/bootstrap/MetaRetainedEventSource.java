package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.feature.TrainingDatasetReadService.HistoryReceipt;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.streaming.api.checkpoint.StreamState;

import java.io.IOException;
import java.util.Optional;

/** Keep the event target and its protected stream definition stable across the authorized journal read. */
record MetaRetainedEventSource(CoordinatorMetaCatalogAuthority catalog, MetaSourceObjects objects) {
    @FunctionalInterface
    interface Lookup<T> {
        Optional<T> apply(QualifiedTableName table, String epoch, MetaCdcHistory history);
    }

    @FunctionalInterface
    interface Observed<T> {
        Optional<T> apply(QualifiedTableName table, String epoch, Definition row);
    }

    <T> Optional<T> select(QuerySession session, String name, Lookup<T> lookup) {
        var identity = session.userIdentity();
        var access = catalog.read(identity);
        if (!session.tenantId().equals(access.tenant())) {
            throw new AccessDeniedException("Event history requires the current tenant");
        }
        var scope = new Scope(session.tenantId(), identity.principal(), access.revision());
        var metadata = access.runtime().metadataReadScope();
        var definitions = metadata.streamDefinitions();
        try {
            var result = observe(() -> {
                access.requireLive();
                var rows = metadata.readList(
                        MetadataListRequest.streamDefinitions(StreamState.READ_SCHEMA, scope, Optional.of(name)),
                        access.deadline(), access.workflow());
                access.requireLive();
                return rows.stream().findFirst();
            }, row -> MetaStreamDefinitions.readOriginal(scope, row, objects, access.workflow(), access::requireLive),
                    (table, epoch, row) -> lookup.apply(table, epoch,
                            new MetaCdcHistory(scope, row, (last, before) -> {
                                access.requireLive();
                                var page = definitions.readCommits(scope, row, last, before,
                                        access.deadline(), access.workflow());
                                access.requireLive();
                                return page;
                            })));
            access.requireLive();
            return result;
        } catch (IOException unavailable) {
            throw new CatalogBackendException("Cannot verify the retained event stream", unavailable);
        }
    }

    /** Enrollment starts with an authorized table and an execution ID, without a stream name. */
    Optional<HistoryReceipt> original(QuerySession session, QualifiedTableName table, String executionId) {
        var identity = session.userIdentity();
        var access = catalog.read(identity);
        if (!session.tenantId().equals(access.tenant())) {
            throw new AccessDeniedException("Event history requires the current tenant");
        }
        var scope = new Scope(session.tenantId(), identity.principal(), access.revision());
        var metadata = access.runtime().metadataReadScope();
        var definitions = metadata.streamDefinitions();
        try {
            access.requireLive();
            var event = definitions.readEvent(scope, executionId, access.deadline(), access.workflow());
            access.requireLive();
            if (event.isEmpty()) return Optional.empty();
            var original = event.orElseThrow();
            var row = original.definition();
            var target = row.table();
            if (!table.equals(new QualifiedTableName(target.catalog(), target.schema(), target.table()))) {
                return Optional.empty();
            }
            var stream = MetaStreamDefinitions.readOriginal(scope, row, objects,
                    access.workflow(), access::requireLive);
            if (stream.targetKind() != CdcTargetKind.EVENT_TABLE
                    || !stream.checkpointId().equals("stream:" + row.checkpoint())) return Optional.empty();
            var history = new MetaCdcHistory(scope, row, (last, before) -> original.page());
            history.committedCdcRange(Optional.of(executionId), executionId);
            var current = metadata.readList(
                    MetadataListRequest.streamDefinitions(StreamState.READ_SCHEMA, scope, Optional.of(row.name())),
                    access.deadline(), access.workflow());
            access.requireLive();
            if (current.isEmpty() || !sameDefinition(row, current.get(0))) return Optional.empty();
            return history.original(session, table, executionId);
        } catch (IOException unavailable) {
            throw new CatalogBackendException("Cannot verify the original event execution", unavailable);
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
            Observed<T> lookup) throws IOException {
        var initial = reader.current();
        if (initial.isEmpty()) return Optional.empty();
        var row = initial.orElseThrow();
        var state = original.read(row);
        if (state.targetKind() != CdcTargetKind.EVENT_TABLE) return Optional.empty();
        var target = row.table();
        var name = new QualifiedTableName(target.catalog(), target.schema(), target.table());
        if (!state.checkpointId().equals("stream:" + row.checkpoint())) {
            throw new IOException("Stream checkpoint does not match the original definition");
        }
        var result = lookup.apply(name, state.checkpointId(), row);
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
