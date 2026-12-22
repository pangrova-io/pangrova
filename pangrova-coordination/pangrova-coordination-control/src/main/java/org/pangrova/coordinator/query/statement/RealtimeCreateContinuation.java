package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.enums.ConnectorFormat;
import java.util.HexFormat;
import java.util.Set;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.RealtimeCdcTableInitialization;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.resolution.ConnectorTableLookup;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

/** Uses an original event CREATE allocation to continue while the same admitted owner remains active. */
final class RealtimeCreateContinuation {
    private RealtimeCreateContinuation() {}

    static OriginalRealtimeEventCreate prepare(CatalogRegistry catalogRegistry, DdlExecutor.CreatedTable created,
            QuerySession owner, CreateTableStatement statement, Runnable invalidateSchemaCache) {
        var output = created.output();
        if (output == null || output.nativeDatasetSchemaProfile() != NativeDatasetSchemaProfile.REALTIME_EVENT
                || output.nativeWriteAllocation().filter(allocation -> allocation.operation()
                        == NativeWriteOperation.CREATE).isEmpty()) {
            throw new IllegalStateException("Realtime event CREATE did not return its original physical definition");
        }
        var opened = output.nativeDatasetFileSource().orElseThrow(
                () -> new IllegalStateException("Realtime event CREATE did not bind its original source"));
        var ref = created.table();
        if (opened.version() != 0 || opened.generation() != 1 || opened.revision() != 1 || opened.rows() != 0
                || !opened.key().tenant().equals(owner.tenantId())
                || !opened.key().table().equals(new SchemaTableName(ref.schema(), ref.table()))) {
            throw new IllegalStateException("Realtime event CREATE returned a different original definition");
        }
        var grant = owner.queryAuthority().orElseThrow();
        try (var ignored = grant.enterOperation()) {
            // Bind the true unopened source before starting the existing empty write.
            boundRealtimeEvent(catalogRegistry, created, owner, opened, 0);
        }
        return new OriginalRealtimeEventCreate(owner, created, opened, statement, () -> {
            try (var ignored = grant.enterOperation()) {
                var bound = boundRealtimeEvent(catalogRegistry, created, owner, opened, 1);
                var scope = DeferredAuthorizationScope.raw(
                        ref, Set.copyOf(RealtimeCdcEventSchema.names()), ref);
                bound.initializer().initializeRealtimeEventTable(bound.session(), bound.table(),
                        DeferredAuthorizationScopeCodec.encode(scope));
                invalidateSchemaCache.run();
            }
        });
    }

    private record BoundRealtimeEvent(RealtimeCdcTableInitialization initializer, ConnectorSession session,
                                      ConnectorTableHandle table) {}

    private static BoundRealtimeEvent boundRealtimeEvent(CatalogRegistry catalogRegistry,
            DdlExecutor.CreatedTable created, QuerySession owner, SourceTableState original, long expectedVersion) {
        var ref = created.table();
        var current = catalogRegistry.requireCurrentCatalogIdentity(ref.catalog());
        var deployment = created.deployment();
        if (!deployment.catalogName().equals(ref.catalog())
                || !deployment.incarnationId().equals(current.incarnationId())
                || deployment.revision() != current.revision()) {
            throw new IllegalStateException("Realtime event CREATE catalog deployment changed");
        }
        var session = SessionContextConverter.toConnectorSession(owner, ref.catalog(), ref.schema());
        var metadata = ConnectorTableLookup.getMetadata(catalogRegistry, ref.catalog(), session);
        // Lookup obtains the format handle; only the immutable returned CREATE identity can authorize the callback.
        var table = ConnectorTableLookup.requireTableHandle(metadata, session, ref);
        var live = metadata.getTableIdentity(session, table).orElseThrow();
        if (!ConnectorFormat.LANCE.formatName().equals(live.format())
                || !original.tableId().equals(live.formatTableUuid())
                || !original.datasetUri().equals(live.location())
                || !Sha256Digests.equalSha256(HexFormat.of().formatHex(original.schemaSha256()),
                        live.schemaFingerprint())
                || !(metadata instanceof RealtimeCdcTableInitialization realtime)
                || realtime.realtimeEventBaseVersion(session, table) != expectedVersion) {
            throw new IllegalStateException("Realtime event CREATE differs from its original empty definition");
        }
        return new BoundRealtimeEvent(realtime, session, table);
    }

}
