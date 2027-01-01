package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.metadata.RetainedBlobReads;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.TableProcedureCall;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.Map;

/** One bounded, stateless read from an explicitly selected version. Never returns storage credentials or paths. */
final class ReadBlobProcedure {
    private ReadBlobProcedure() {}

    static StatementResult execute(TableProcedureCall call, StatementExecutionContext context,
            CatalogRegistry catalogs, QueryDispatcher dispatcher,CallProcedureTask.ManagedBlobRead managed) {
        var session = context.session();
        var query = session.queryAuthority().orElseThrow();
        if (!call.isBlobRead() || !query.queryId().equals(context.queryId())
                || query != context.stateMachine().connectorAuthority()) {
            throw new IllegalArgumentException("Blob read requires its admitted query");
        }
        var target = call.target();
        var args = call.arguments();
        long version = Long.parseLong(args.get("arg2"));
        var window = new BlobWindow(args.get("arg1"), Long.parseLong(args.get("arg3")),
                Long.parseLong(args.get("arg4")), Integer.parseInt(args.get("arg5")));
        var table = new SchemaTableName(target.schema(), target.table());
        var connector = SessionContextConverter.toConnectorSession(session, target.catalog(), target.schema());
        try (var operation = query.enterOperation()) {
            context.stateMachine().bindOriginalInputDefinition(
                    new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(
                            query.queryId(), session.tenantId(), target));
            var originalManaged=managed.read(target,version,window,context,connector,dispatcher);
            if(originalManaged.isPresent())return result(originalManaged.orElseThrow());
            var catalog = catalogs.queryCatalog(target.catalog(), connector);
            var metadata = catalog.metadata();
            var handle = metadata.getTableHandle(connector, table);
            var original = metadata.originalRetainedBlobReadSelection(connector, handle, version);
            var selected = original.isPresent() ? original.orElseThrow().selection()
                    : metadata.bindRead(connector, handle.withTimeTravelSnapshot(Long.toString(version)));
            var snapshot = original.isPresent() ? original.orElseThrow().snapshot()
                    : metadata.retainedPublication(connector, selected).orElseThrow();
            if (snapshot.version() != version || !snapshot.tenant().equals(session.tenantId())) {
                throw new IllegalArgumentException("Blob source differs from the requested version");
            }
            dispatcher.authorizeBlobRead(session, target, selected, version, window.column());
            if (!selected.handle().supportsBlobWindow(window.column(), window.rowId())) {
                throw new IllegalArgumentException("Unsupported Blob field or stable row ID");
            }
            var identity = selected.schemaIdentity().map(field -> field.tableIdentity())
                    .or(selected.handle()::tableIdentity).orElseThrow();
            var port = dispatcher.nativeReadReceipts(catalog.handle().getDescriptor()).orElseThrow();
            var key = new SourceTableKey(session.tenantId(), table);
            var page = RetainedBlobReads.readOriginalSelected(port, metadata, connector, target, key, snapshot,
                    window, identity, original.isPresent());
            var joined = window.response(java.util.HexFormat.of().formatHex(snapshot.manifestSha256()), page);
            return result(joined);
        }
    }

    private static StatementResult result(org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.JoinedBlobWindow joined) {
            var result = TypedRow.builder().putRaw("is_null", joined.isNull())
                    .putRaw("size_bytes", joined.sizeBytes().orElse(null))
                    .putString("data_base64", joined.bytes().map(bytes -> java.util.Base64.getEncoder()
                            .encodeToString(bytes.toByteArray())).orElse(null))
                    .putString("manifest_sha256", joined.sourceManifestSha256())
                    .build();
            return new StatementResult(List.of(result),
                    List.of("is_null", "size_bytes", "data_base64", "manifest_sha256"),
                    null, StatementCategory.SHOW, Map.of("is_null", PangrovaType.BOOLEAN,
                            "size_bytes", PangrovaType.BIGINT, "data_base64", PangrovaType.VARCHAR,
                            "manifest_sha256", PangrovaType.VARCHAR));
    }
}
