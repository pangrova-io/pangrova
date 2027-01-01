package org.pangrova.connector.lance;

import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SnapshotExpirationArgumentPolicy;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.LanceBlobRetention;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Only the selected original table/run may dispatch; no private source store and no new write route. */
final class LanceRetentionSelection extends LanceWriteSelection {
    private final SourceSnapshot source;
    private final LanceBlobRetention.Controller controller;
    private final Runnable revalidate;

    LanceRetentionSelection(LanceTableHandle table, ConnectorSession session, SourceSnapshot source,
            LanceBlobRetention.Controller controller, Runnable revalidate) {
        super(table, session);
        this.source = source;
        this.controller = controller;
        this.revalidate = revalidate;
    }

    @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
        revalidate.run();
        return super.getTableHandle(session, name);
    }

    @Override public Optional<SnapshotExpirationArgumentPolicy> snapshotExpirationArgumentPolicy(
            ConnectorSession session, ConnectorTableHandle selected) {
        check(session, selected);
        return Optional.of(SnapshotExpirationArgumentPolicy.countAndCutoff());
    }

    @Override public List<TypedRow> executeRetention(ConnectorSession session, String procedure,
            Map<String, String> args, ConnectorMaintenanceRun run, Runnable requireAuthority) {
        check(session, table);
        if (!"expire_snapshots".equals(procedure) || !args.keySet().equals(Set.of("arg0","arg1","arg2","arg3"))
                || !args.get("arg0").equals(table.table().schema() + "." + table.table().table())
                || !"true".equalsIgnoreCase(args.get("arg3")) && !"false".equalsIgnoreCase(args.get("arg3"))) {
            throw new IllegalArgumentException("Changed original Blob expiration");
        }
        Runnable fence = () -> { requireAuthority.run(); revalidate.run(); };
        fence.run();
        var request = new LanceBlobRetention.Request(source, run, session.getUser(),
                Long.parseLong(args.get("arg1")), Long.parseLong(args.get("arg2")), Boolean.parseBoolean(args.get("arg3")));
        var result = controller.expireBlobs(session, request, fence);
        fence.run();
        return List.of(TypedRow.fromRawMap(Map.of("dry_run", result.dryRun(),
                "eligible_objects", result.eligible(), "confirmed_absent", result.absent())));
    }
}
