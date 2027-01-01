package org.pangrova.coordinator.metadata;

import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.SelectedMembers;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/** One original manifest and its ordered DATA roster, selected by the current Meta export lease. */
final class HeldLanceExportRead implements NativeDatasetReadReceiptPort {
    private final WorkerNativeDatasetControl worker;
    private final AcceptedSourceClosure closure;
    private final CatalogObjectMembership.Scope scope;
    private final Map<String, ExactReceipt> members;

    HeldLanceExportRead(WorkerNativeDatasetControl worker, AcceptedSourceSnapshot source, List<ExactReceipt> originals) {
        this.worker = Objects.requireNonNull(worker);
        var rows = List.copyOf(originals);
        if (rows.isEmpty() || rows.stream().anyMatch(r -> r.revision().provider() != StorageType.S3)) {
            throw new SecurityException("Missing original S3 Lance export receipts");
        }
        scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
        var manifest = rows.get(0);
        var data = rows.subList(1, rows.size());
        var membership = CatalogObjectMembership.retained(scope,
                data.stream().map(r -> r.toMembershipReceipt(scope)).iterator());
        members = data.stream().collect(Collectors.toUnmodifiableMap(ExactReceipt::uri, r -> r));
        if (members.containsKey(manifest.uri())) throw new SecurityException("Manifest reused as DATA");
        closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(source), manifest,
                members.size(), membership.digest(scope));
    }

    @Override
    public ScanPartitionDetail planPartitionReadReceipts(ConnectorSession session, ScanPartitionDetail partition,
            AcceptedSourceSnapshot snapshot, List<String> projection, ReadPlanningLimits limits) {
        return worker.planOrdinaryPartition(this, session, partition, snapshot, projection, limits);
    }

    @Override
    public Hydrated hydrateReadReceipts(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            Requirements requirements) {
        var required = requirements.required(snapshot);
        var selected = required.stream().map(request -> {
            var receipt = members.get(request.uri());
            if (receipt == null) throw new SecurityException("Worker selected a file outside the held Lance export");
            return receipt;
        }).toList();
        var digest = CatalogObjectMembership.verifyExact(scope, required.iterator(), selected.iterator()).digest(scope);
        return new Hydrated(snapshot, requirements, new SelectedMembers(closure, selected, digest));
    }
}
