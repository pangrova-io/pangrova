package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.TrainingDatasetClient;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.exception.AccessDeniedException;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** Reopen only the existing Dataset read lease and the independently retained, original ordinary SDK version.
 * The diagnostic SQL label routes an active query; it is never the authority for selecting a manifest. */
record MetaOrdinaryDatasetSnapshots(Function<String, QueryStateMachine> states) {
    record Pin(String queryId, TrainingDatasetClient.Key dataset, ByteString source, ByteString lease,
            ByteString manifest, ByteString acceptance, ByteString catalogDigest, ByteString originalRead, List<String> columns) implements SelectedTableRead.QueryPin {
        Pin { columns = List.copyOf(columns); }
    }
    record Selected(IcebergInputReader.Input input, Pin pin) {}

    Optional<Selected> select(ConnectorSession session, QualifiedTableName table, long version,
            IcebergInputReader.Target target, CoordinatorMetaCatalogAuthority.Access access) {
        var lifetime = session.getQueryAuthority().orElse(null);
        if (lifetime == null) return Optional.empty();
        var state = states.apply(lifetime.queryId());
        if (state == null || !"DATASET SNAPSHOT READ".equals(state.getSql())) return Optional.empty();
        if (lifetime.isClosed() || state.connectorAuthority() != lifetime || state.isTerminal()
                || !state.hasJournalOwnership() || !state.isOwnedBy(session.getUser()) || !target.principal().equals(session.getUser())
                || !target.tenant().equals(state.getTenantId())) throw denied();
        var grants = state.journalGrant();
        var id = lifetime.queryId();
        if (grants == null || !grants.executionId().equals(id)) throw denied();
        access.requireLive();
        var runtime = access.runtime();
        MetaQueryOwner.from(runtime).requireOwner(grants, id, access.deadline());
        var observed = runtime.sourcePublicationAuthority().trainingDatasets().findRead(id, access.deadline(), access.workflow());
        // No historical bypass for unissued or unrelated reads: the ordinary head-equal SELECT path may still apply.
        if (observed.isEmpty()) return Optional.empty();
        var result = observed.orElseThrow();
        var row = result.row();
        if (row.holds().size() != 1 || row.holds().get(0).ordinaryIceberg().isEmpty()) return Optional.empty();
        var held = row.holds().get(0);
        var original = held.ordinaryIceberg().orElseThrow();
        if (!held.source().equals(table.catalog() + "." + table.schema() + "." + table.table())
                || original.snapshot() != version) return Optional.empty();
        if (held.phase() != TrainingDatasetClient.Phase.PINNED || !result.readAuthorized() || result.retired()
                || !row.principal().equals(target.principal()) || !row.key().tenant().equals(target.tenant())
                || !target.incarnation().equals(original.incarnation()) || target.catalogRevision() != original.catalogRevision())
            throw denied();
        var matches = row.control().reads().stream().filter(value -> value.id().equals(id)).toList();
        if (matches.size() != 1) throw denied();
        var lease = matches.get(0);
        if (lease.status() > 1 || !lease.owner().equals(grants.ownerId()) || !lease.incarnation().equals(grants.ownerIncarnation())
                || lease.fence() != grants.fencingToken() || !lease.principal().equals(target.principal())) throw denied();
        var ledger = DatasetLedger.decode(row);
        var admission = ledger.reads.get(id);
        if (admission == null || admission.purpose() != null || ledger.snapshot == null
                || !ledger.snapshot.manifestSha256().equals(admission.manifest())
                || !MetaTrainingDatasets.wireKey(admission.key()).equals(row.key())) throw denied();
        var queued = state.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
        var pin = new Pin(id, row.key(), held.identity(), lease.identity(), bytes(admission.manifest()),
                bytes(state.journalAcceptanceSha256(queued)), original.catalog(), original.read(), admission.columns());
        var snapshot = new IcebergInputReader.Snapshot(original.headRevision(), version, hex(original.head()), Optional.empty());
        var resolved = runtime.managedIcebergCatalogAuthority().inputs().readDatasetSnapshot(target, original.table(),
                snapshot, row.key(), pin.source(), pin.lease(), pin.manifest(), id, pin.acceptance(), pin.columns(),
                access.deadline(), access.workflow());
        if (!(resolved instanceof IcebergInputReader.Input input) || !input.uuid().equals(original.table())
                || !input.metadataSha256().equals(hex(original.metadata())) || !input.snapshot().equals(snapshot)) throw denied();
        access.requireLive();
        if (lifetime.isClosed() || !state.hasJournalOwnership() || state.isTerminal()) throw denied();
        return Optional.of(new Selected(input, pin));
    }
    private static ByteString bytes(String sha) {
        Sha256Digests.requireSha256(sha, "Dataset receipt");
        return ByteString.copyFrom(HexFormat.of().parseHex(sha));
    }
    private static String hex(ByteString value) { return HexFormat.of().formatHex(value.toByteArray()); }
    private static AccessDeniedException denied() { return new AccessDeniedException("Original ordinary Dataset reader is unavailable"); }
}
