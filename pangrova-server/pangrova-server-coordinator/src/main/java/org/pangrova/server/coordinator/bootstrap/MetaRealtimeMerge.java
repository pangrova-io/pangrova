package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.metastore.client.RealtimeEventMergeClient;
import org.pangrova.metastore.client.RealtimeEventPostingClient.Call;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority;
import org.pangrova.protocol.catalog.SourceMutationOutput;
import org.pangrova.protocol.catalog.SourceMutationOutput.Recorded;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

import java.util.EnumMap;
import java.util.HexFormat;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** One original merge. No command receipt grants another dispatch, even after a lost reply. */
final class MetaRealtimeMerge implements RealtimeMergeAuthority {
    private static final HexFormat HEX = HexFormat.of();
    private final MetaEventSourceCatalog catalog;
    private final CoordinatorMetaRuntime runtime;
    private final Dispatches dispatches;
    private Generation generation;
    private RealtimeEventMergeClient.Merge ledger;
    private Prepared prepared;
    private ExactReceipt data;
    private Metadata metadata;
    private Pending pending;

    private record Pending(Issued issued, Command command, RealtimeEventMergeClient.Proof proof) {}

    /** Local routing only. Every mTLS callback must also resolve the exact active step at Meta. */
    static final class Dispatches {
        private final ConcurrentHashMap<String, Pending> active = new ConcurrentHashMap<>();
    }

    MetaRealtimeMerge(MetaEventSourceCatalog catalog, CoordinatorMetaRuntime runtime, Dispatches dispatches) {
        this.catalog = catalog;
        this.runtime = runtime;
        this.dispatches = dispatches;
    }

    private Call current(Command command) {
        var plan = command.request().getPlan();
        if (!catalog.deployment().equals(command.source().deployment())
                || runtime.executionAuthorityEpoch() != plan.getControlEpoch()) throw refused();
        return catalog.call(plan.getDeadlineEpochMs());
    }

    private void requireGeneration(Generation original) {
        if (generation != original || ledger == null) throw refused();
    }

    @Override
    public Issued issueCommand(Generation original, Command command, String endpoint) {
        command.requireGeneration(original);
        var call = current(command);
        if (pending != null) throw refused();
        if (command.preparing()) {
            if (generation != null || !original.preparation().equals(command)) throw refused();
            var selection = catalog.select(command.executionId(), command.principal(), original.selection(), call);
            var client = runtime.streamDefinitions().eventPublications().merges();
            var held = client.read(call, selection.original());
            if (!held.executionId().equals(selection.execution()) || !held.stage().stageSha256().equals(command.stageDigest())
                    || held.head().hasMergedData() || held.head().getRows() != 0) throw refused();
            var tx = held.head().getTransaction();
            var path = tx.getObjectKey();
            original.requireInput(held.stage(),
                    MetaRealtimeEventPublication.exact(held.head(), tx,
                            "_transactions/" + path.substring(path.lastIndexOf('/') + 1)),
                    MetaRealtimeEventPublication.exact(held.head(), held.head().getManifest(),
                            command.source().manifestRelativePath()));
            generation = original;
            ledger = client.begin(selection.original(), original);
        } else {
            requireGeneration(original);
            if (prepared == null) throw refused();
            var expected = switch (command.phase()) {
                case 2 -> prepared.writeCommand();
                case 3 -> command.observation(prepared, metadata.verified(SourceMutationOutputKind.MANIFEST),
                        metadata.verified(SourceMutationOutputKind.TRANSACTION), data);
                case 4 -> prepared.retirement();
                default -> throw refused();
            };
            if (!command.equals(expected)) throw refused();
        }
        var invocation = new SourcePrepareInvocation(command.executionId(), command.fingerprint(),
                HEX.formatHex(command.digest(), 0, 16), 0, "", endpoint, command.digest());
        var issued = new Issued(invocation, Optional.empty());
        var proof = ledger.enter(call, command);
        var ticket = new Pending(issued, command, proof);
        if (dispatches.active.putIfAbsent(command.executionId(), ticket) != null) throw refused();
        pending = ticket;
        return issued;
    }

    @Override
    public void requireCommandProof(Command command) {
        var active = dispatches.active.get(command.executionId());
        if (active == null || !active.command().equals(command)) throw refused();
        active.proof().requireCurrent(current(command));
        if (active != dispatches.active.get(command.executionId())) throw refused();
    }

    @Override
    public void closeDispatch(Issued issued) {
        if (pending != null && pending.issued() == issued) {
            dispatches.active.remove(pending.command().executionId(), pending);
            pending = null;
        }
    }

    @Override
    public void joinCommand(Generation original, Reply reply) {
        requireGeneration(original);
        var command = reply.command();
        if (pending == null || !pending.command().equals(command)
                || !dispatches.active.remove(command.executionId(), pending)) throw refused();
        if (command.preparing()) prepared = reply.prepared(original);
        if (command.writing()) {
            var output = prepared.data();
            data = output.verified(reply.acknowledgedRevision(), output.sha256());
        }
        ledger.join(current(command), reply);
    }

    @Override
    public SourceMutationOutput.Transfer mergeMetadata(Prepared preparation) {
        requireGeneration(preparation.generation());
        if (prepared == null || !prepared.sameResult(preparation) || metadata != null || data == null) {
            throw refused();
        }
        metadata = new Metadata();
        return metadata;
    }

    @Override
    public SourceSnapshot adoptMerge(Generation original) {
        requireGeneration(original);
        var manifest = metadata.verified(SourceMutationOutputKind.MANIFEST);
        var transaction = metadata.verified(SourceMutationOutputKind.TRANSACTION);
        var adopted = ledger.adopt(current(original.preparation()));
        var base = original.source().reference();
        var target = original.target();
        var path = original.reservation().manifestRelativePath();
        if (!adopted.hasMergedData() || !base.tableId().equals(adopted.getTableId())
                || !base.datasetUri().equals(adopted.getUri()) || base.generation() != adopted.getGeneration()
                || target.rows() != adopted.getRows() || !ByteString.copyFrom(base.schemaSha256()).equals(adopted.getSchemaSha256())
                || !ByteString.copyFrom(HEX.parseHex(original.fingerprint())).equals(adopted.getMembership())
                || !manifest.equals(MetaRealtimeEventPublication.exact(adopted, adopted.getManifest(), path))
                || !transaction.equals(MetaRealtimeEventPublication.exact(adopted, adopted.getTransaction(),
                        prepared.frozen(SourceMutationOutputKind.TRANSACTION).output().relativePath()))
                || !data.equals(MetaRealtimeEventPublication.exact(adopted, adopted.getMergedData(),
                        prepared.data().relativePath()))) throw refused();
        var published = new AcceptedSourceSnapshot(catalog.deployment(), base.tenant(), base.tableId(),
                base.generation(), base.datasetUri(), target.version(), path, HEX.parseHex(manifest.sha256()),
                base.schemaSha256(), manifest.revision().sizeBytes(), "V2", original.fingerprint(),
                catalog.deployment().revision(), base.exactRevisionScopeSha256());
        return new SourceSnapshot(target, published);
    }

    /** The preparation commits the two immutable slots. Only a fresh start permits the provider PUT. */
    private final class Metadata implements SourceMutationOutput.Transfer {
        private final EnumMap<SourceMutationOutputKind, Recorded> slots = new EnumMap<>(SourceMutationOutputKind.class);

        @Override
        public SourceMutationOutput.Frozen frozen(SourceMutationOutputKind kind) {
            return prepared.frozen(kind);
        }

        @Override
        public Optional<Recorded> inspect(SourceMutationOutput output) {
            if (!frozen(output.kind()).output().equals(output)) throw refused();
            return Optional.ofNullable(slots.get(output.kind()));
        }

        @Override
        public Recorded reserve(SourceMutationOutput output) {
            if (inspect(output).isPresent()) throw refused();
            if (output.kind() == SourceMutationOutputKind.MANIFEST) verified(SourceMutationOutputKind.TRANSACTION);
            var reservation = new Recorded(output, CatalogWriteObjectState.RESERVED, Optional.empty());
            slots.put(output.kind(), reservation);
            return reservation;
        }

        @Override
        public void start(SourceMutationOutput output) {
            if (inspect(output).orElseThrow().state() != CatalogWriteObjectState.RESERVED) throw refused();
            slots.put(output.kind(), new Recorded(output, CatalogWriteObjectState.STARTED, Optional.empty()));
            ledger.start(current(generation.preparation()), output.kind());
        }

        @Override
        public void acknowledge(SourceMutationOutput output, ExactObjectRevision revision) {
            if (inspect(output).orElseThrow().state() != CatalogWriteObjectState.STARTED) throw refused();
            var recorded = new Recorded(output, CatalogWriteObjectState.ACKNOWLEDGED, Optional.of(revision));
            ledger.acknowledge(current(generation.preparation()), output.kind(), revision.versionId());
            slots.put(output.kind(), recorded);
        }

        @Override
        public ExactObjectRevision acknowledged(SourceMutationOutput output) {
            return inspect(output).orElseThrow().revision().orElseThrow();
        }

        @Override
        public ExactReceipt confirm(SourceMutationOutput output, ExactObjectRevision revision, String digest) {
            if (!acknowledged(output).equals(revision)) throw refused();
            var confirmed = output.verified(revision, digest);
            slots.put(output.kind(), new Recorded(output, CatalogWriteObjectState.VERIFIED, Optional.of(revision)));
            return confirmed;
        }

        private ExactReceipt verified(SourceMutationOutputKind kind) {
            var slot = slots.get(kind);
            if (slot == null || slot.state() != CatalogWriteObjectState.VERIFIED) throw refused();
            return slot.output().verified(slot.revision().orElseThrow(), slot.output().sha256());
        }
    }

    private static SecurityException refused() {
        return new SecurityException("Different or unconfirmed original realtime merge");
    }
}
