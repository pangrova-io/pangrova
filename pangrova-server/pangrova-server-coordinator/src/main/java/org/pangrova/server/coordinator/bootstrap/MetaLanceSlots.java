package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.metastore.client.CompactionObjectLedger;
import org.pangrova.metastore.client.CompactionObjectLedger.Group;
import org.pangrova.metastore.client.CompactionObjectLedger.ObjectSlot;
import org.pangrova.metastore.client.CompactionObjectLedger.Phase;
import org.pangrova.metastore.client.CompactionWindow;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Session;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Settled;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.net.URI;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

/** Binds one admitted parent to immutable per-attempt output inventories and the final metadata pair. */
record MetaLanceSlots(MetaCompactionObjectSession parent, CompactionPlan plan,
        MetaCompactionStages stages, Optional<String> intent) {

    MetaLanceSlots beginFinal(String intentSha256) {
        Sha256Digests.requireSha256(intentSha256, "Lance publication intent");
        if (intent.isPresent() && !intent.orElseThrow().equals(intentSha256)) throw mismatch();
        parent.requireCurrent();
        return new MetaLanceSlots(parent, plan, stages, Optional.of(intentSha256));
    }

    Session session() {
        return publication();
    }

    private Outputs publication() {
        return new Outputs(parent, parent, intent.orElseThrow(), plan);
    }

    List<Recorded> inventory() {
        return publication().inventory();
    }

    private Outputs group(CompactionStageRequest request) {
        var attempt = request.attempt();
        if (!plan.equals(attempt.plan())) throw mismatch();
        var group = new Group(attempt.group().ordinal(), attempt.attemptId(), request.attemptSha256());
        var ledger = parent.header().stage(request.pageOrdinal(), group);
        return new Outputs(parent, new MetaCompactionObjectSession(parent.runtime(), ledger, parent.recovery()),
                group.requestSha256(), plan);
    }

    Session stage(CompactionStageRequest request) {
        if (parent.recovery().isPresent() || intent.isPresent()) throw mismatch();
        return group(request);
    }

    /** A closed page, the original authenticated task and its actual output report must all agree. */
    Settled settled(long pageOrdinal, CompactionStage.Receipt receipt) {
        var id = receipt.identity();
        if (!plan.identity().equals(id.plan())) throw mismatch();
        var run = plan.run();
        var window = new CompactionWindow(run.tableId(), run.runId(), run.epoch(), pageOrdinal, id.ordinal());
        var task = stages.original(window, id.attemptId()).orElseThrow().request();
        var request = CompactionStageRequest.admitted(task);
        if (request.pageOrdinal() != pageOrdinal || !request.attempt().identity().equals(id)
                || !stages.receipt(window, id.attemptId()).equals(Optional.of(receipt))) throw mismatch();
        var outputs = group(request);
        var call = parent.call();
        var key = outputs.store().header().key();
        var page = parent.runtime().compactionPage().page(key, call.deadline(), call.workflow()).orElseThrow();
        int offset = Math.toIntExact(id.ordinal() - pageOrdinal);
        if (page.settlement().isEmpty() || !page.plan().equals(id.plan().admissionSha256())
                || offset < 0 || offset >= page.attempts().size() || !page.attempts().get(offset).equals(id.attemptId())
                || !page.inventories().get(offset).equals(id.inputInventorySha256())) throw mismatch();
        var receipts = outputs.reopenSealed();
        var scope = new CatalogObjectMembership.Scope(parent.header().scope(), parent.header().root());
        var required = receipts.stream().map(r -> new CatalogObjectMembership.Required(r.uri(), r.revision().sizeBytes()));
        var membership = CatalogObjectMembership.verifyExact(scope, required.iterator(), receipts.iterator());
        if (!membership.digest(scope).equals(receipt.outputInventorySha256())) throw mismatch();
        var uri = LanceCompactionAuthority.stageResultUri(parent.header().root(), id.attemptId());
        var result = receipts.stream().filter(r -> r.uri().equals(uri)).findFirst().orElseThrow();
        return new Settled(receipt, result, receipts.stream().filter(r -> !r.uri().equals(uri)).toList());
    }

    private static SecurityException mismatch() {
        return new SecurityException("Lance output differs from its original dispatch or publication");
    }

    private record Outputs(MetaCompactionObjectSession parent, MetaCompactionObjectSession store,
            String identity, CompactionPlan plan) implements Session {
        private boolean stage() { return store.header().group().isPresent(); }

        @Override
        public void requireActive() {
            // IssuedCompactionStages has rechecked the live task, including before its first reservation.
            parent.requireCurrent();
        }

        private Slot slot(ObjectSlot row) {
            var header = store.header();
            var provider = StorageObjectScope.requireRemoteProvider(header.root());
            StorageObjectScope.object(provider.name().toLowerCase(Locale.ROOT), header.root(), row.uri());
            var output = new Output(row.uri(), row.bytes(), row.sha256());
            var target = new ExactObjectRevision.Target(provider, header.scope(),
                    URI.create(row.uri()).getPath().substring(1), row.bytes());
            return new Slot(row.identity(), identity, output, target);
        }

        private Recorded recorded(ObjectSlot row) {
            var slot = slot(row);
            var state = switch (row.state()) {
                case 0 -> CatalogWriteObjectState.RESERVED;
                case 1 -> CatalogWriteObjectState.STARTED;
                case 2 -> CatalogWriteObjectState.ACKNOWLEDGED;
                case 3 -> CatalogWriteObjectState.VERIFIED;
                default -> throw mismatch();
            };
            return new Recorded(slot, state, row.version().map(slot.target()::acknowledged));
        }

        private int kind(int index, Output output) {
            var header = store.header();
            if (output.bytes() <= 0) throw mismatch();
            if (stage()) {
                if (index == 0) {
                    var result = LanceCompactionAuthority.stageResultUri(header.root(),
                            header.group().orElseThrow().attempt());
                    if (!result.equals(output.uri())) throw mismatch();
                    return 0;
                }
                if (!output.uri().startsWith(header.root() + "/data/")) throw mismatch();
                return 1;
            }
            var expected = index == 0 ? "_transactions/" + header.input().snapshotId() + "-"
                    + header.key().run() + ".txn" : LanceCompactionAuthority.finalManifestRelativePath(identity);
            if (index > 1 || !output.uri().equals(header.root() + "/" + expected)) throw mismatch();
            return index + 2;
        }

        private List<Recorded> records(CompactionObjectLedger ledger) {
            var rows = ledger.slots().stream().map(this::recorded).toList();
            for (int i = 0; i < rows.size(); i++) {
                if (kind(i, rows.get(i).slot().output()) != ledger.slots().get(i).kind()) throw mismatch();
            }
            return rows;
        }

        List<Recorded> inventory() {
            var current = store.ledger();
            store.commit(current, true);
            return records(current);
        }

        @Override
        public List<Recorded> reserveAll(List<Output> outputs) {
            var budget = plan.budget();
            if (outputs.size() < 2 || outputs.size() > (stage() ? budget.maxOutputFilesPerGroup() : 2)) throw mismatch();
            var previous = store.read().map(CompactionObjectLedger.Admitted::ledger);
            if (previous.filter(l -> !l.slots().isEmpty()).isPresent()) {
                var original = previous.orElseThrow();
                var saved = records(original);
                if (!outputs.equals(saved.stream().map(r -> r.slot().output()).toList())) throw mismatch();
                store.commit(original, true);
                return saved;
            }
            var slots = new ArrayList<ObjectSlot>();
            var unique = new HashSet<String>();
            long bytes = 0;
            for (var output : outputs) {
                int kind = kind(slots.size(), output);
                bytes = Math.addExact(bytes, output.bytes());
                if (!unique.add(output.uri()) || stage() && bytes > budget.maxOutputBytesPerGroup()) throw mismatch();
                slots.add(new ObjectSlot(UUID.randomUUID(), output.uri(), output.bytes(), output.sha256(), 0,
                        Optional.empty(), kind));
            }
            var header = previous.orElse(store.header());
            var initial = header.phase() == Phase.LANCE_ADMITTED ? header.begin() : header;
            var value = initial.withSlots(slots);
            var result = records(value);
            store.commit(value, false);
            return result;
        }

        private void advance(Slot expected, int next, Optional<String> version) {
            var current = store.ledger();
            var rows = new ArrayList<>(current.slots());
            for (int i = 0; i < rows.size(); i++) {
                var row = rows.get(i);
                if (!slot(row).equals(expected)) continue;
                if (next >= 2 && row.state() >= next && version.equals(row.version())) {
                    store.commit(current, true);
                    return;
                }
                if (current.phase() != Phase.LANCE_WRITING || row.state() + 1 != next
                        || row.version().isPresent() && !row.version().equals(version)
                        || !stage() && i == 1 && rows.get(0).state() != 3) throw mismatch();
                rows.set(i, new ObjectSlot(row.identity(), row.uri(), row.bytes(), row.sha256(),
                        next, version, row.kind()));
                // START needs the original one-shot permission. An observed receipt only proves it was spent.
                store.commit(current.withSlots(rows), false, next == 1);
                return;
            }
            throw mismatch();
        }

        @Override public void start(Slot slot) { advance(slot, 1, Optional.empty()); }

        @Override
        public void acknowledge(Slot slot, ExactObjectRevision original) {
            slot.requireRevision(original);
            advance(slot, 2, Optional.of(original.versionId()));
        }

        @Override
        public ExactObjectRevision acknowledged(Slot slot) {
            return inventory().stream().filter(r -> r.slot().equals(slot)).findFirst()
                    .flatMap(Recorded::revision).orElseThrow();
        }

        @Override
        public ExactReceipt confirm(Slot slot, ExactObjectRevision original, String digest) {
            slot.requireRevision(original);
            if (!Sha256Digests.equalSha256(slot.output().sha256(), digest)) throw mismatch();
            advance(slot, 3, Optional.of(original.versionId()));
            return new ExactReceipt(slot.output().uri(), original, digest);
        }

        private List<ExactReceipt> verified(CompactionObjectLedger ledger) {
            if (ledger.slots().size() < 2) throw mismatch();
            return records(ledger).stream().map(row -> {
                if (row.state() != CatalogWriteObjectState.VERIFIED) throw mismatch();
                return new ExactReceipt(row.slot().output().uri(), row.revision().orElseThrow(),
                        row.slot().output().sha256());
            }).sorted(Comparator.comparing(ExactReceipt::uri, Utf8Order::compareUnsigned)).toList();
        }

        List<ExactReceipt> reopenSealed() {
            var row = store.ledger();
            if (row.phase() != Phase.LANCE_SEALED) throw mismatch();
            store.commit(row, true);
            return verified(row);
        }

        @Override
        public List<ExactReceipt> verifiedOutputs() {
            var row = store.ledger();
            var result = verified(row);
            // The final pair is sealed by adoption in the same transaction as the new catalog head.
            if (stage() && row.phase() == Phase.LANCE_WRITING) store.commit(row.sealLance(), false);
            else store.commit(row, true);
            return result;
        }
    }
}
