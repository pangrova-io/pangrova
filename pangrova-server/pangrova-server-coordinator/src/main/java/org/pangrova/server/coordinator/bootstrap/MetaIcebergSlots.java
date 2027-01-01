package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.metastore.client.CompactionPageClient.Key;
import org.pangrova.metastore.client.CompactionObjectLedger;
import org.pangrova.metastore.client.CompactionObjectLedger.Admitted;
import org.pangrova.metastore.client.CompactionObjectLedger.Group;
import org.pangrova.metastore.client.CompactionObjectLedger.ObjectSlot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation.Plan;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation.Recorded;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import org.pangrova.server.coordinator.bootstrap.MetaCompactionObjectSession.Recovery;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** One immutable physical-output roster per dispatch and one metadata ledger per original run. */
record MetaIcebergSlots(CoordinatorMetaRuntime runtime, Plan plan, CompactionObjectLedger header,
        Optional<Recovery> recovery)
        implements CatalogWriteObjectReservation.Authority {
    static MetaIcebergSlots original(CoordinatorMetaRuntime runtime, MetaIcebergParent parent,
            Optional<Recovery> recovery) {
        var admission = parent.admission();
        var run = admission.run();
        var plan = admission.plan();
        var key = new Key(run.tableId(), run.runId(), run.epoch(), 0);
        return new MetaIcebergSlots(runtime, plan, CompactionObjectLedger.iceberg(key, Optional.empty(), parent.target(),
                parent.input().snapshot(), plan.fingerprint(), plan.scope().namespaceId(),
                plan.scope().tableRoot(), List.of()), recovery);
    }

    MetaIcebergSlots forStage(CompactionStageRequest request) {
        var attempt = request.attempt();
        var group = new Group(attempt.group().ordinal(), attempt.attemptId(), request.attemptSha256());
        return new MetaIcebergSlots(runtime, plan, header.stage(request.pageOrdinal(), group), recovery);
    }

    private MetaCompactionObjectSession session() {
        return new MetaCompactionObjectSession(runtime, header, recovery);
    }

    private Optional<Admitted> read() { return session().read(); }
    private CompactionObjectLedger ledger() { return session().ledger(); }
    private void commit(CompactionObjectLedger value, boolean check) { session().commit(value, check); }
    Instant admit() { return session().admit(); }
    Instant admittedAt() { return session().admittedAt(); }
    void requireCurrent() { session().requireCurrent(); }

    void publish(Optional<CompactionObjectLedger.IcebergCandidate> candidate) {
        var call = session().call();
        header.publish(runtime.compactionPage(), call.owner(), call.successor(), candidate, call.deadline(),
                call.workflow());
    }

    private CatalogWriteObjectReservation slot(ObjectSlot row) {
        return new CatalogWriteObjectReservation(row.identity(), plan, row.uri(), row.bytes(), row.sha256());
    }

    private ExactObjectRevision.Target target(CatalogWriteObjectReservation slot) {
        return new ExactObjectRevision.Target(plan.provider(), plan.scope().namespaceId(), slot.objectKey(), slot.bytes());
    }

    private Recorded record(ObjectSlot entry) {
        var slot = slot(entry);
        var state = switch (entry.state()) {
            case 0 -> CatalogWriteObjectState.RESERVED;
            case 1 -> CatalogWriteObjectState.STARTED;
            case 2 -> CatalogWriteObjectState.ACKNOWLEDGED;
            case 3 -> CatalogWriteObjectState.VERIFIED;
            default -> throw new IllegalArgumentException("Unknown physical slot state");
        };
        return new Recorded(slot, state, entry.version().map(target(slot)::acknowledged));
    }

    @Override
    public List<Recorded> recoverPage(UUID after, int maximum) {
        if (maximum <= 0) throw new IllegalArgumentException("Invalid slot read bound");
        var current = ledger();
        commit(current, true);
        return current.slots().stream()
                .filter(s -> after == null || s.identity().toString().compareTo(after.toString()) > 0)
                .sorted(Comparator.comparing(s -> s.identity().toString()))
                .limit(maximum).map(this::record).toList();
    }

    private ObjectSlot allocate(String uri, long bytes, String digest) {
        var row = new ObjectSlot(UUID.randomUUID(), uri, bytes, digest, 0, Optional.empty());
        slot(row);
        return row;
    }

    @Override
    public CatalogWriteObjectReservation reserve(String uri, long bytes, String sha256) {
        var current = ledger();
        var rows = new ArrayList<>(current.slots());
        for (var row : rows) {
            if (!row.uri().equals(uri)) continue;
            if (row.bytes() != bytes || !row.sha256().equals(sha256)) {
                throw new IllegalStateException("Metadata object identity changed");
            }
            commit(current, true);
            return slot(row);
        }
        var row = allocate(uri, bytes, sha256);
        rows.add(row);
        commit(current.withSlots(rows), false);
        return slot(row);
    }

    private void advance(CatalogWriteObjectReservation slot, int state, Optional<String> version) {
        var current = ledger();
        var rows = new ArrayList<>(current.slots());
        for (int n = 0; n < rows.size(); n++) {
            var row = rows.get(n);
            if (!slot(row).equals(slot)) continue;
            if (row.state() >= state && state >= 2 && row.version().equals(version)) {
                commit(current, true);
                return;
            }
            if (row.state() + 1 != state || row.version().isPresent() && !row.version().equals(version)) {
                throw new IllegalStateException("Unknown, repeated or out-of-order physical submission");
            }
            rows.set(n, new ObjectSlot(row.identity(), row.uri(), row.bytes(), row.sha256(), state, version));
            commit(current.withSlots(rows), false);
            return;
        }
        throw new IllegalStateException("Missing original physical slot");
    }

    @Override
    public void start(CatalogWriteObjectReservation slot) {
        advance(slot, 1, Optional.empty());
    }

    @Override
    public void acknowledge(CatalogWriteObjectReservation slot, ExactObjectRevision original) {
        slot.requireRevision(original);
        advance(slot, 2, Optional.of(original.versionId()));
    }

    @Override
    public ExactObjectRevision acknowledged(CatalogWriteObjectReservation slot) {
        var current = ledger();
        commit(current, true);
        return current.slots().stream().filter(row -> slot(row).equals(slot)).findFirst()
                .map(this::record).flatMap(Recorded::original)
                .orElseThrow(() -> new IllegalStateException("No durable original version"));
    }

    @Override
    public Receipt confirm(CatalogWriteObjectReservation slot, ExactObjectRevision original, String digest) {
        var receipt = slot.verified(original, digest);
        advance(slot, 3, Optional.of(original.versionId()));
        return receipt;
    }

    List<ExactReceipt> verified() {
        return ledger().slots().stream().map(this::record).map(row -> {
            if (row.state() != CatalogWriteObjectState.VERIFIED) {
                throw new IllegalStateException("Unverified compaction output");
            }
            return new ExactReceipt(row.slot().uri(), row.original().orElseThrow(), row.slot().sha256());
        }).sorted(Comparator.comparing(ExactReceipt::uri, Utf8Order::compareUnsigned)).toList();
    }

    MaintenanceStageObjectAuthority.Session session(Runnable active) {
        return new StageSession(this, active);
    }

    private record StageSession(MetaIcebergSlots owner, Runnable active)
            implements MaintenanceStageObjectAuthority.Session {
        @Override
        public void requireActive() {
            active.run();
        }

        private MaintenanceStageObjectAuthority.Recorded saved(ObjectSlot entry) {
            var row = owner.record(entry);
            var output = new MaintenanceStageObjectAuthority.Output(entry.uri(), entry.bytes(), entry.sha256());
            var stage = owner.header.group().orElseThrow();
            var slot = new MaintenanceStageObjectAuthority.Slot(entry.identity(), stage.requestSha256(), output,
                    owner.target(row.slot()));
            return new MaintenanceStageObjectAuthority.Recorded(slot, row.state(), row.original());
        }

        @Override
        public List<MaintenanceStageObjectAuthority.Recorded> reserveAll(
                List<MaintenanceStageObjectAuthority.Output> outputs) {
            requireActive();
            if (outputs.isEmpty()) throw new IllegalArgumentException("Empty stage output inventory");
            var names = new HashSet<String>();
            for (var output : outputs) {
                if (!names.add(output.uri())) throw new IllegalArgumentException("Repeated output location");
            }
            var previous = owner.read();
            var row = previous.map(Admitted::ledger).orElseGet(() -> owner.header.withSlots(outputs.stream()
                    .map(o -> owner.allocate(o.uri(), o.bytes(), o.sha256())).toList()));
            var result = row.slots().stream().map(this::saved).toList();
            if (!outputs.equals(result.stream().map(r -> r.slot().output()).toList())) {
                throw new IllegalStateException("Original output inventory changed");
            }
            owner.commit(row, previous.isPresent());
            return result;
        }

        private CatalogWriteObjectReservation resolve(MaintenanceStageObjectAuthority.Slot slot) {
            var output = slot.output();
            var reservation = new CatalogWriteObjectReservation(slot.id(), owner.plan, output.uri(), output.bytes(),
                    output.sha256());
            if (!slot.target().equals(owner.target(reservation))
                    || !slot.originalAttemptSha256().equals(owner.header.group().orElseThrow().requestSha256())) {
                throw new IllegalStateException("Foreign original output slot");
            }
            return reservation;
        }

        @Override
        public void start(MaintenanceStageObjectAuthority.Slot slot) {
            owner.start(resolve(slot));
        }

        @Override
        public void acknowledge(MaintenanceStageObjectAuthority.Slot slot, ExactObjectRevision original) {
            owner.acknowledge(resolve(slot), original);
        }

        @Override
        public ExactObjectRevision acknowledged(MaintenanceStageObjectAuthority.Slot slot) {
            return owner.acknowledged(resolve(slot));
        }

        @Override
        public ExactReceipt confirm(MaintenanceStageObjectAuthority.Slot slot, ExactObjectRevision original,
                String digest) {
            owner.confirm(resolve(slot), original, digest);
            return new ExactReceipt(slot.output().uri(), original, digest);
        }

        @Override
        public List<ExactReceipt> verifiedOutputs() {
            requireActive();
            return owner.verified();
        }
    }
}
