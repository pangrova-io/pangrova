package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.PaimonAppendAuthority;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.CatalogSnapshotCommit;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

class PaimonPreparedAppendCommitTest {
    @TempDir java.nio.file.Path directory;

    @Test
    void actualFileStoreCommitSuppliesNewPhysicalManifestsBeforeCatalogPublicationAndRetriesOnlySealedWire()
            throws Exception {
        var io = new LocalFileIO();
        try (var local = new FileSystemCatalog(io, new Path(directory.toString()))) {
            var table = PaimonAppendManifestClosureTest.table(local);
            var parent = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main", "s3://bucket/root/events",
                    "journaled-sdk-writer", UUID.randomUUID(), 0);
            var budget = new PaimonManifestClosure.Budget(16_000_000, 20, 100, 100, 100_000);
            var plan = new PaimonPreparedAppendCommit.Plan(parent, null, PaimonTableIdentity.schemaFingerprint(table.schema()),
                    Sha256Digests.sha256Hex("original-authorized-execution"), budget, false);
            var journal = new Journal();
            var requests = new ArrayList<String>();
            var conflict = new java.util.concurrent.atomic.AtomicBoolean();
            var statistics = new AtomicReference<List<PartitionStatistics>>();
            var endpoint = new DelegateCatalog(local) {
                @Override public boolean commitSnapshot(Identifier id, String uuid, String baseSnapshotUuid, Snapshot snapshot,
                        List<PartitionStatistics> stats) {
                    assertThat(baseSnapshotUuid).isNull();
                    assertThat(id.getObjectName()).isEqualTo("events");
                    assertThat(journal.prepared.tableUuid().toString()).isEqualTo(uuid);
                    var digest = PaimonSnapshotCommitPolicy.requestDigest(new CommitTableRequest(uuid, baseSnapshotUuid, snapshot, stats));
                    assertThat(digest).isEqualTo(journal.prepared.requestDigest());
                    statistics.set(stats);
                    requests.add(digest);
                    if (requests.size() == 2) throw new IllegalStateException("unknown response");
                    return !conflict.get();
                }
                @Override public CatalogLoader catalogLoader() { return local.catalogLoader(); }
                @Override public void close() { }
            };
            var identity = Identifier.create("db", "events");
            var sourceOpens = new AtomicInteger();
            var raw = new AtomicReference<Snapshot>();
            try (var callback = new PaimonPreparedAppendCommit(plan, sdk -> {
                sourceOpens.incrementAndGet();
                raw.set(sdk);
                return PaimonSharedObjectFileIOTest.stagedInput(table, sdk, io, parent, budget);
            }, journal, new CatalogSnapshotCommit(endpoint, identity, parent.tableId().toString()))) {
                var env = PaimonCatalogAppendSession.environment(null, callback);
                var writerTable = FileStoreTableFactory.create(io, table.location(), table.schema(), env);
                try (var write = writerTable.newWrite(plan.fingerprint());
                     var commit = writerTable.newCommit(plan.fingerprint())) {
                    write.write(GenericRow.of(101L));
                    commit.withOperation(Snapshot.Operation.WRITE);
                    commit.commit(write.prepareCommit());
                }
                assertThat(raw.get().id()).isOne();
                assertThat(raw.get().commitUser()).isEqualTo(plan.fingerprint());
                assertThat(table.snapshotManager().snapshotExists(1)).isFalse();
                assertThat(journal.rows).anyMatch(r -> r.uri().endsWith(".parquet"))
                        .anyMatch(r -> r.uri().contains("/manifest/"));
                assertThatThrownBy(callback::retryPrepared).hasMessageContaining("unknown response");
                assertThat(callback.retryPrepared()).isTrue();
                assertThat(callback.commit(null, raw.get(), "main", statistics.get())).isTrue();
                var forged = PaimonSnapshotCommitPolicy.mark(raw.get(), Map.of("pangrova.snapshot-cas.v1.parent", "fake"));
                assertThatThrownBy(() -> callback.commit(null, forged, "main", statistics.get())).hasMessageContaining("reserved");
                try (var failing = new PaimonPreparedAppendCommit(plan, sdk -> {
                    throw new java.io.IOException("staged receipt absent");
                }, new Journal(), new CatalogSnapshotCommit(endpoint, identity, parent.tableId().toString()))) {
                    assertThatThrownBy(failing::retryPrepared).hasMessageContaining("No Paimon prepare");
                    assertThatThrownBy(() -> failing.commit(null, raw.get(), "main", statistics.get()))
                            .hasMessageContaining("staged receipt absent");
                }
                var revoked = new Journal() {
                    @Override public void retain(PaimonCatalogProposal p, List<CatalogObjectMembership.Receipt> receipts) {
                        throw new SecurityException("lost original journal fence");
                    }
                };
                try (var fenced = new PaimonPreparedAppendCommit(plan,
                        sdk -> PaimonSharedObjectFileIOTest.stagedInput(table, sdk, io, parent, budget), revoked,
                        new CatalogSnapshotCommit(endpoint, identity, parent.tableId().toString()))) {
                    assertThatThrownBy(() -> fenced.commit(null, raw.get(), "main", statistics.get()))
                            .hasMessageContaining("lost original journal fence");
                }
                assertThat(requests).hasSize(4).containsOnly(journal.prepared.requestDigest());
                assertThatThrownBy(() -> callback.commit(null, raw.get(), "main", List.of(
                        new PartitionStatistics(Map.of("p", "changed"), 1, 1, 1, 1, 1))))
                        .hasMessageContaining("different SDK append");
                assertThatThrownBy(() -> callback.commit(null, raw.get(), "topic", List.of()))
                        .hasMessageContaining("original catalog plan");
                assertThat(sourceOpens).hasValue(1);
                assertThat(journal.prepares).isOne();
                verifySecondGeneration(table, io, local, parent, budget, plan, journal);
                conflict.set(true);
                assertThatThrownBy(() -> callback.commit(null, raw.get(), "main", statistics.get()))
                        .hasMessageContaining("Paimon original catalog parent changed");
                assertThat(callback.retryPrepared()).isFalse();
                assertThat(requests).hasSize(6).containsOnly(journal.prepared.requestDigest());
                assertThat(sourceOpens).hasValue(1);
                assertThat(journal.prepares).isOne();
            }
        }
    }

    @Test
    void officialSdkBorrowerDoesNotOwnHostTransportAndCloseDrainsTheOriginalReplay() throws Exception {
        var io = new LocalFileIO();
        try (var local = new FileSystemCatalog(io, new Path(directory.toString()))) {
            var table = PaimonAppendManifestClosureTest.table(local);
            var parent = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main", "s3://bucket/root/events",
                    "journaled-sdk-writer", UUID.randomUUID(), 0);
            var budget = new PaimonManifestClosure.Budget(16_000_000, 20, 100, 100, 100_000);
            var plan = new PaimonPreparedAppendCommit.Plan(parent, null, PaimonTableIdentity.schemaFingerprint(table.schema()),
                    Sha256Digests.sha256Hex("borrowed-sdk-owner"), budget, false);
            var journal = new Journal();
            var calls = new AtomicInteger();
            var closes = new AtomicInteger();
            var replayEntered = new CountDownLatch(1);
            var releaseReplay = new CountDownLatch(1);
            var closeStarted = new CountDownLatch(1);
            var transportClosed = new CountDownLatch(1);
            var cleanupFailure = new IllegalStateException("catalog transport cleanup failed");
            var endpoint = new DelegateCatalog(local) {
                @Override public boolean commitSnapshot(Identifier id, String uuid, String baseSnapshotUuid, Snapshot snapshot,
                        List<PartitionStatistics> stats) {
                    var digest = PaimonSnapshotCommitPolicy.requestDigest(new CommitTableRequest(uuid, baseSnapshotUuid, snapshot, stats));
                    assertThat(digest).isEqualTo(journal.prepared.requestDigest());
                    if (calls.incrementAndGet() == 2) {
                        replayEntered.countDown();
                        awaitRelease(releaseReplay);
                    }
                    return true;
                }

                @Override public CatalogLoader catalogLoader() { return local.catalogLoader(); }
                @Override public void close() {
                    closes.incrementAndGet();
                    transportClosed.countDown();
                    throw cleanupFailure;
                }
            };
            var callback = new PaimonPreparedAppendCommit(plan,
                    sdk -> PaimonSharedObjectFileIOTest.stagedInput(table, sdk, io, parent, budget), journal,
                    new CatalogSnapshotCommit(endpoint, Identifier.create("db", "events"), parent.tableId().toString()));
            var env = PaimonCatalogAppendSession.environment(null, callback);
            var writerTable = FileStoreTableFactory.create(io, table.location(), table.schema(), env);
            try (var write = writerTable.newWrite(plan.fingerprint());
                 var commit = writerTable.newCommit(plan.fingerprint())) {
                write.write(GenericRow.of(101L));
                commit.withOperation(Snapshot.Operation.WRITE);
                commit.commit(write.prepareCommit());
            }
            // Actual Paimon FileStoreCommitImpl.close() quietly closes the borrowed callback, not the host.
            assertThat(closes).hasValue(0);
            assertThat(journal.prepares).isOne();
            var borrowed = env.snapshotCommit(null);
            borrowed.close();
            assertThatThrownBy(() -> borrowed.commit(null, null, "main", List.of())).hasMessageContaining("callback is closed");
            var executor = Executors.newFixedThreadPool(2);
            try {
                var replay = executor.submit(callback::retryPrepared);
                assertThat(replayEntered.await(5, TimeUnit.SECONDS)).isTrue();
                var closing = executor.submit(() -> {
                    closeStarted.countDown();
                    callback.close();
                    return null;
                });
                assertThat(closeStarted.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(transportClosed.await(100, TimeUnit.MILLISECONDS)).isFalse();
                releaseReplay.countDown();
                assertThat(replay.get(5, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> closing.get(5, TimeUnit.SECONDS)).hasCause(cleanupFailure);
                assertThat(closes).hasValue(1);
                assertThatThrownBy(callback::close).hasCause(cleanupFailure);
                assertThatThrownBy(callback::retryPrepared).hasMessageContaining("owner is closed");
                assertThatThrownBy(() -> env.snapshotCommit(null)).hasMessageContaining("owner is closed");
                assertThat(calls).hasValue(2);
            } finally {
                releaseReplay.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static void awaitRelease(CountDownLatch release) {
        try {
            if (!release.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("original replay still blocked");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("original replay interrupted", failure);
        }
    }

    private static void verifySecondGeneration(FileStoreTable table, LocalFileIO io, FileSystemCatalog local,
            PaimonSnapshotCommitPolicy.Head genesis, PaimonManifestClosure.Budget budget,
            PaimonPreparedAppendCommit.Plan first, Journal journal) throws Exception {
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", genesis.tableId(), "main", "db", "events", genesis.scope(), 0, first.schemaFingerprint());
        var next = new PaimonSnapshotCommitPolicy.Head(genesis.tableId(), "main", genesis.tableRoot(),
                genesis.namespaceId(), UUID.randomUUID(), 1);
        var accepted = new PaimonRetainedPublication(root, next.revision(), 1, journal.prepared.fingerprint(),
                journal.prepared.requestDigest(), journal.prepared.membershipDigest(), journal.rows.size());
        var pair = new PaimonAcceptedRequest(accepted, journal.prepared, PaimonAcceptedRequestKind.APPEND);
        assertThatThrownBy(() -> PaimonOriginalAppendParent.from(next, root, first.schemaFingerprint(),
                Optional.empty())).hasMessageContaining("Missing");
        var pinned = PaimonOriginalAppendParent.from(next, root, first.schemaFingerprint(), Optional.of(pair));
        assertThatThrownBy(() -> pinned.copyWithBranch("foreign")).hasMessageContaining("branches");
        assertThatThrownBy(() -> pinned.rollback(null)).hasMessageContaining("cannot roll back");
        for (long foreign : List.of(502L, 503L)) {
            String who = "unrelated-" + foreign;
            try (var w = table.newWrite(who); var c = table.newCommit(who)) {
                w.write(GenericRow.of(foreign));
                c.commit(w.prepareCommit());
            }
        }
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(2);
        var nextJournal = new Journal();
        var catalog = new DelegateCatalog(local) {
            @Override public boolean commitSnapshot(Identifier id, String uuid, String baseSnapshotUuid, Snapshot snapshot,
                    List<PartitionStatistics> statistics) {
                assertThat(baseSnapshotUuid).isEqualTo(pinned.snapshotUuid());
                assertThat(snapshot.id()).isEqualTo(2);
                assertThat(snapshot.totalRecordCount()).isEqualTo(2L);
                return true;
            }
            @Override public CatalogLoader catalogLoader() { return local.catalogLoader(); }
            @Override public void close() { }
        };
        var nextPlan = new PaimonPreparedAppendCommit.Plan(next, pinned.snapshotUuid(), first.schemaFingerprint(),
                Sha256Digests.sha256Hex("second-authorized-owner"), budget, pinned.compactionHistory());
        try (var callback = new PaimonPreparedAppendCommit(nextPlan,
                sdk -> PaimonSharedObjectFileIOTest.stagedInput(table, sdk, io, next, budget), nextJournal,
                new CatalogSnapshotCommit(catalog, Identifier.create("db", "events"), next.tableId().toString()))) {
            var env = PaimonCatalogAppendSession.environment(pinned, callback);
            var authoritative = FileStoreTableFactory.create(io, table.location(), table.schema(), env);
            assertThat(authoritative.snapshotManager().latestSnapshotId()).isOne();
            assertThat(authoritative.snapshotManager().latestSnapshot().commitUser()).isEqualTo(first.fingerprint());
            try (var w = authoritative.newWrite(nextPlan.fingerprint()); var c = authoritative.newCommit(nextPlan.fingerprint())) {
                w.write(GenericRow.of(202L));
                c.withOperation(Snapshot.Operation.WRITE);
                c.commit(w.prepareCommit());
            }
        }
        var oldData = journal.rows.stream().filter(r -> r.uri().endsWith(".parquet")).map(
                CatalogObjectMembership.Receipt::uri).toList();
        var newData = nextJournal.rows.stream().filter(r -> r.uri().endsWith(".parquet")).map(
                CatalogObjectMembership.Receipt::uri).toList();
        assertThat(oldData).hasSize(1);
        assertThat(newData).hasSize(2).containsAll(oldData);
        assertThat(table.snapshotManager().latestSnapshot().commitUser()).isEqualTo("unrelated-503");
    }

    private static class Journal implements PaimonAppendAuthority.Preparations {
        private PaimonCatalogProposal prepared;
        private List<CatalogObjectMembership.Receipt> rows = List.of();
        private int prepares;

        @Override public Optional<PaimonCatalogProposal> restore() { return Optional.ofNullable(prepared); }

        @Override public void retain(PaimonCatalogProposal proposal, List<CatalogObjectMembership.Receipt> receipts) {
            prepares++;
            prepared = proposal;
            rows = List.copyOf(receipts);
        }
    }
}
