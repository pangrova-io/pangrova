package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceIndexedFinalObjects;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceFinalizationObjectExchange.IndexedReserve;
import org.pangrova.protocol.catalog.LanceOriginalSourceInventory;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.SecurityContext;

import java.io.ByteArrayInputStream;
import java.lang.reflect.Proxy;
import java.nio.channels.SeekableByteChannel;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceIndexedFinalTransferTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String INTENT = "a".repeat(64);
    private static final String BASE = "b".repeat(64);
    private static final String SCHEMA = "0".repeat(64);
    private static final UUID RUN = new UUID(0, 42);
    private static final Instant TIME = Instant.ofEpochSecond(123);

    @Test
    void indexedReplayReadsItsFrozenVersionsWithoutReissuingWritesAndChargesEveryRange() throws Exception {
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, ROOT,
                "https://s3.example.invalid", "us-east-1", Map.of(), Map.of());
        var source = acceptedSource(location);
        var key = new SourceTableKey("tenant", new SchemaTableName("schema", "table"));
        var state = new SourceTableState(key, "table", ROOT, 1, 7, 4, 21, new byte[32], new byte[]{1});
        var reservation = new SourcePublicationReservation(state, RUN.toString(), INTENT, prepared(INTENT),
                Optional.of(source), location.revisionScopeSha256());
        var identity = LanceCompactionAuthority.FinalIdentity.from(reservation, TIME);
        var index = "_indices/" + UUID.randomUUID() + "/pages.lance";
        var successor = UUID.fromString(index.split("/")[1]);
        byte[] bytes = new byte[ExactObjectRangeTransfer.MAX_RANGE_BYTES + 11];
        byte[] metadata = {3, 4, 5};
        var output = new Output(ROOT + "/" + index, bytes.length, Sha256Digests.sha256Hex(bytes));
        var hash = Sha256Digests.sha256Hex(metadata);
        var initial = new IndexedReserve(
                new LanceCompactionFinalJoin.Metadata(identity.manifestUri(), metadata.length, hash),
                new LanceCompactionFinalJoin.Metadata(identity.transactionUri(), metadata.length, hash),
                new LanceCompactionFinalJoin.RemappedIndex(successor, 17, List.of(output)));
        var original = indexedSource(location, source, key);
        var proposal = initial.freeze(original, identity);
        var rows = proposal.outputs().stream().map(file -> recorded(location, file)).toList();
        var receipts = rows.stream().map(row -> new CatalogObjectMembership.ExactReceipt(
                row.slot().output().uri(), row.revision().orElseThrow(), row.slot().output().sha256())).toList();
        var physicalReads = new ArrayList<String>();
        var joined = new ArrayList<Long>();
        var result = LanceCompactionFinalTransfer.transferIndexed(session(rows, receipts), proposal,
                provider(location, Map.of(index, bytes, prepared(INTENT), metadata,
                        LanceCompactionAuthority.transactionRelativePath(reservation), metadata), physicalReads),
                location, frozen(proposal.outputs()), () -> {}, accounting(joined));
        assertThat(result.get(0).uri()).isEqualTo(ROOT + "/" + index);
        assertThat(result.get(1).uri()).isEqualTo(identity.transactionUri());
        assertThat(result.get(2).uri()).isEqualTo(identity.manifestUri());
        assertThat(joined).containsExactly((long) ExactObjectRangeTransfer.MAX_RANGE_BYTES, 11L, 3L, 3L);
        assertThat(physicalReads).containsExactly(index, index,
                LanceCompactionAuthority.transactionRelativePath(reservation), prepared(INTENT));

        physicalReads.clear();
        joined.clear();
        var accessor = provider(location, Map.of(index, bytes, prepared(INTENT), metadata,
                LanceCompactionAuthority.transactionRelativePath(reservation), metadata), physicalReads);
        var replayAccounting = new LanceCompactionFinalTransfer.ReadAccounting() {
            private boolean prepared;

            @Override public void prepareRecovery(long[] exactExtents) {
                assertThat(prepared).isFalse();
                assertThat(physicalReads).isEmpty();
                assertThat(exactExtents).containsExactly(ExactObjectRangeTransfer.MAX_RANGE_BYTES + 11L, 3L, 3L);
                prepared = true;
            }

            @Override public void begin(long rangeBytes) {
                assertThat(prepared).as("Frozen extents must be admitted before reading an output").isTrue();
            }

            @Override public void finish(long verifiedBytes) { joined.add(verifiedBytes); }

            @Override public void abort() { throw new AssertionError("Expected complete retained replay"); }
        };
        var resumed = LanceCompactionFinalTransfer.resumeIndexed(session(rows, receipts), original, identity,
                accessor, location, () -> {}, replayAccounting).orElseThrow();
        assertThat(resumed.inventory().index().successor()).isEqualTo(successor);
        assertThat(resumed.inventory().frozen()).isEqualTo(new LanceCompactionFinalJoin.Frozen(
                initial.manifest(), initial.transaction(), initial.index()));
        assertThat(resumed.receipts()).isEqualTo(result);
        assertThat(joined).containsExactly((long) ExactObjectRangeTransfer.MAX_RANGE_BYTES, 11L, 3L, 3L);
        assertThat(physicalReads).containsExactly(index, index,
                LanceCompactionAuthority.transactionRelativePath(reservation), prepared(INTENT));

        physicalReads.clear();
        joined.clear();
        var unfinished = new ArrayList<>(rows);
        unfinished.set(0, new Recorded(rows.get(0).slot(), CatalogWriteObjectState.RESERVED, Optional.empty()));
        assertThatThrownBy(() -> LanceCompactionFinalTransfer.resumeIndexed(session(unfinished, receipts), original,
                identity, accessor, location, () -> {}, accounting(joined))).hasMessageContaining("frozen SDK spool");
        unfinished.set(0, new Recorded(rows.get(0).slot(), CatalogWriteObjectState.STARTED, Optional.empty()));
        assertThatThrownBy(() -> LanceCompactionFinalTransfer.resumeIndexed(session(unfinished, receipts), original,
                identity, accessor, location, () -> {}, accounting(joined))).hasMessageContaining("unknown");
        assertThat(LanceCompactionFinalTransfer.resumeIndexed(session(List.of(), List.of()), original,
                identity, accessor, location, () -> {}, accounting(joined))).isEmpty();
        assertThat(physicalReads).isEmpty();
        assertThat(joined).isEmpty();
    }

    private static LanceCompactionAuthority.StageSource indexedSource(ObjectLocation location,
            AcceptedSourceSnapshot reference, SourceTableKey key) throws Exception {
        var deployment = reference.deployment();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider("lance").setConfigurationFingerprint(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(ByteString.copyFrom(new byte[32])))
                .build();
        var request = new CompactionPlanningRequest(new ConnectorMaintenanceRun(UUID.randomUUID(), RUN, "owner", 1,
                LanceCompactionAuthority.version("table", 4, 7).token()), key,
                new TableIdentity("LANCE", "table", ROOT, SCHEMA),
                new CompactionPlan.Budget(1, 4096, 64, 32L << 20, 32L << 20, 8, 32L << 20), catalog,
                SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader").build(), 1);
        var segment = UUID.randomUUID();
        var index = exact(location, "_indices/" + segment + "/old.lance", 12, BASE);
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
        var wanted = new CatalogObjectMembership.Required(index.uri(), index.revision().sizeBytes());
        var digest = CatalogObjectMembership.verifyExact(scope, List.of(wanted).iterator(),
                List.of(index).iterator()).digest(scope);
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(reference),
                exact(location, prepared(BASE), 32, SCHEMA), 1, digest);
        var original = LanceCompactionAuthority.StageSource.complete(reference, request, closure, List.of(index));
        var wire = LanceOriginalSourceInventory.from(original);
        return new LanceOriginalSourceInventory(wire.accepted(), wire.receipts(), wire.membershipSha256(),
                new LanceCompactionAuthority.StageSource.BTreeContributor(segment, 17, digest)).reopen(request);
    }

    private static AcceptedSourceSnapshot acceptedSource(ObjectLocation location) {
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("catalog", "instance", 1),
                "tenant", "table", 1, ROOT, 4, prepared(BASE), new byte[32], new byte[32], 32, "V2", BASE,
                1, location.revisionScopeSha256());
    }

    private static String prepared(String hash) { return "_pangrova/prepared/" + hash + ".manifest"; }

    private static CatalogObjectMembership.ExactReceipt exact(ObjectLocation location, String path,
            long bytes, String digest) {
        return new CatalogObjectMembership.ExactReceipt(ROOT + "/" + path,
                location.exactTarget(path, bytes).acknowledged("retained"), digest);
    }

    private static Recorded recorded(ObjectLocation location, Output output) {
        var target = location.exactTarget(output.uri().substring(ROOT.length() + 1), output.bytes());
        return new Recorded(new Slot(UUID.randomUUID(), INTENT, output, target),
                CatalogWriteObjectState.ACKNOWLEDGED, Optional.of(target.acknowledged("retained")));
    }

    private static LanceIndexedFinalObjects session(
            List<Recorded> rows, List<CatalogObjectMembership.ExactReceipt> receipts) {
        return (LanceIndexedFinalObjects) Proxy.newProxyInstance(LanceIndexedFinalObjects.class.getClassLoader(),
                new Class<?>[]{LanceIndexedFinalObjects.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "requireActive" -> null;
                    case "reopenIndexedFinalOutputs" -> rows;
                    case "verifiedOutputs" -> receipts;
                    case "acknowledged" -> rows.stream().filter(row -> row.slot().equals(args[0]))
                            .findFirst().orElseThrow().revision().orElseThrow();
                    case "confirm" -> new CatalogObjectMembership.ExactReceipt(((Slot) args[0]).output().uri(),
                            (ExactObjectRevision) args[1], (String) args[2]);
                    default -> throw new AssertionError("Replay must not mutate original slots: " + method);
                });
    }

    private static ObjectStoreAccessor provider(ObjectLocation location, Map<String, byte[]> bytes,
            List<String> physicalReads) {
        return (ObjectStoreAccessor) Proxy.newProxyInstance(ObjectStoreAccessor.class.getClassLoader(),
                new Class<?>[]{ObjectStoreAccessor.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "storageType" -> StorageType.S3;
                    case "supportsExactVersionReads" -> true;
                    case "statReservedRevision" -> {
                        var revision = (ExactObjectRevision) args[1];
                        String path = location.requireRevisionPath(StorageType.S3, revision);
                        yield new FileStat(path, bytes.get(path).length, TIME, "etag", "application/octet-stream",
                                revision.versionId(), null, revision.versionId());
                    }
                    case "openRevisionRange" -> {
                        String path = location.requireRevisionPath(StorageType.S3, (ExactObjectRevision) args[1]);
                        physicalReads.add(path);
                        yield new ByteArrayInputStream(bytes.get(path),
                                Math.toIntExact((long) args[2]), Math.toIntExact((long) args[3]));
                    }
                    default -> throw new AssertionError("Replay must not submit provider writes: " + method);
                });
    }

    private static LanceCompactionFinalTransfer.FrozenMetadata frozen(List<Output> outputs) {
        return new LanceCompactionFinalTransfer.FrozenMetadata() {
            @Override public Output output(int ordinal) { return outputs.get(ordinal); }
            @Override public SeekableByteChannel open(int ordinal) {
                throw new AssertionError("Acknowledged original cannot re-open its local staged source");
            }
        };
    }

    private static LanceCompactionFinalTransfer.ReadAccounting accounting(List<Long> joined) {
        return new LanceCompactionFinalTransfer.ReadAccounting() {
            @Override public void prepareRecovery(long[] exactExtents) {
                assertThat(exactExtents).containsExactly(ExactObjectRangeTransfer.MAX_RANGE_BYTES + 11L, 3L, 3L);
            }
            @Override public void begin(long bytes) {}
            @Override public void finish(long bytes) { joined.add(bytes); }
            @Override public void abort() { throw new AssertionError("Expected complete retained readback"); }
        };
    }
}
