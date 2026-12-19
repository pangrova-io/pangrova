package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcEventIdentity;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveRequest;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveResult;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Positive canonical shape only; actual provider retention is checked by the filesystem SDK fixture. */
class NativeRealtimeHistoryRetentionCodecTest {
    private static final String ROOT = "s3://acceptance/table";
    private static final String SCOPE = "a".repeat(64);
    private static final String MEMBERSHIP = "b".repeat(64);
    private static final String MANIFEST = "c".repeat(64);
    private static final String SCHEMA = "d".repeat(64);
    private static final long MIB = 1024L * 1024L;

    @Test
    void freezesTheOriginalCompletePhysicalCohortAndFixedProviderHorizon() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
        var base = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "instance", 1),
                "tenant-a", "uuid", 1, ROOT, 2, "_pangrova/prepared/" + MEMBERSHIP + ".manifest",
                HexFormat.of().parseHex(MANIFEST), HexFormat.of().parseHex(SCHEMA), 1024, "V2", MEMBERSHIP, 1, SCOPE);
        var source = new CdcSourceIncarnation("kafka", "original-training-history");
        var selection = new RealtimeEventHistoryAuthority.Selection(
                new SourceTableKey("tenant-a", new SchemaTableName("raw", "source")), base,
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("history-owner")),
                Sha256Digests.sha256Hex("commit-fixture"), "training-events", "checkpoint-fixture", source);
        String fragment = Sha256Digests.sha256Hex("fragment");
        String stagePath = "_pangrova/realtime-staging/fixture/fragment-" + fragment + ".arrow";
        String shard = CdcEventIdentity.shardId(selection.source(), "training-events", 0)
                .toString().replace("-", "");
        var stage = new RealtimeEventHistoryAuthority.Stage(Sha256Digests.sha256Hex("stage"), fragment,
                "original-store", shard, 1, 1, "training-events", 0, 0, 2, 2,
                revision(stagePath, "stage-version", 64), 4096);
        var manifest = receipt(base.manifestRelativePath(), "base-version", 1024, MANIFEST);
        var transaction = receipt("_transactions/1-00000000-0000-0000-0000-000000000001.txn", "txn", 128,
                Sha256Digests.sha256Hex("original-transaction"));
        var physical = receipt("_versions/history", "member", 128, Sha256Digests.sha256Hex("history"));
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        String digest = CatalogObjectMembership.retained(scope, List.of(transaction.toMembershipReceipt(scope),
                physical.toMembershipReceipt(scope)).iterator()).digest(scope);
        var pinned = NativeRealtimeHistoryReadCodec.member(base, transaction, true);
        var member = NativeRealtimeHistoryReadCodec.member(base, physical, true);
        long deadline = Instant.parse("2030-01-01T00:00:00Z").toEpochMilli();
        long horizon = deadline + 3600000;
        long fixedProviderUntil = horizon + 60000;
        var request = LanceRealtimeHistoryObserveRequest.newBuilder()
                .setStage(NativeRealtimeHistoryReadCodec.stage(selection, stage, catalog)).addObservedMembers(pinned)
                .setManifest(NativeRealtimeHistoryReadCodec.manifest(base, manifest))
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant-a").setPrincipal("owner"))
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("original").setFencingToken(1))
                .setExecutionId("original-query").setControlEpoch(1).setTargetWorkerId("worker")
                .setTargetWorker(WorkerExecutionIdentity.newBuilder().setAdmissionDomainId("worker-domain")
                        .setIncarnationId("worker-incarnation"))
                .setDeadlineEpochMs(deadline).setRetentionUntilEpochMs(horizon)
                .setMetadataBytes(1 * MIB).setNativeMemoryBytes(64 * MIB).setPhysicalReadBytes(128 * MIB).build();
        assertThrows(IllegalArgumentException.class, () -> NativeRealtimeHistoryReadCodec.requireObservation(
                request.toBuilder().clearObservedMembers().build(), false));
        assertThrows(IllegalArgumentException.class, () -> NativeRealtimeHistoryReadCodec.requireObservation(
                request.toBuilder().addObservedMembers(member).build(), false));
        assertThrows(IllegalArgumentException.class, () -> NativeRealtimeHistoryReadCodec.requireObservation(
                request.toBuilder().setObservedMembers(0, pinned.toBuilder().setFormatMetadata(false)).build(), false));
        var step = request.toBuilder().setPhysicalReadBytes(64 * MIB).addObservedMembers(member).build();
        var raw = LanceRealtimeHistoryObserveResult.newBuilder().setComplete(true).addMembers(pinned).addMembers(member)
                .setPhysicalCohortSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(digest))))
                .setRequestSha256(ProtocolChecksums.sha256(step.toByteArray()).getDigest())
                .setRequestedPhysicalReadBytes(4096).build();
        assertEquals(List.of(manifest, receipt(stagePath, "stage-version", 64, fragment), transaction, physical),
                NativeRealtimeHistoryReadCodec.completedOriginalObjects(step, raw));
        var completed = raw.toBuilder().setRequestSha256(ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                .setRequestedPhysicalReadBytes(8192).setImmutableRetentionUntilEpochMs(fixedProviderUntil).build();
        var replaced = pinned.toBuilder().setReceipt(pinned.getReceipt().toBuilder()
                .setRevision(pinned.getReceipt().getRevision().toBuilder().setVersionId("other-version"))).build();
        assertThrows(IllegalArgumentException.class, () -> NativeRealtimeHistoryReadCodec.freeze(request,
                completed.toBuilder().setMembers(0, replaced).build(), List.of("id")));
        var frozen = NativeRealtimeHistoryReadCodec.freeze(request, completed, List.of("id"));
        NativeRealtimeHistoryReadCodec.requireImmutableRetention(frozen, horizon);
        assertEquals(fixedProviderUntil, frozen.getImmutableRetentionUntilEpochMs());
        assertEquals(List.of(transaction, physical), NativeRealtimeHistoryReadCodec.requireSelection(frozen, catalog).members());
    }

    private static CatalogObjectMembership.ExactReceipt receipt(String path, String version, long bytes, String sha) {
        return new CatalogObjectMembership.ExactReceipt(ROOT + "/" + path, revision(path, version, bytes), sha);
    }

    private static ExactObjectRevision revision(String path, String version, long bytes) {
        return new ExactObjectRevision(StorageType.S3, SCOPE, "table/" + path, version, bytes);
    }
}
