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
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.MergedBase;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveRequest;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveResult;
import org.pangrova.protocol.v2.LanceRealtimeHistoryReadSelection;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.LanceMutationCandidate;
import org.pangrova.protocol.v2.LanceRealtimeMergeData;
import org.pangrova.protocol.v2.LanceRealtimeMergePlan;
import org.pangrova.protocol.v2.LanceRealtimeMergePrepared;
import org.pangrova.protocol.v2.LanceRealtimeMergePut;
import org.pangrova.protocol.v2.LanceRealtimeMergeRequest;
import org.pangrova.protocol.v2.LanceRealtimeMergeResult;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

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
        verifyHistory(2);
    }

    @Test
    void requiresTheOriginalSealedCarrierForTheMergedBase() {
        verifyHistory(3);
    }

    private static void verifyPublicationBase(AcceptedSourceSnapshot base, CatalogObjectMembership.ExactReceipt manifest,
            CatalogObjectMembership.ExactReceipt data, CatalogObjectMembership.ExactReceipt transaction) {
        var original = Optional.of(new MergedBase(manifest, data));
        if (base.version() == 2) {
            assertEquals(Optional.empty(), MergedBase.encode(base, Optional.empty()));
            assertThrows(IllegalArgumentException.class, () -> MergedBase.encode(base, original));
            return;
        }
        var wire = MergedBase.encode(base, original).orElseThrow();
        assertEquals(data, NativeDatasetReadReceiptCodec.decodeObject(ROOT, wire.getData()));
        assertThrows(IllegalArgumentException.class, () -> MergedBase.requireWire(base, Optional.empty()));
        assertThrows(IllegalArgumentException.class, () ->
                MergedBase.requireWire(base, Optional.of(wire.toBuilder().clearManifest().build())));
        assertThrows(IllegalArgumentException.class, () ->
                MergedBase.encode(base, Optional.of(new MergedBase(manifest, transaction))));
        var oversized = receipt("data/large.lance", "large", 64 * MIB + 1, data.sha256());
        assertThrows(IllegalArgumentException.class, () ->
                MergedBase.encode(base, Optional.of(new MergedBase(manifest, oversized))));
    }

    private static void verifyHistory(long version) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
        var base = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "instance", 1),
                "tenant-a", "uuid", 1, ROOT, version, "_pangrova/prepared/" + MEMBERSHIP + ".manifest",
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
        var transaction = receipt("_transactions/" + (version - 1)
                + "-00000000-0000-0000-0000-000000000001.txn", "txn", 128,
                Sha256Digests.sha256Hex("original-transaction"));
        var physical = receipt(version == 2 ? "_versions/history" : "data/merged.lance", "member", 128,
                Sha256Digests.sha256Hex("history"));
        verifyPublicationBase(base, manifest, physical, transaction);
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        String digest = CatalogObjectMembership.retained(scope, List.of(transaction.toMembershipReceipt(scope),
                physical.toMembershipReceipt(scope)).iterator()).digest(scope);
        var pinned = NativeRealtimeHistoryReadCodec.member(base, transaction, true);
        var member = NativeRealtimeHistoryReadCodec.member(base, physical, version == 2);
        var page = new RealtimeEventHistoryAuthority.Page(selection.commitFingerprint(),
                SourceRetentionIdentity.from(base), source, selection.stream(), selection.checkpoint(),
                List.of(stage), "", transaction, version == 2 ? List.of() : List.of(physical));
        page.requireSelection(selection, "", 1, NativeDatasetReadReceiptPort.ReadPlanningLimits.standard());
        assertEquals(version == 2 ? List.of(pinned) : List.of(pinned, member),
                NativeRealtimeHistoryReadCodec.baseMembers(base, page, MIB));
        assertThrows(IllegalArgumentException.class, () ->
                NativeRealtimeHistoryReadCodec.baseMembers(base, page, base.manifestSize() + 127));
        assertThrows(IllegalArgumentException.class, () -> new RealtimeEventHistoryAuthority.Page(
                selection.commitFingerprint(), SourceRetentionIdentity.from(base), source, selection.stream(),
                selection.checkpoint(), List.of(stage), "", transaction, version == 2 ? List.of(physical) : List.of()));
        var wrong = new RealtimeEventHistoryAuthority.Page(selection.commitFingerprint(),
                SourceRetentionIdentity.from(base), source, selection.stream(), selection.checkpoint(),
                List.of(stage), "", physical, page.data());
        assertThrows(IllegalArgumentException.class, () -> wrong.requireSelection(selection, "", 1,
                NativeDatasetReadReceiptPort.ReadPlanningLimits.standard()));
        long deadline = Instant.parse("2030-01-01T00:00:00Z").toEpochMilli();
        long horizon = deadline + 3600000;
        long fixedProviderUntil = horizon + 60000;
        var original = LanceRealtimeHistoryObserveRequest.newBuilder()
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
        if (version == 3) {
            assertThrows(IllegalArgumentException.class,
                    () -> NativeRealtimeHistoryReadCodec.requireObservation(original, false));
            assertThrows(IllegalArgumentException.class, () -> NativeRealtimeHistoryReadCodec.requireObservation(
                    original.toBuilder().addObservedMembers(member.toBuilder().setFormatMetadata(true)).build(),
                    false));
        }
        var request = version == 2 ? original : original.toBuilder().addObservedMembers(member).build();
        assertThrows(IllegalArgumentException.class, () -> NativeRealtimeHistoryReadCodec.requireObservation(
                request.toBuilder().clearObservedMembers().build(), false));
        assertThrows(IllegalArgumentException.class, () -> NativeRealtimeHistoryReadCodec.requireObservation(
                request.toBuilder().addObservedMembers(member).build(), false));
        assertThrows(IllegalArgumentException.class, () -> NativeRealtimeHistoryReadCodec.requireObservation(
                request.toBuilder().setObservedMembers(0, pinned.toBuilder().setFormatMetadata(false)).build(), false));
        var step = original.toBuilder().setPhysicalReadBytes(64 * MIB).addObservedMembers(member).build();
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
        assertEquals(List.of(transaction, physical),
                NativeRealtimeHistoryReadCodec.requireSelection(frozen, catalog).members());
        verifyMerge(request, frozen);
    }

    private static void verifyMerge(LanceRealtimeHistoryObserveRequest request,
            LanceRealtimeHistoryReadSelection frozen) {
        var intent = LanceMutationIntent.newBuilder().setPublicationIntentId("e".repeat(64))
                .setTransactionUuid("00000000-0000-0000-0000-000000000002").setTimestampEpochNanos(1).build();
        var plan = LanceRealtimeMergePlan.newBuilder().setIntent(intent)
                .setSelection(frozen.toBuilder().clearPhysicalProjection().addAllPhysicalProjection(
                        RealtimeCdcEventSchema.names()))
                .setCommittedFingerprint(frozen.getStage().getCommitFingerprint())
                .setSecurity(request.getSecurity()).setExecutionId(request.getExecutionId())
                .setExecutionOwner(request.getExecutionOwner()).setControlEpoch(request.getControlEpoch())
                .setTargetWorkerId(request.getTargetWorkerId()).setTargetWorker(request.getTargetWorker())
                .setDeadlineEpochMs(request.getDeadlineEpochMs()).setPhysicalReadBytes(64 * MIB)
                .setMetadataBytes(MIB).setNativeMemoryBytes(64 * MIB).setDataBytes(8 * MIB)
                .setObservationBytes(64 * MIB).build();
        var prepare = LanceRealtimeMergeRequest.newBuilder().setPlan(plan).setPrepare(true).build();
        if (frozen.getStage().getAcceptedBase().getVersion() == 3) {
            assertThrows(IllegalArgumentException.class, () -> NativeRealtimeMergeCodec.requireRequest(prepare));
            return;
        }
        NativeRealtimeMergeCodec.requireRequest(prepare);
        for (var invalid : List.of(plan.toBuilder().setSelection(frozen),
                plan.toBuilder().setCommittedFingerprint(frozen.getStage().getStageSha256()),
                plan.toBuilder().setDataBytes(64 * MIB + 1), plan.toBuilder().setPhysicalReadBytes(1),
                plan.toBuilder().setDeadlineEpochMs(frozen.getImmutableRetentionUntilEpochMs() + 1),
                plan.toBuilder().setSecurity(plan.getSecurity().toBuilder().setTenantId("another-tenant")))) {
            assertThrows(IllegalArgumentException.class, () -> NativeRealtimeMergeCodec.requireRequest(
                    prepare.toBuilder().setPlan(invalid).build()));
        }
        verifyOriginalMergeOutput(prepare);
    }

    private static void verifyOriginalMergeOutput(LanceRealtimeMergeRequest prepare) {
        var plan = prepare.getPlan();
        var manifest = ByteString.copyFromUtf8("merged");
        var transaction = ByteString.copyFromUtf8("original transaction");
        var candidate = LanceMutationCandidate.newBuilder().setIntent(plan.getIntent())
                .setSourceManifestSha256(plan.getSelection().getStage().getAcceptedBase().getManifestSha256())
                .setCandidateManifestBytes(manifest)
                .setCandidateManifestSha256(ProtocolChecksums.sha256(manifest.toByteArray()))
                .setTransactionRelativePath("_transactions/2-" + plan.getIntent().getTransactionUuid() + ".txn")
                .setTransactionSha256(ProtocolChecksums.sha256(transaction.toByteArray()));
        var content = Sha256Digests.sha256Hex("data");
        var data = LanceRealtimeMergeData.newBuilder().setRelativePath("data/event.lance")
                .setSha256(ByteString.copyFrom(HexFormat.of().parseHex(content))).setSizeBytes(4).build();
        var prepared = LanceRealtimeMergePrepared.newBuilder().setPlanSha256(NativeRealtimeMergeCodec.digest(plan))
                .setCandidate(candidate).setCandidateVersion(3).setSdkJoined(true).setTransactionBytes(transaction)
                .setData(data).setRequestedReadBytes(4096).build();
        var result = LanceRealtimeMergeResult.newBuilder().setPrepared(prepared)
                .setRequestSha256(NativeRealtimeMergeCodec.digest(prepare)).build();
        NativeRealtimeMergeCodec.requireResult(prepare, result);
        assertThrows(IllegalArgumentException.class, () -> NativeRealtimeMergeCodec.requireResult(prepare,
                result.toBuilder().setPrepared(prepared.toBuilder().setSdkJoined(false)).build()));
        var put = prepare.toBuilder().setPut(LanceRealtimeMergePut.newBuilder().setData(data)
                .setReservationId("f".repeat(64))
                .setPreparationSha256(NativeRealtimeMergeCodec.digest(prepared))).build();
        var receipt = NativeDatasetReadReceiptCodec.encodeObject(ROOT,
                receipt(data.getRelativePath(), "immutable-data", 4, content));
        var ack = LanceRealtimeMergeResult.newBuilder().setAcknowledged(receipt)
                .setRequestSha256(NativeRealtimeMergeCodec.digest(put)).build();
        NativeRealtimeMergeCodec.requireResult(put, ack);
        var command = RealtimeMergeAuthority.Command.retained(put.toByteArray());
        var reply = command.retainedReply(ack.toByteArray());
        assertEquals(2, command.phase());
        assertEquals(plan.getTargetWorkerId(), command.workerId());
        assertEquals(ByteString.copyFrom(command.digest()), ack.getRequestSha256());
        assertEquals(ack.toByteString(), ByteString.copyFrom(reply.bytes()));
        assertEquals(revision(data.getRelativePath(), "immutable-data", 4), reply.acknowledgedRevision());
        assertThrows(IllegalArgumentException.class, () -> command.retainedReply(result.toByteArray()));
        assertThrows(IllegalStateException.class, () -> command.retainedReply(
                ack.toByteString().concat(ack.toByteString()).toByteArray()));
        assertThrows(IllegalArgumentException.class, () -> RealtimeMergeAuthority.Command.retained(
                put.toByteString().concat(put.toByteString()).toByteArray()));
        var duplicateOperation = put.toBuilder().clearPlan().build().toByteString();
        assertThrows(IllegalStateException.class, () -> RealtimeMergeAuthority.Command.retained(
                put.toByteString().concat(duplicateOperation).toByteArray()));
        assertThrows(IllegalStateException.class, () -> RealtimeMergeAuthority.Command.retained(new byte[] {-1}));
        assertThrows(IllegalArgumentException.class, () -> NativeRealtimeMergeCodec.requireResult(put,
                ack.toBuilder().setAcknowledged(receipt.toBuilder().setContentSha256(
                        candidate.getTransactionSha256())).build()));
        var retirement = prepare.toBuilder()
                .setRetirePreparationSha256(NativeRealtimeMergeCodec.digest(prepared)).build();
        NativeRealtimeMergeCodec.requireResult(retirement, LanceRealtimeMergeResult.newBuilder()
                .setRequestSha256(NativeRealtimeMergeCodec.digest(retirement)).setRetired(true).build());
    }

    private static CatalogObjectMembership.ExactReceipt receipt(String path, String version, long bytes, String sha) {
        return new CatalogObjectMembership.ExactReceipt(ROOT + "/" + path, revision(path, version, bytes), sha);
    }

    private static ExactObjectRevision revision(String path, String version, long bytes) {
        return new ExactObjectRevision(StorageType.S3, SCOPE, "table/" + path, version, bytes);
    }
}
