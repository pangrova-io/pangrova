package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.v2.LanceRealtimeMergedBase;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Exact original pending journal, VERIFIED event stage cohort and immutable terminal Native receipts. */
@Internal
public interface RealtimeEventPublicationAuthority {
    /** Observes an already admitted exact event target with the same real write authority. */
    Optional<MergedBase> requireObservation(Observation original);

    /** Exact physical inputs of a nonempty base, established within the publication authorization. */
    record MergedBase(CatalogObjectMembership.ExactReceipt manifest, CatalogObjectMembership.ExactReceipt data) {
        public MergedBase {
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(data);
        }

        /** Only the initial empty generation can be opened without exact merged objects. */
        public static Optional<LanceRealtimeMergedBase> encode(AcceptedSourceSnapshot source,
                Optional<MergedBase> original) {
            var result = original.map(base -> LanceRealtimeMergedBase.newBuilder()
                    .setManifest(NativeRealtimeHistoryReadCodec.manifest(source, base.manifest()))
                    .setData(NativeRealtimeHistoryReadCodec.member(source, base.data(), false).getReceipt()).build());
            requireWire(source, result);
            return result;
        }

        /** Validate exact provider scope and size before dispatch or local memory admission. */
        public static void requireWire(AcceptedSourceSnapshot source, Optional<LanceRealtimeMergedBase> original) {
            if (source.version() == 2 && original.isEmpty()) return;
            if (source.version() != 3 || original.isEmpty() || !source.datasetUri().startsWith("s3://")
                    || source.manifestSize() <= 0
                    || source.manifestSize() > NativeRealtimeHistoryReadCodec.MAX_METADATA_BYTES) {
                throw new IllegalArgumentException("Realtime publication lacks its exact accepted generation");
            }
            var base = original.orElseThrow();
            var data = base.getData();
            if (!base.getUnknownFields().asMap().isEmpty() || !base.hasManifest() || !base.hasData()
                    || !data.getRelativePath().matches("data/[^/]+\\.lance")
                    || data.getRevision().getSizeBytes() <= 0
                    || data.getRevision().getSizeBytes() > NativeRealtimeHistoryReadCodec.MAX_DECODED_BYTES) {
                throw new IllegalArgumentException("Realtime publication requires a single bounded DATA member");
            }
            NativeRealtimeHistoryReadCodec.requireManifest(source, base.getManifest());
            var file = NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), data);
            file.toMembershipReceipt(new CatalogObjectMembership.Scope(
                    source.exactRevisionScopeSha256(), source.datasetUri()));
        }
    }

    record Observation(AcceptedSourceSnapshot base, String principal, WriteAuthorizationReceipt authorization) {
        public Observation {
            Objects.requireNonNull(base);
            Objects.requireNonNull(authorization);
            if (principal == null || principal.isBlank()) throw new IllegalArgumentException("Principal required");
        }
    }

    /** No new claim is acquired by this observation. The original current publisher already owns its journal. */
    List<VerifiedStage> requireVerifiedStages(Claim original);

    /** Bind a live publisher to the original retained proposal once, before the first Native effect. */
    void begin(Claim original);

    /** Join every terminal receipt and atomically accept the stream offset and journal result. */
    void commit(Claim original);

    /** Consumes an independently enrolled Worker request once, before external publication. */
    void enterPublication(Claim original, org.pangrova.protocol.v2.LanceRealtimeEventPublishRequest request);

    /** Retains the actual independently joined Native result on the same original VERIFIED physical slot. */
    void recordTerminal(Claim original, org.pangrova.protocol.v2.LanceRealtimeEventPublishRequest request,
            TerminalReceipt terminal);

    record Claim(ExecutionAnchor owner, RealtimeCdcEventAllocation allocation,
            DistributedWriteCommitContext context) {
        public Claim {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(allocation);
            Objects.requireNonNull(context);
            if (!owner.executionId().equals(context.executionId())
                    || !allocation.acceptedBase().tenant().equals(context.tenantId())
                    || context.baseSnapshotId() != allocation.acceptedBase().version()
                    || context.cdcSource() == null || context.cdcSource().physicalSource().isEmpty()
                    || context.copyFile() != null) {
                throw new IllegalArgumentException("Realtime publication requires the original current event intent");
            }
        }
    }

    /** The real original owner and registered Worker whose Native response supplied this terminal observation. */
    record NativeObservation(String ownerId, String ownerIncarnation, long fencingToken, String workerId,
            String workerAdmissionDomain, String workerIncarnation, String nativeRequestSha256, long insertedRows) {
        public NativeObservation {
            requireText(ownerId, 128, "ownerId");
            requireText(ownerIncarnation, 64, "ownerIncarnation");
            requireText(workerId, 128, "workerId");
            requireUuid(workerAdmissionDomain);
            requireUuid(workerIncarnation);
            Sha256Digests.requireSha256(nativeRequestSha256, "nativeRequestSha256");
            if (fencingToken <= 0 || insertedRows < 0) {
                throw new IllegalArgumentException("Invalid original Native observation extent");
            }
        }

        /** Checks the original owner that actually obtained the Native terminal response. */
        public void requireOwner(ExecutionAnchor owner) {
            if (!owner.ownerId().equals(ownerId) || !owner.ownerIncarnation().equals(ownerIncarnation)
                    || owner.fencingToken() != fencingToken) {
                throw new IllegalArgumentException("Terminal event observation belongs to another owner");
            }
        }
    }

    /** Exact immutable original stage and official MemWAL version; no Arrow bytes or new ownership state. */
    record TerminalReceipt(String commitFingerprint, String taskId, String stageSha256, String fragmentSha256,
            String eventStoreIncarnation, String shardId, long baseVersion, long shardVersion,
            long writerEpoch, long matchedRows, NativeObservation observation) {
        private static final int MAX_TASK_ID_LENGTH = 255;
        private static final long MAX_FRAGMENT_ROWS = 10_000L;

        public TerminalReceipt {
            Sha256Digests.requireSha256(commitFingerprint, "commitFingerprint");
            Sha256Digests.requireSha256(stageSha256, "stageSha256");
            Sha256Digests.requireSha256(fragmentSha256, "fragmentSha256");
            requireText(taskId, MAX_TASK_ID_LENGTH, "taskId");
            requireText(eventStoreIncarnation, 1024, "eventStoreIncarnation");
            Objects.requireNonNull(observation, "observation");
            if (shardId == null || !shardId.matches("[0-9a-f]{32}") || baseVersion <= 0 || shardVersion <= 0
                    || writerEpoch <= 0 || matchedRows <= 0 || matchedRows > MAX_FRAGMENT_ROWS
                    || observation.insertedRows() > matchedRows) {
                throw new IllegalArgumentException("Invalid original event terminal receipt");
            }
        }

        /** Rechecks the exact immutable original typed stage, separately from the current publication owner. */
        public void requireStage(Claim claim, RealtimeEventStageReceipts.PublicationStage stage) {
            if (stage.empty() || !Sha256Digests.equalSha256(claim.context().commitFingerprint(), commitFingerprint)
                    || !claim.context().executionId().equals(stage.executionId()) || !stage.taskId().equals(taskId)
                    || !Sha256Digests.matchesSha256(stage.encoded(), stageSha256)
                    || !Sha256Digests.equalSha256(stage.original().contentSha256(), fragmentSha256)
                    || !stage.original().shardHex().equals(shardId) || stage.original().rows() != matchedRows
                    || claim.allocation().acceptedBase().version() != baseVersion
                    || !claim.allocation().eventStoreIncarnation().equals(eventStoreIncarnation)) {
                throw new IllegalArgumentException("Terminal event receipt differs from its exact original stage");
            }
        }
    }

    /** An original successful source task has either a typed empty result or exact immutable verified storage. */
    record VerifiedStage(RealtimeEventStageReceipts.PublicationStage stage, long originalObjectReadBytes,
            Optional<TerminalReceipt> terminal) {
        public VerifiedStage {
            Objects.requireNonNull(stage);
            Objects.requireNonNull(terminal);
            if (originalObjectReadBytes <= 0 || originalObjectReadBytes > 256L * 1024 * 1024
                    || (!stage.empty() && stage.revision().sizeBytes() > originalObjectReadBytes)
                    || (stage.empty() && terminal.isPresent())) {
                throw new IllegalArgumentException("Original event stage exceeds its retained object grant or role");
            }
        }
    }

    private static void requireText(String value, int maximum, String field) {
        if (value == null || value.isBlank() || value.length() > maximum) {
            throw new IllegalArgumentException("Invalid original event " + field);
        }
    }

    private static void requireUuid(String value) {
        if (value == null || !UUID.fromString(value).toString().equals(value)) {
            throw new IllegalArgumentException("Original event requires a canonical Worker identity");
        }
    }
}
