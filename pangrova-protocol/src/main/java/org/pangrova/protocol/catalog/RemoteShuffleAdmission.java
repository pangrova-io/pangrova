package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Rel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.substrait.TemporalResourceAdmission;
import org.pangrova.protocol.v2.BatchSerde;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExchangeInputBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.ShufflePersistenceMode;
import org.pangrova.protocol.v2.ShuffleServiceAddress;
import org.pangrova.protocol.v2.ShuffleServiceEndpoint;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Set;

/** A managed read partition, with every network endpoint and capability inside the signed canonical request. */
@Internal
public final class RemoteShuffleAdmission {
    private static final ByteString MARKER = SubmitTaskRequest.REMOTE_SHUFFLE_PREFIX;
    private static final int COORDINATES = 2 * Integer.BYTES;
    private static final int DIGEST = 32;
    private static final int KIND = MARKER.size() + COORDINATES + DIGEST + Short.BYTES;
    private static final byte NATIVE_CONSUMER = 5;
    private static final int MAX_SOURCES = 16;

    private RemoteShuffleAdmission() {}

    /** Includes malformed or partially detached bindings. They cannot fall through to a local approval. */
    public static boolean remote(TaskRequest task) {
        var options = task.getExecutionOptions().getShuffle();
        return options.hasExecutionBinding()
                || options.getPersistenceMode() == ShufflePersistenceMode.SHUFFLE_PERSISTENCE_MODE_MEMORY_AND_REMOTE
                || task.getExchangeInputsList().stream().anyMatch(ExchangeInputBinding::hasExternal);
    }

    /** One durable slot per physical partition. Changing Worker, attempt or plan cannot create a second slot. */
    public static ByteString window(TaskRequest task) {
        if (!remote(task)) throw denied();
        return ByteString.copyFromUtf8("remote-shuffle/v1/").concat(coordinates(task));
    }

    private static ByteString coordinates(TaskRequest task) {
        var attempt = task.getAttempt();
        if (attempt.getStageId() < 0 || attempt.getPartitionId() < 0) throw denied();
        return ByteString.copyFrom(ByteBuffer.allocate(COORDINATES)
                .putInt(attempt.getStageId()).putInt(attempt.getPartitionId()).array());
    }

    /** The downstream stages retain the protected source selected for the original producer. */
    public static ByteString selection(TaskRequest task, DataSplit admitted, ByteString caller, int workerPort) {
        if (caller.size() != DIGEST || workerPort <= 0 || workerPort > 65535) throw denied();
        if (task.getSplitsCount() > 0 && !task.getSplits(0).equals(admitted)) throw denied();
        return prefix(task, false, 1).concat(caller)
                .concat(ByteString.copyFrom(ByteBuffer.allocate(Short.BYTES + 1).putShort((short) workerPort)
                        .put(inputKind(task)).array()))
                .concat(task.getSubstraitPlanChecksum().getDigest()).concat(snapshot(admitted));
    }

    /** The signed task kind separates native membership from the single-file metadata roster. */
    public static boolean nativeInput(ByteString approval) {
        return approval.startsWith(MARKER) && approval.size() > KIND
                && (approval.byteAt(KIND) == 2 || approval.byteAt(KIND) == 3 || approval.byteAt(KIND) == NATIVE_CONSUMER);
    }

    /** Exchange-only stages have one signed set of upstream snapshots and no local partition. */
    public static ByteString nativeConsumerSelection(TaskRequest task, int count, ByteString caller, int port) {
        if (count < 2 || count > MAX_SOURCES || caller.size() != DIGEST || port < 1 || port > 65535
                || inputKind(task) != 1) throw denied();
        return prefix(task, true, count).concat(caller)
                .concat(ByteString.copyFrom(ByteBuffer.allocate(Short.BYTES + 1).putShort((short) port)
                        .put(NATIVE_CONSUMER).array()))
                .concat(task.getSubstraitPlanChecksum().getDigest()).concat(ByteString.copyFrom(new byte[]{(byte) count}));
    }

    /** Decode all source commitments. The Worker separately checks the Meta reply for the same seal and approval. */
    public static RemoteShuffleSources nativeSources(ByteString approval) {
        if (!nativeInput(approval) || approval.size() > SubmitTaskRequest.MAX_READ_APPROVAL_BYTES) throw denied();
        var data = approval.asReadOnlyByteBuffer();
        if (data.remaining() < KIND + 1 + DIGEST) throw denied();
        data.position(KIND + 1 + DIGEST);
        return RemoteShuffleSources.decode(data, approval.byteAt(KIND) == NATIVE_CONSUMER, MAX_SOURCES);
    }

    public static ByteString nativeSelection(TaskRequest task, DataSplit original, ByteString caller, int port) {
        if (caller.size() != DIGEST || port <= 0 || port > 65535) throw denied();
        return prefix(task, true, 1).concat(caller)
                .concat(ByteString.copyFrom(ByteBuffer.allocate(Short.BYTES + 1).putShort((short) port)
                        .put((byte) (2 + inputKind(task))).array()))
                .concat(task.getSubstraitPlanChecksum().getDigest())
                .concat(nativePartition(task, original));
    }

    static ByteString nativePartition(TaskRequest task, DataSplit original) {
        long snapshot = original.getFileDetail().getIceberg().getSnapshotId();
        if (snapshot < 1 || task.getSplitsCount() > 512) throw denied();
        var digest = Sha256Digests.sha256();
        digest.update(ByteString.copyFromUtf8("PANGROVA-SHUFFLE-ICEBERG-PARTITION-V1\0").asReadOnlyByteBuffer());
        var members = new java.util.HashSet<String>();
        var ids = new java.util.HashSet<String>();
        var scope = org.pangrova.protocol.source.ExactSourceReadContract.require(original).scopeSha256();
        for (var split : task.getSplitsList()) {
            var revision = org.pangrova.protocol.source.ExactSourceReadContract.require(split);
            if (!split.getSourceId().equals(original.getSourceId()) || !ids.add(split.getSplitId())
                    || !revision.scopeSha256().equals(scope) || split.getFileDetail().getIndexEvalHintsCount() > 0
                    || split.getFileDetail().getReadUnitCase().getNumber() != 0 || split.getFileDetail().hasSplitConstraint()
                    || !split.getIcebergExactTableRoot().equals(original.getIcebergExactTableRoot())
                    || !split.getCatalog().equals(original.getCatalog()) || split.hasExternalIcebergRead()
                    || split.getFileDetail().getIceberg().getSnapshotId() != snapshot
                    || split.getFileDetail().getIceberg().getDeleteFilesCount() != 0
                    || split.getFileDetail().getFileFormat() != org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_PARQUET
                    || split.getStartOffset() != 0 || split.getLength() != revision.sizeBytes() || !members.add(split.getOpaqueLocation())) throw denied();
            var bytes = split.toByteArray();
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        return ByteString.copyFrom(ByteBuffer.allocate(DIGEST + Long.BYTES)
                .put(digest.digest()).putLong(snapshot).array());
    }

    /** Verify that the final dispatch still targets the exact private listener selected at issuance. */
    public static boolean targets(ByteString approval, int workerPort) {
        int offset = MARKER.size() + COORDINATES + DIGEST;
        return workerPort > 0 && approval.startsWith(MARKER) && approval.size() > offset + Short.BYTES
                && Short.toUnsignedInt(approval.asReadOnlyByteBuffer().getShort(offset)) == workerPort;
    }

    /** Verify the actual mTLS leaf before presenting the signed selection to MetaServer. */
    public static boolean transportMatches(ByteString approval, java.security.cert.X509Certificate caller) {
        int start = MARKER.size() + COORDINATES;
        if (caller == null || !approval.startsWith(MARKER) || approval.size() <= start + DIGEST + Short.BYTES) {
            return false;
        }
        try {
            caller.checkValidity();
            return approval.substring(start, start + DIGEST)
                    .equals(ByteString.copyFrom(Sha256Digests.sha256().digest(caller.getEncoded())));
        } catch (java.security.cert.CertificateException invalid) {
            return false;
        }
    }

    private static ByteString snapshot(DataSplit split) {
        return ByteString.copyFrom(ByteBuffer.allocate(DIGEST + Long.BYTES)
                .put(IcebergReadTaskContract.revision(split))
                .putLong(split.getFileDetail().getIceberg().getSnapshotId()).array());
    }

    /** Independent Worker validation precedes the live MetaServer check of signature, membership and source. */
    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        boolean nativeInput = nativeInput(approval);
        var signed = nativeInput ? nativeSources(approval) : null;
        var prefix = prefix(task, nativeInput, signed == null ? 1 : signed.inputs().size());
        int offset = prefix.size() + DIGEST + Short.BYTES;
        if (approval.size() > SubmitTaskRequest.MAX_READ_APPROVAL_BYTES
                || approval.size() <= offset + 1 + 2 * DIGEST + Long.BYTES || !approval.startsWith(prefix)) throw denied();
        if (approval.byteAt(offset) == NATIVE_CONSUMER) {
            if (inputKind(task) != 1) throw denied();
        } else if (approval.byteAt(offset) != inputKind(task) + (nativeInput ? 2 : 0)) throw denied();
        if (signed != null) signed.require(task);
        var source = approval.substring(offset + 1);
        var plan = task.getSubstraitPlanChecksum().getDigest();
        if (!source.startsWith(plan)
                || task.getSplitsCount() > 0 && !source.startsWith(plan.concat(nativeInput
                        ? nativePartition(task, task.getSplits(0)) : snapshot(task.getSplits(0))))) {
            throw denied();
        }
        return CanonicalTaskAdmissionSeals.create(task);
    }

    private static byte inputKind(TaskRequest task) {
        if (task.getExchangeInputsCount() > 0 && task.getSplitsCount() == 0) return 1;
        if (task.getExchangeInputsCount() == 0) return 0; // A nonzero producer partition may be empty.
        throw denied();
    }

    private static ByteString prefix(TaskRequest task, boolean nativeInput, int sourceCount) {
        var attempt = task.getAttempt();
        var options = task.getExecutionOptions();
        if (!remote(task) || task.getTaskKind() != TaskKind.TASK_KIND_READ
                || !attempt.hasExecutionOwner() || !attempt.hasWorkerExecutionIdentity()
                || task.getOperatorBindingsCount() != 0 || task.getSplitsCount() > (nativeInput ? 512 : 1)
                || task.getSplitsCount() != 0 && task.getExchangeInputsCount() != 0
                || options.hasWrite() || options.hasShuffle() == options.getDirectResultOutput()
                || !task.getResourceGrant().getGrantId().equals(attempt.getTaskId() + ":grant")
                || !task.getSecurity().getPolicyContextHash().matches("[a-f0-9]{64}")
                || !task.getSecurity().getPolicyContextHash().equals(
                        options.getSessionPropertiesMap().get("pangrova.policy_context_hash"))) throw denied();
        if (!org.pangrova.protocol.checksum.ProtocolChecksums.sha256(task.getSubstraitPlan())
                .equals(task.getSubstraitPlanChecksum())) throw denied();
        var plan = ManagedReadPlan.parse(task.getSubstraitPlan());
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) throw denied();
        var root = plan.getRelations(0).getRoot().getInput();
        if (options.hasShuffle() != root.hasExchange()) throw denied();
        if (root.hasExchange()) producer(task, root);
        sources(task, root, nativeInput, sourceCount);
        return MARKER.concat(coordinates(task));
    }

    private static void producer(TaskRequest task, Rel root) {
        var shuffle = task.getExecutionOptions().getShuffle();
        var binding = shuffle.getExecutionBinding();
        var exchange = root.getExchange();
        if (shuffle.getPartitionCount() <= 0 || exchange.getPartitionCount() != shuffle.getPartitionCount()
                || !shuffle.hasExecutionBinding() || !binding.hasCommitAddress()
                || binding.getWriteCapability().getToken().isEmpty()
                || binding.getWriteCapability().getExpiresAtEpochMs() <= System.currentTimeMillis()
                || !binding.getExecutionOwner().equals(task.getAttempt().getExecutionOwner())
                || binding.getPlanEpoch() != task.getAttempt().getPlanEpoch()) throw denied();
        if (exchange.hasScatterByFields()) {
            var fields = exchange.getScatterByFields().getFieldsList();
            if (fields.isEmpty() || fields.size() != shuffle.getPartitionKeyIndicesCount()) throw denied();
            for (int index = 0; index < fields.size(); index++) {
                var field = fields.get(index);
                var reference = field.getDirectReference();
                if (!field.hasRootReference() || !reference.hasStructField() || reference.getStructField().hasChild()
                        || reference.getStructField().getField() != shuffle.getPartitionKeyIndices(index)) {
                    throw denied();
                }
            }
        } else if (!exchange.hasRoundRobin() || shuffle.getPartitionKeyIndicesCount() != 0
                || exchange.getRoundRobin().getExact() && shuffle.getPartitionCount() != 1) throw denied();
        routes(binding.getCommitAddress(), binding.getEndpointsList(), shuffle.getPartitionCount());
    }

    private static void routes(ShuffleServiceAddress control, List<ShuffleServiceEndpoint> endpoints, int count) {
        if (control.getHost().isBlank() || control.getTlsIdentity().isBlank()
                || control.getPort() <= 0 || control.getPort() > 65535) throw denied();
        int cursor = 0;
        for (var endpoint : endpoints) {
            if (endpoint.getHost().isBlank() || endpoint.getTlsIdentity().isBlank()
                    || endpoint.getPort() <= 0 || endpoint.getPort() > 65535
                    || endpoint.getPartitionStart() != cursor || endpoint.getPartitionEnd() <= cursor
                    || endpoint.getPartitionEnd() > count) throw denied();
            cursor = endpoint.getPartitionEnd();
        }
        if (cursor != count) throw denied();
    }

    /** The same physical exchange inputs verified at Worker admission, including intermediate stages. */
    public static Set<Integer> upstreamStages(TaskRequest task) {
        var plan = ManagedReadPlan.parse(task.getSubstraitPlan());
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) throw denied();
        // No grant is issued here. The signing and Worker boundaries supply the actual source count.
        return sources(task, plan.getRelations(0).getRoot().getInput(), true, -1);
    }

    private static Set<Integer> sources(TaskRequest task, Rel root, boolean nativeInput, int sourceCount) {
        var upstream = new java.util.HashSet<Integer>();
        var inputs = new HashMap<String, ExchangeInputBinding>();
        for (var input : task.getExchangeInputsList()) {
            var source = input.getExternal();
            if (!input.hasExternal() || !CanonicalTaskRequests.validExternalInput(source)
                    || inputs.putIfAbsent(input.getExchangeId(), input) != null
                    || !source.getExecutionOwner().equals(task.getAttempt().getExecutionOwner())
                    || source.getDeadlineEpochMs() != task.getDeadlineEpochMs()) throw denied();
            routes(source.getCommitAddress(), source.getEndpointsList(), source.getPartitionCount());
        }
        // A nonempty selection always starts on partition zero. Only a native roster can span partitions.
        boolean leaf = inputs.isEmpty();
        if (leaf && (task.getAttempt().getPartitionId() == 0 && task.getSplitsCount() == 0
                || !nativeInput && task.getAttempt().getPartitionId() != 0 && task.getSplitsCount() != 0)) throw denied();
        int scans = 0;
        boolean temporal = false;
        boolean halo = false;
        for (var rel : SubstraitRelationLayout.relations(root)) {
            if (rel.hasRead()) {
                if (!leaf || ++scans != 1) throw denied();
                var names = rel.getRead().getNamedTable().getNamesList();
                String source = task.getSplitsCount() > 0 ? task.getSplits(0).getSourceId() : String.join(".", names);
                ManagedReadPlan.requireNamedTable(rel.getRead(), source);
            } else if (rel.hasExtensionLeaf()) {
                var detail = detail(rel);
                var input = inputs.remove(detail.getExchangeId());
                if (input == null || !detail.getPlanNodeId().equals(input.getPlanNodeId())
                        || detail.getPartitionCount() != input.getExternal().getPartitionCount()
                        || detail.getDownstreamStageId() != task.getAttempt().getStageId()
                        || detail.getUpstreamStageId() < 0 || detail.getUpstreamStageId() == detail.getDownstreamStageId()
                        || detail.getBatchSerde() != BatchSerde.BATCH_SERDE_ARROW_BATCH
                        || !detail.getRequireComplete()) throw denied();
                upstream.add(detail.getUpstreamStageId());
            } else if (rel.hasExtensionSingle()) {
                if (halo || !leaf || !nativeInput || !root.hasExchange()) throw denied();
                RemoteTemporalHalo.require(root, rel);
                halo = true;
            } else if (rel.hasExtensionMulti()) {
                if (temporal || !nativeInput || sourceCount != -1 && sourceCount != 2
                        || task.getExchangeInputsCount() != 2 || !root.hasExchange()) throw denied();
                requireTemporalMatch(task, rel);
                temporal = true;
            } else if (!(rel.hasAggregate() || rel.hasProject() || rel.hasFilter() || rel.hasSort()
                    || rel.hasFetch() || rel.hasJoin() || rel == root && rel.hasExchange())) {
                throw denied();
            }
        }
        if (!inputs.isEmpty() || scans != (leaf ? 1 : 0) || temporal && upstream.size() != 2) throw denied();
        return Set.copyOf(upstream);
    }

    /** Only the planner's resource-bounded, two-exchange ASOF operator may enter this path. */
    private static void requireTemporalMatch(TaskRequest task, Rel relation) {
        var multi = relation.getExtensionMulti();
        if (multi.getInputsCount() != 2 || !multi.getInputsList().stream().allMatch(Rel::hasExtensionLeaf)) {
            throw denied();
        }
        try {
            var envelope = multi.getDetail().unpack(RelationDetailEnvelope.class);
            if (envelope.getSchemaVersion() != 2 || !envelope.hasTemporalMatch()) throw denied();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Invalid temporal exchange match", malformed);
        }
        // TemporalMatchContract checks key, time and tie-break ordinals against both input schemas.
        SubstraitRelationLayout.describe(relation);
        TemporalResourceAdmission.requireTask(task);
    }

    private static org.pangrova.protocol.v2.ExchangeInputDetail detail(Rel relation) {
        try {
            var envelope = relation.getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class);
            if (envelope.getSchemaVersion() != 1 || !envelope.hasExchangeInput()) throw denied();
            return envelope.getExchangeInput();
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Invalid exchange input", failure);
        }
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one original, fully bound remote Shuffle partition");
    }
}
