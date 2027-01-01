package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeMergeTarget;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.LanceRealtimeMergeObservation;
import org.pangrova.protocol.v2.LanceRealtimeMergePlan;
import org.pangrova.protocol.v2.LanceRealtimeMergePrepared;
import org.pangrova.protocol.v2.LanceRealtimeMergePut;
import org.pangrova.protocol.v2.LanceRealtimeMergeRequest;
import org.pangrova.protocol.v2.LanceRealtimeMergeResult;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.net.URI;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

/** Private first-generation maintenance under the existing accepted source, hold and publication owners. */
@Internal
public interface RealtimeMergeAuthority {
    /** Catalog owner of the durable publication, issued requests and receipts. */
    interface Provider {
        RealtimeMergeTarget realtimeMergeTarget(ConnectorSession session, RealtimeEventHistoryAuthority.Selection selection,
                RealtimeEventHistoryAuthority.FrozenStage frozen, NativeDatasetReadReceiptPort.ReadPlanningLimits limits);
        RealtimeMergeAuthority realtimeMergeAuthority();
    }

    /** Held, independently observed source and its explicitly authorized successor. */
    interface Publisher {
        RealtimeMergeTarget realtimeMergeTarget(ConnectorSession session, RealtimeEventHistoryAuthority.Selection selection,
                RealtimeEventHistoryAuthority.FrozenStage frozen, NativeDatasetReadReceiptPort.ReadPlanningLimits limits);
        SourceSnapshot mergeRetainedBase(ConnectorSession session, RealtimeEventHistoryAuthority.Selection original,
                RealtimeEventHistoryAuthority.FrozenStage frozen, RealtimeMergeTarget successor,
                RealtimeEventHistoryAuthority.HistoryReadTarget writer,
                RealtimeEventHistoryAuthority.HistoryReadGrant grant,
                NativeDatasetReadReceiptPort.ReadPlanningLimits limits);
    }

    record Generation(RealtimeEventHistoryAuthority.Selection selection, SourceSnapshot source,
            SourceTableState target, LanceRealtimeMergePlan plan, ByteString authorizationScope) {
        public Generation {
            var original = source.table();
            var stage = plan.getSelection().getStage();
            var catalog = stage.getAcceptedBase().getCatalog();
            var request = LanceRealtimeMergeRequest.newBuilder().setPlan(plan).setPrepare(true).build();
            NativeRealtimeMergeCodec.requireRequest(request);
            if (!original.key().equals(selection.key()) || !target.key().equals(original.key())
                    || !source.reference().tableId().equals(original.tableId())
                    || !SourceSnapshotCodec.encode(source.reference(), catalog).equals(stage.getAcceptedBase())
                    || !SourceSnapshotCodec.encode(selection.base(), catalog).equals(stage.getAcceptedBase())
                    || !HexFormat.of().formatHex(stage.getCommitFingerprint().toByteArray())
                            .equals(selection.commitFingerprint())
                    || authorizationScope.isEmpty() || authorizationScope.size() > 1024 * 1024) {
                throw new IllegalArgumentException("Realtime merge requires the same held source and committed stage");
            }
            requireSuccessor(original, target, stage.getRows());
        }

        private static void requireSuccessor(SourceTableState original, SourceTableState target, long rows) {
            if (original.version() != 2 || original.rows() != 0 || target.version() != 3
                    || !original.tableId().equals(target.tableId())
                    || !original.datasetUri().equals(target.datasetUri())
                    || original.generation() != target.generation() || target.rows() != rows
                    || target.revision() != Math.addExact(original.revision(), 1)
                    || !Arrays.equals(target.schemaSha256(), original.schemaSha256())
                    || Arrays.equals(target.payload(), original.payload())) {
                throw new IllegalArgumentException("Realtime merge requires its original schema and exact row count");
            }
        }

        public String fingerprint() { return plan.getIntent().getPublicationIntentId(); }

        public Command preparation() { return new Command(prepare()); }

        /** Check the complete frozen selection against the catalog-owned physical receipts. */
        public void requireInput(RealtimeEventHistoryAuthority.Stage stage, ExactReceipt transaction,
                ExactReceipt manifest) {
            var frozen = plan.getSelection();
            var catalog = frozen.getStage().getAcceptedBase().getCatalog();
            var base = source.reference();
            if (!NativeRealtimeHistoryReadCodec.stage(selection, stage, catalog).equals(frozen.getStage())
                    || !frozen.getMembersList().contains(NativeRealtimeHistoryReadCodec.member(base, transaction, true))
                    || !NativeRealtimeHistoryReadCodec.manifest(base, manifest).equals(frozen.getManifest())) {
                throw new IllegalStateException("Realtime merge differs from its original sealed input");
            }
        }

        public SourcePublicationReservation reservation() {
            return new SourcePublicationReservation(source.table(), plan.getExecutionId(), fingerprint(),
                    "_pangrova/prepared/" + fingerprint() + ".manifest", Optional.of(source.reference()),
                    source.reference().exactRevisionScopeSha256(), SourcePublicationReservation.WINNER_CHECKSUM_V3);
        }

        public LanceRealtimeMergeRequest prepare() {
            return LanceRealtimeMergeRequest.newBuilder().setPlan(plan).setPrepare(true).build();
        }
    }

    /** Canonical request and its durable ownership fields. The catalog stores the unmodified command bytes. */
    record Command(LanceRealtimeMergeRequest request) {
        public Command {
            NativeRealtimeMergeCodec.requireRequest(request);
        }

        /** Decode the original issued bytes and reject ambiguous protobuf encodings. */
        public static Command retained(byte[] bytes) {
            try {
                var command = new Command(LanceRealtimeMergeRequest.parseFrom(bytes));
                if (!Arrays.equals(bytes, command.bytes())) {
                    throw new IllegalStateException("Noncanonical original realtime merge command");
                }
                return command;
            } catch (InvalidProtocolBufferException failure) {
                throw new IllegalStateException("Malformed original realtime merge command", failure);
            }
        }

        public void requireGeneration(Generation generation) {
            if (!generation.plan().equals(request.getPlan())) {
                throw new IllegalArgumentException("Realtime command differs from its original generation");
            }
        }

        public AcceptedSourceSnapshot source() { return NativeRealtimeMergeCodec.requireRequest(request).source(); }
        public String executionId() { return request.getPlan().getExecutionId(); }
        public String principal() { return request.getPlan().getSecurity().getPrincipal(); }
        public String fingerprint() { return request.getPlan().getIntent().getPublicationIntentId(); }
        public UUID transactionId() { return UUID.fromString(request.getPlan().getIntent().getTransactionUuid()); }
        public byte[] planDigest() { return NativeRealtimeMergeCodec.digest(request.getPlan()).toByteArray(); }
        public String stageDigest() {
            return HexFormat.of().formatHex(request.getPlan().getSelection().getStage().getStageSha256().toByteArray());
        }

        /** Bind the command to the current execution lease and its original deadline. */
        public void requireLease(String execution, String ownerId, String incarnation, long token, long expiresAt) {
            var owner = request.getPlan().getExecutionOwner();
            long deadline = request.getPlan().getDeadlineEpochMs();
            if (!executionId().equals(execution) || owner.getFencingToken() != token
                    || !owner.getOwnerId().equals(ownerId) || !owner.getOwnerIncarnation().equals(incarnation)
                    || deadline <= System.currentTimeMillis() || deadline > expiresAt) {
                throw new IllegalStateException("Realtime merge requires its original live control owner");
            }
        }

        /** Return the stable database phase for one original invocation. */
        public int phase() {
            return switch (request.getOperationCase()) {
                case PREPARE -> 1;
                case PUT -> 2;
                case OBSERVE -> 3;
                case RETIRE_PREPARATION_SHA256 -> 4;
                default -> throw new IllegalArgumentException("Unknown original realtime merge operation");
            };
        }

        public boolean preparing() { return request.getPrepare(); }
        public boolean writing() { return request.hasPut(); }
        public boolean observing() { return request.hasObserve(); }
        public byte[] bytes() { return request.toByteArray(); }
        public byte[] digest() { return NativeRealtimeMergeCodec.digest(request).toByteArray(); }
        public String workerId() {
            return observing() ? request.getObserve().getObserverWorkerId() : request.getPlan().getTargetWorkerId();
        }

        public byte[] workerDigest() {
            var worker = observing() ? request.getObserve().getObserverWorker() : request.getPlan().getTargetWorker();
            return NativeRealtimeMergeCodec.digest(worker).toByteArray();
        }

        /** Bind a reopened generation to the versions independently inspected before adoption. */
        public void requireObserved(ExactReceipt manifest, ExactReceipt transaction, ExactReceipt data) {
            var root = source().datasetUri();
            var observed = request.getObserve();
            if (!observing()
                    || !observed.getManifest().equals(NativeDatasetReadReceiptCodec.encodeObject(root, manifest))
                    || !observed.getTransaction().equals(NativeDatasetReadReceiptCodec.encodeObject(root, transaction))
                    || !observed.getData().equals(NativeDatasetReadReceiptCodec.encodeObject(root, data))) {
                throw new IllegalArgumentException("Merged base differs from the independently observed versions");
            }
        }

        /** Rebuild the expected observation using the exact catalog receipts and the issued peer. */
        public Command observation(Prepared prepared, ExactReceipt manifest, ExactReceipt transaction,
                ExactReceipt data) {
            if (!observing() || workerId().isBlank()) {
                throw new IllegalArgumentException("Realtime merge requires the distinct original observer");
            }
            return new Command(prepared.observe(manifest, transaction, data, workerId(),
                    request.getObserve().getObserverWorker()));
        }

        /** Require a canonical original reply matching this exact request and operation. */
        public Reply retainedReply(byte[] bytes) {
            try {
                var reply = new Reply(this, LanceRealtimeMergeResult.parseFrom(bytes));
                if (!Arrays.equals(bytes, reply.bytes())) {
                    throw new IllegalStateException("Noncanonical original realtime merge response");
                }
                return reply;
            } catch (InvalidProtocolBufferException error) {
                throw new IllegalStateException("Invalid retained original realtime merge response", error);
            }
        }
    }

    /** A validated response is inseparable from its exact original command. */
    record Reply(Command command, LanceRealtimeMergeResult result) {
        public Reply {
            NativeRealtimeMergeCodec.requireResult(command.request(), result);
        }

        public byte[] bytes() { return result.toByteArray(); }
        public byte[] digest() { return NativeRealtimeMergeCodec.digest(result).toByteArray(); }
        public ExactObjectRevision acknowledgedRevision() {
            if (!command.writing()) throw new IllegalStateException("Realtime merge has no DATA acknowledgement");
            return ObjectRevisionCodec.decode(result.getAcknowledged().getRevision());
        }

        public Prepared prepared(Generation generation) { return new Prepared(generation, result); }
    }

    /** A lost dispatch never grants a second provider create. Only an exact retained response may be replayed. */
    record Issued(SourcePrepareInvocation invocation, Optional<Reply> reply) {
        public Optional<LanceRealtimeMergeResult> joined() { return reply.map(Reply::result); }
    }

    record Prepared(Generation generation, LanceRealtimeMergeResult result) {
        public Prepared {
            NativeRealtimeMergeCodec.requireResult(generation.prepare(), result);
        }

        public Command writeCommand() { return new Command(put()); }
        public Command retirement() { return new Command(retire()); }
        public boolean sameResult(Prepared other) { return result.equals(other.result); }

        public LanceRealtimeMergePrepared sealed() { return result.getPrepared(); }

        public SourceMutationOutput.Frozen frozen(SourceMutationOutputKind kind) {
            return SourceMutationOutput.frozen(generation.reservation(), sealed().getCandidate(),
                    sealed().getTransactionBytes(), kind);
        }

        /** Exact DATA intent derived from the sealed candidate and its original storage scope. */
        public SourceMutationOutput data() {
            var member = sealed().getData();
            var base = generation.source().reference();
            String key = URI.create(base.datasetUri() + "/" + member.getRelativePath()).getRawPath().substring(1);
            var target = new ExactObjectRevision.Target(StorageType.S3, base.exactRevisionScopeSha256(), key,
                    member.getSizeBytes());
            return new SourceMutationOutput(generation.fingerprint(), SourceMutationOutputKind.DATA, base.datasetUri(),
                    member.getRelativePath(), target, HexFormat.of().formatHex(member.getSha256().toByteArray()));
        }

        public LanceRealtimeMergeRequest put() {
            return generation.prepare().toBuilder().setPut(LanceRealtimeMergePut.newBuilder()
                    .setData(sealed().getData()).setPreparationSha256(NativeRealtimeMergeCodec.digest(sealed()))
                    .setReservationId(generation.fingerprint())).build();
        }

        /** Bind the three exact retained objects to a distinct observer for an SDK reopen. */
        public LanceRealtimeMergeRequest observe(ExactReceipt manifest, ExactReceipt transaction, ExactReceipt data,
                String worker, WorkerExecutionIdentity identity) {
            String root = generation.source().table().datasetUri();
            var observation = LanceRealtimeMergeObservation.newBuilder().setObserverWorkerId(worker)
                    .setObserverWorker(identity).setPreparationSha256(NativeRealtimeMergeCodec.digest(sealed()))
                    .setManifest(NativeDatasetReadReceiptCodec.encodeObject(root, manifest))
                    .setTransaction(NativeDatasetReadReceiptCodec.encodeObject(root, transaction))
                    .setData(NativeDatasetReadReceiptCodec.encodeObject(root, data));
            var request = generation.prepare().toBuilder().setObserve(observation).build();
            NativeRealtimeMergeCodec.requireRequest(request);
            return request;
        }

        public LanceRealtimeMergeRequest retire() {
            return generation.prepare().toBuilder()
                    .setRetirePreparationSha256(NativeRealtimeMergeCodec.digest(sealed())).build();
        }
    }

    default Issued issueMerge(Generation generation, LanceRealtimeMergeRequest request, String endpoint) {
        return issueCommand(generation, new Command(request), endpoint);
    }

    default void joinMerge(Generation generation, LanceRealtimeMergeRequest request, LanceRealtimeMergeResult result) {
        joinCommand(generation, new Reply(new Command(request), result));
    }

    default void requireMergeProof(LanceRealtimeMergeRequest request) {
        requireCommandProof(new Command(request));
    }

    Issued issueCommand(Generation generation, Command command, String endpoint);
    void joinCommand(Generation generation, Reply reply);
    /** Disarm only the process-local callback. An unjoined command remains entered in Meta. */
    void closeDispatch(Issued issued);
    void requireCommandProof(Command command);
    SourceSnapshot adoptMerge(Generation generation);

    /** Metadata transfers use the original bounded owner. The DATA body stays on its enrolled Worker. */
    SourceMutationOutput.Transfer mergeMetadata(Prepared prepared);
}
