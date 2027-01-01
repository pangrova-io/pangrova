package org.pangrova.coordinator.feature;

import org.pangrova.coordinator.feature.enums.DatasetBlobStorage;

import org.pangrova.common.client.dataset.DatasetPhysicalRead;
import org.pangrova.coordinator.feature.enums.MaterializedReadAdmission;

import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadLease;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.StagePartitionDispatcher;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.deadline.StageTaskDeadline;
import org.pangrova.execution.api.enums.TaskPurpose;
import org.pangrova.execution.api.stage.TaskStage;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal.CdcEventProgress;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.lifecycle.QueryOperation;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.pangrova.query.lifecycle.QueryDispatchOutcome;
import org.pangrova.query.lifecycle.QueryExecutionPort;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.runtime.QueryManager.RetainedHistoryAction;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.scheduler.placement.WorkerCapabilityMatcher;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.BiConsumer;
import java.util.function.BiPredicate;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.BiFunction;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.Predicate;

/** Training range admission borrows the normal query owner and exact Worker issuance/drain path. */
@Internal
public final class TrainingDatasetReadService {
    private final TrainingDatasetStatementService statements;
    private final ReadSubmitter submitRead;
    private final AuthenticatedFlightSubmitter authenticatedFlight;
    private final AuthenticatedFlightSubmitter authenticatedSnapshot;
    @FunctionalInterface private interface AuthenticatedFlightSubmitter {
        CompletionStage<QuerySubmissionResult> submit(String read,QuerySession session,QueryAcceptanceRequest request,
                org.pangrova.security.api.authentication.ForegroundAuthenticationProof proof,QueryExecutionPort.AdmittedRead callback);
    }
    public record FlightAcceptance(QueryAcceptanceRequest request,org.pangrova.security.api.authentication.ForegroundAuthenticationProof proof) {}
    public boolean requiresOriginalFlightAcceptance(){return originalDatasetBlob!=null;}
    private final MetadataSubmitter submitMetadataWrite;
    private final HistorySubmitter submitHistory;
    private final Consumer<String> cancelRead;
    private final SnapshotDispatcher dispatchSnapshot;
    private final Function<CatalogDescriptor, Optional<NativeDatasetReadReceiptPort>> nativeReadReceipts;
    private final Function<CatalogDescriptor, Optional<RealtimeEventHistoryAuthority.ReadPlanner>> retainedHistory;
    private final java.util.function.Predicate<String> queryRetired;
    private final Function<String, QueryOperation> enterReadOperation;
    private final BiFunction<String, String, CoordinatorTaskTracker.IssuedTask> enteredHistoryReadTarget;
    private final BiFunction<String, String, CoordinatorTaskTracker.IssuedTask> enteredRetainedReadTarget;
    private final BiPredicate<SubmitTaskRequest, WorkerInfo> retainsDirectReadResult;
    private final Predicate<String> finishedRead;
    private final BiConsumer<SubmitTaskRequest, WorkerInfo> releaseDirectReadResult;
    private final Supplier<WorkerSelector> workerPlacement;
    private final Supplier<TaskDispatcher> taskDispatch;
    private final DispatchCanceller dispatchCanceller;
    private final Consumer<List<TaskStateEvent>> journal;
    private final Duration timeout;
    private final Clock clock;
    private final Optional<HistoryReadRole> historyRole;
    private final Optional<BlobFlightRole> blobFlightRole;
    private final Optional<BlobFlightRole> ossBlobFlightRole;
    private final Optional<OssBlobRestRole> ossBlobRestRole;
    private final HistoryReceipts originalHistoryReceipts;
    /** Typed concrete Dataset ownership, distinct from a primary SQL read or writer. */
    public interface OriginalDatasetBlob {
        void bindFlight(QueryStateMachine state,org.pangrova.connector.api.session.ConnectorSession session,
                org.pangrova.metadata.api.catalog.CatalogDescriptor descriptor,org.pangrova.connector.api.metadata.table.QualifiedTableName table,
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot original,ReadRequest lease,
                org.pangrova.protocol.v2.RetainedBlobReadDetail detail,
                org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker worker,String releaseSha256);
        org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.OriginalExtentReader open(
                QueryStateMachine state,org.pangrova.connector.api.session.ConnectorSession session,
                org.pangrova.metadata.api.catalog.CatalogDescriptor descriptor,
                org.pangrova.connector.api.metadata.table.QualifiedTableName table,
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot original,ReadRequest lease,
                String field,java.util.OptionalInt fieldId,org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker worker,boolean preparing);
    }
    private volatile OriginalDatasetBlob originalDatasetBlob;
    public synchronized void bindOriginalDatasetBlob(OriginalDatasetBlob authority){
        if(originalDatasetBlob!=null)throw new IllegalStateException("Dataset Blob reader already installed");
        originalDatasetBlob=Objects.requireNonNull(authority);
    }

    private final ConcurrentSkipListMap<String, PendingRead> localReads = new ConcurrentSkipListMap<>();
    private final TrainingDatasetReadReconciler readReconciler = new TrainingDatasetReadReconciler();

    /** Narrow admission operation; the normal query owner retains all lifecycle state. */
    @FunctionalInterface
    private interface ReadSubmitter {
        CompletionStage<QuerySubmissionResult> submit(String readId, String label, QuerySession session,
                QueryExecutionPort.AdmittedRead read);
    }

    @FunctionalInterface
    private interface HistorySubmitter {
        CompletionStage<QuerySubmissionResult> submit(RetainedHistoryAction action, QuerySession session,
                QueryAcceptanceRequest acceptance, ForegroundAuthenticationProof proof,
                QueryExecutionPort.AdmittedOperation operation);
    }

    @FunctionalInterface
    private interface MetadataSubmitter {
        CompletionStage<QuerySubmissionResult> submit(String queryId, String label, QuerySession session,
                QueryExecutionPort.AdmittedOperation operation);
    }

    @FunctionalInterface
    private interface SnapshotDispatcher {
        CompletionStage<QueryDispatchOutcome> dispatch(QueryStateMachine state, String sql, QuerySession session);
    }

    @FunctionalInterface
    private interface RetainedReadDispatch {
        CompletionStage<QueryDispatchOutcome> dispatch(QueryStateMachine state,
                TrainingDatasetStatementService.SnapshotRead read, ReadRequest request);
    }

    private static final class PendingRead {
        private final ReadRequest request;
        private boolean drained;
        private volatile DirectReadResult directResult;
        private volatile RetainedBlobFlightRead retainedBlobFlight;

        PendingRead(ReadRequest request) { this.request = request; }
    }

    record DirectReadResult(SubmitTaskRequest task, WorkerInfo worker, ResultEndpoint endpoint) {
        static DirectReadResult require(SubmitTaskRequest task, WorkerInfo worker, DispatchResult ack) {
            if (!task.taskRequest().getAttempt().getTaskId().equals(ack.taskId())
                    || !worker.workerId().equals(ack.workerId())
                    || ack.resultEndpoint() == null || ack.shuffleEndpoint() != null) {
                throw new IllegalStateException("Dataset did not receive its original Flight acknowledgement");
            }
            return new DirectReadResult(task, worker, ack.resultEndpoint());
        }

        QueryDispatchOutcome admit(QueryStateMachine state, BooleanSupplier held, BooleanSupplier activate) {
            requireUnreleased(held);
            requireDirectResultState(state.status());
            if (!activate.getAsBoolean()) {
                throw new IllegalStateException("Dataset result lost its original prepared lease");
            }
            settleDirectResultState(state);
            requireUnreleased(held);
            return QueryDispatchOutcome.stream(endpoint);
        }

        void releaseIfClosed(ReadLease observed, ReadRequest original, Predicate<String> finished,
                BiConsumer<SubmitTaskRequest, WorkerInfo> release) {
            if (observed.state() == TrainingDatasetReadState.CLOSING && observed.request().equals(original)
                    && matchesOriginalRead(original) && finished.test(original.readId())) {
                release.accept(task, worker);
            }
        }

        private boolean matchesOriginalRead(ReadRequest read) {
            var issued = task.taskRequest();
            var attempt = issued.getAttempt();
            var owner = attempt.getExecutionOwner();
            return read.readId().equals(attempt.getQueryOrJobId())
                    && read.ownerId().equals(owner.getOwnerId())
                    && read.ownerIncarnation().equals(owner.getOwnerIncarnation())
                    && read.ownerFence() == owner.getFencingToken()
                    && read.key().id().tenantId().equals(issued.getSecurity().getTenantId())
                    && read.principal().equals(issued.getSecurity().getPrincipal())
                    && issued.getDeadlineEpochMs() <= read.expiresAt().toEpochMilli()
                    && (read.strategy() == TrainingDatasetReadStrategy.SNAPSHOT
                            || read.workerId().equals(worker.workerId())
                                && read.workerIncarnation().equals(worker.workerExecutionIdentity().incarnationId()));
        }

        private static void requireUnreleased(BooleanSupplier held) {
            if (!held.getAsBoolean()) {
                throw new IllegalStateException("Dataset read no longer owns its exact Flight result");
            }
        }

        boolean stillHeld(ResultEndpoint submitted, BiPredicate<SubmitTaskRequest, WorkerInfo> ownsResult,
                Instant now) {
            return endpoint.equals(submitted) && task.taskRequest().getDeadlineEpochMs() > now.toEpochMilli()
                    && ownsResult.test(task, worker);
        }
    }

    /** Binds the durable read lifecycle to the normal admitted query and physical drain owners. */
    public TrainingDatasetReadService(TrainingDatasetStatementService statements, QueryManager queries,
            QueryDispatcher execution, CoordinatorTaskTracker tracker,
            Consumer<List<TaskStateEvent>> journal, Duration timeout, Clock clock) {
        this(statements, queries, execution, tracker, journal, timeout, clock, Optional.empty(),
                (session, table, id) -> Optional.empty());
    }

    /** The original deployment supplies independently verified history acceptance and its journal owner. */
    public TrainingDatasetReadService(TrainingDatasetStatementService statements, QueryManager queries,
            QueryDispatcher execution, CoordinatorTaskTracker tracker,
            Consumer<List<TaskStateEvent>> journal, Duration timeout, Clock clock,
            Optional<HistoryReadRole> historyRole,
            HistoryReceipts originalHistoryReceipts) {
        this(statements, queries, execution, tracker, journal, timeout, clock, historyRole, originalHistoryReceipts,
                Optional.empty());
    }

    /** The trusted deployment provides a separate Blob Flight role, never inferred from REST readiness. */
    public TrainingDatasetReadService(TrainingDatasetStatementService statements, QueryManager queries,
            QueryDispatcher execution, CoordinatorTaskTracker tracker,
            Consumer<List<TaskStateEvent>> journal, Duration timeout, Clock clock,
            Optional<HistoryReadRole> historyRole,
            HistoryReceipts originalHistoryReceipts, Optional<BlobFlightRole> blobFlightRole) {
        this(statements, queries, execution, tracker, journal, timeout, clock, historyRole,
                originalHistoryReceipts, blobFlightRole, Optional.empty(), Optional.empty());
    }

    /** Installs separately signed Blob transport roles on the original Dataset query owner. */
    public TrainingDatasetReadService(TrainingDatasetStatementService statements, QueryManager queries,
            QueryDispatcher execution, CoordinatorTaskTracker tracker,
            Consumer<List<TaskStateEvent>> journal, Duration timeout, Clock clock,
            Optional<HistoryReadRole> historyRole,
            HistoryReceipts originalHistoryReceipts, Optional<BlobFlightRole> blobFlightRole,
            Optional<OssBlobRestRole> ossBlobRestRole, Optional<BlobFlightRole> ossBlobFlightRole) {
        this.blobFlightRole = Objects.requireNonNull(blobFlightRole);
        this.ossBlobRestRole = Objects.requireNonNull(ossBlobRestRole);
        this.ossBlobFlightRole = Objects.requireNonNull(ossBlobFlightRole);
        this.ossBlobFlightRole.ifPresent(flight -> {
            var rest = this.ossBlobRestRole.orElseThrow();
            if (!rest.workerId().equals(flight.workerId())
                    || !rest.nativeInventorySha256().equals(flight.nativeInventorySha256())
                    || rest.acceptanceSha256().equals(flight.acceptanceEvidenceSha256())) {
                throw new IllegalArgumentException("OSS Blob Flight requires its own same-Worker qualification");
            }
        });
        this.statements = Objects.requireNonNull(statements);
        this.historyRole = Objects.requireNonNull(historyRole);
        this.originalHistoryReceipts = Objects.requireNonNull(originalHistoryReceipts);
        QueryManager queryOwner = Objects.requireNonNull(queries);
        QueryDispatcher executionOwner = Objects.requireNonNull(execution);
        CoordinatorTaskTracker taskOwner = Objects.requireNonNull(tracker);
        // Retain only the operations this feature owns, not a public bundle of
        // mutable query, execution or task managers. Method handles capture the
        // exact owner instances; cancellation is intent, never drain proof.
        submitRead = queryOwner::submitAdmittedRead;
        authenticatedFlight=queryOwner::submitAuthenticatedDatasetFlight;
        authenticatedSnapshot = queryOwner::submitAuthenticatedDatasetSnapshot;
        submitHistory = queryOwner::submitAuthenticatedHistory;
        submitMetadataWrite = (id, label, session, operation) ->
                queryOwner.submitAdmittedWrite(id, label, session, operation::dispatch);
        cancelRead = queryOwner::cancelQuery;
        dispatchSnapshot = executionOwner::dispatchAsync;
        nativeReadReceipts = executionOwner::nativeReadReceipts;
        retainedHistory = executionOwner::realtimeHistory;
        queryRetired = executionOwner::isQueryRetired;
        enterReadOperation = taskOwner::enterQueryOperation;
        enteredHistoryReadTarget = taskOwner::enteredHistoryReadTarget;
        enteredRetainedReadTarget = taskOwner::enteredRetainedReadTarget;
        retainsDirectReadResult = taskOwner::retainsDirectReadResult;
        finishedRead = id -> queryOwner.getQueryState(id).filter(QueryState.FINISHED::equals).isPresent();
        releaseDirectReadResult = executionOwner::requestDirectReadRelease;
        workerPlacement = executionOwner::workerSelector;
        taskDispatch = executionOwner::taskDispatcher;
        dispatchCanceller = new DispatchCanceller(taskOwner, executionOwner::cancelExactTask);
        this.journal = Objects.requireNonNull(journal);
        this.timeout = Objects.requireNonNull(timeout);
        this.clock = Objects.requireNonNull(clock);
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("Invalid training read timeout");
        }
        taskOwner.addExecutionDrainListener(this::localDrained);
        taskOwner.addQueryRetirementListener(readId -> localReads.computeIfPresent(readId,
                (id, pending) -> pending.request.strategy() == TrainingDatasetReadStrategy.SNAPSHOT ? pending : null));
    }

    /** Independent fixed S3 history qualification; the explicit source budget remains deployment-owned. */
    public record HistoryReadRole(String acceptanceEvidenceSha256, String nativeInventorySha256,
            long sourceReadBytesPerTask) {
        public HistoryReadRole {
            if (!Sha256Digests.isSha256Hex(acceptanceEvidenceSha256)
                    || !Sha256Digests.isSha256Hex(nativeInventorySha256) || sourceReadBytesPerTask <= 0) {
                throw new IllegalArgumentException("Expected original history release and explicit read budget");
            }
        }

        public boolean supports(CapabilityInventory inventory) {
            return inventory != null && org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current()
                    .equals(inventory.getProtocol())
                    && Sha256Digests.matchesSha256(inventory.toByteArray(), nativeInventorySha256);
        }

        RealtimeEventHistoryAuthority.HistoryReadGrant grant() {
            return new RealtimeEventHistoryAuthority.HistoryReadGrant(Math.min(sourceReadBytesPerTask,
                    org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec.MAX_READ_BYTES),
                    org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec.MAX_DECODED_BYTES);
        }
    }

    private HistoryReadRole requireHistoryRole() {
        return historyRole.orElseThrow(() -> new IllegalStateException(
                "Independent retained event read qualification is not installed"));
    }

    /** The existing private embedding seam lends only the independently qualified retained history owner. */
    public Optional<RetainedHistoryAccess> retainedHistoryAccess() {
        return historyRole.map(ignored -> new RetainedHistoryAccess());
    }

    /** Only a committed REALTIME publication can provide this projection. */
    public record HistoryReceipt(String tenantId, org.pangrova.connector.api.metadata.table.QualifiedTableName table,
            long baseSnapshotId, org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint checkpoint) {}

    /** The caller has authorized this exact source before asking for the original execution. */
    @FunctionalInterface
    public interface HistoryReceipts {
        Optional<HistoryReceipt> original(QuerySession caller,
                org.pangrova.connector.api.metadata.table.QualifiedTableName table, String executionId);
    }

    /** Minimal authorized selector for an original event batch, without broker or storage internals. */
    public record CommittedBatch(String executionId, long baseSnapshotId) {}

    /** One latest data-bearing commit and the accepted generation active at its observation. */
    public record CommittedProgress(CommittedBatch batch, long committedRows, long committedStages,
            long committedBytes, long baseVersion, long baseRowCount) {}

    /** The transport supplies its original authentication and a signer for the actual execution ID. */
    public record HistoryRequest(ForegroundAuthenticationProof proof,
            BiFunction<String, String, QueryAcceptanceRequest> issue) {
        public HistoryRequest {
            Objects.requireNonNull(proof, "proof");
            Objects.requireNonNull(issue, "issue");
        }

        private QueryAcceptanceRequest bind(QuerySession session, String fingerprint, boolean explicit) {
            String principal = session.userIdentity().principal();
            var request = issue.apply(session.queryId(), fingerprint);
            if (!proof.identity().equals(session.userIdentity()) || !principal.equals(request.principal())
                    || request.explicitKey() != explicit || !fingerprint.equals(request.requestFingerprint())) {
                throw new SecurityException("Changed authenticated Dataset history request");
            }
            proof.bindRequest(new ForegroundAuthenticationProof.ForegroundQueryRequest(
                    session.queryId(), principal, Optional.empty(), fingerprint));
            return request;
        }
    }

    static String historyFingerprint(RetainedHistoryAction action, Key key, String manifest) {
        if (!Sha256Digests.isSha256Hex(manifest)
                || (action == RetainedHistoryAction.ENROLL) != manifest.equals("0".repeat(64))) {
            throw new IllegalArgumentException("Expected exactly one retained history selector");
        }
        var id = key.id();
        var digest = Sha256Digests.sha256();
        digest.update((byte) 0xfe);
        String domain = switch (action) {
            case ENROLL -> "retained-enroll-v1";
            case MERGE -> "retained-merge-v1";
            case STAGE -> "retained-stage-v1";
            case SUCCESSOR -> "retained-successor-v1";
        };
        for (String field : List.of(domain, id.tenantId(), id.catalogName(), id.schemaName(), id.datasetName(),
                Long.toString(key.version()), manifest)) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    public static String mergeRequestFingerprint(Key key, String manifest) {
        return historyFingerprint(RetainedHistoryAction.MERGE, key, manifest);
    }

    private MetadataSubmitter metadataHistory(RetainedHistoryAction action, Key key, String manifest,
            HistoryRequest request, boolean explicit) {
        String fingerprint = historyFingerprint(action, key, manifest);
        return (id, label, session, operation) -> {
            requireSnapshotIdentity(key, manifest, session);
            if (!session.queryId().equals(id) || !action.label().equals(label)) {
                throw new IllegalArgumentException("Changed history admission");
            }
            QueryExecutionPort.AdmittedOperation typed = switch (action) {
                case ENROLL, MERGE -> (QueryExecutionPort.AdmittedWrite) operation::dispatch;
                case SUCCESSOR -> (QueryExecutionPort.AdmittedRead) operation::dispatch;
                case STAGE -> throw new IllegalArgumentException("Stage requires a stream");
            };
            return submitHistory.submit(action, session, request.bind(session, fingerprint, explicit),
                    request.proof(), typed);
        };
    }

    public final class RetainedHistoryAccess {

        private RetainedHistoryAccess() {}

        /** Authorize before the journal query and verify every receipt before returning any selector. */
        public List<CommittedBatch> committedBatches(QuerySession caller,
                org.pangrova.connector.api.metadata.table.QualifiedTableName table, String stream, String epoch,
                HistoryReceipts selected,
                Supplier<List<org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint>> lookup) {
            return CommittedEventHistory.authorizedMetadata(() -> statements.authorizeHistorySource(caller, table),
                    () -> CommittedEventHistory.verify(caller, table, stream, epoch, lookup.get(), selected));
        }

        /** Exact journal evidence stays inside the same authorization boundary as ordinary head discovery. */
        public Optional<CommittedProgress> committedProgress(QuerySession caller,
                org.pangrova.connector.api.metadata.table.QualifiedTableName table, String stream, String epoch,
                HistoryReceipts selected, Supplier<Optional<CdcEventProgress>> lookup) {
            return CommittedEventHistory.authorizedMetadata(() -> statements.authorizeHistorySource(caller, table),
                    () -> lookup.get().flatMap(progress -> CommittedEventHistory.progress(
                            caller, table, stream, epoch, progress, selected)));
        }

        public CompletionStage<TrainingDatasetLifecycleStore.Version> enroll(
                org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement statement, QuerySession caller,
                String originalCommitExecutionId, HistoryRequest request) {
            return enrollRetainedRealtimeHistory(statement, caller, originalCommitExecutionId, request);
        }

        /** Explicit mutation. A normal history read never changes the live source. */
        public CompletionStage<HistoryBaseMerge> mergeBase(Key key, String manifestSha256, QuerySession caller,
                HistoryRequest request) {
            var role = requireHistoryRole();
            return runAdmittedDatasetOperation(caller, RetainedHistoryAction.MERGE.label(),
                    metadataHistory(RetainedHistoryAction.MERGE, key, manifestSha256, request, false),
                    (session, state) -> mergeOriginalHistory(key, manifestSha256, session, state, role));
        }

        /** Explicit one-shot submission. Only the original authenticated query may execute the mutation. */
        public CompletionStage<QuerySubmissionResult> submitMergeBase(Key key, String manifestSha256,
                QuerySession caller, HistoryRequest request) {
            var role = requireHistoryRole();
            statements.preflightHistoryMerge(key, caller, manifestSha256);
            return metadataHistory(RetainedHistoryAction.MERGE, key, manifestSha256, request, true)
                    .submit(caller.queryId(), RetainedHistoryAction.MERGE.label(), caller,
                            (state, session) -> dispatchMetadataOperation(state, session,
                                    () -> mergeOriginalHistory(key, manifestSha256, session, state, role)));
        }

        public CompletionStage<OpenedRealtimeHistoryStage> openStage(Key key, String manifestSha256,
                Optional<DatasetPhysicalSplitPlan.Checkpoint> from, QuerySession caller, HistoryRequest request) {
            return openRetainedRealtimeHistoryStage(key, manifestSha256, from, caller, request);
        }

        public CompletionStage<PhysicalMember> nextStage(Key key, String manifestSha256,
                DatasetPhysicalSplitPlan.Checkpoint completed, QuerySession caller, HistoryRequest request) {
            return discoverRetainedRealtimeHistoryNext(key, manifestSha256, completed, caller, request);
        }

        public void close(String readId, QuerySession caller) {
            TrainingDatasetReadService.this.close(caller.tenantId(), readId, caller.userIdentity().principal());
        }
    }

    /** Trusted embedding only; the format must still verify the exact installed role for every source. */
    @Internal
    public RetainedPartitionEnrollment retainedPartitionEnrollment() {
        return new RetainedPartitionEnrollment();
    }

    /** Does not supply a general physical read route or combine enrollment and publication. */
    @Internal
    public final class RetainedPartitionEnrollment {
        private RetainedPartitionEnrollment() {}

        /** Persists the precise source declaration without publishing or taking a snapshot hold. */
        public CompletionStage<TrainingDatasetLifecycleStore.Version> enroll(
                org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement statement, QuerySession caller) {
            Objects.requireNonNull(statement);
            return runDatasetMetadataQuery(caller, "DATASET RETAINED PARTITION ENROLL", submitMetadataWrite,
                    (session, expiry) -> statements.createDeclaredPartitionCandidate(statement, session));
        }

        /** Publishes the already enrolled definition under its original hold and query owner. */
        public CompletionStage<TrainingDatasetLifecycleStore.Version> publish(Key key, QuerySession caller) {
            if (!key.id().tenantId().equals(caller.tenantId())) {
                throw new IllegalArgumentException("Invalid retained partition publication identity");
            }
            return runDatasetMetadataQuery(caller, "DATASET RETAINED PARTITION PUBLISH", submitMetadataWrite,
                    (session, expiry) -> statements.publishDeclaredPartitionCandidate(key, session));
        }
    }

    /** External requests contain exactly version/range/projection, never file locations or execution grants. */
    public record Range(String catalog, String schema, String name, long version, String manifestSha256,
            String split, int epoch, String orderVersion, long start, long stop, List<String> columns) {
        private static final int MAX_PROJECTED_COLUMNS = 4096;

        public Range {
            if (!component(catalog) || !component(schema) || !component(name) || version <= 0
                    || manifestSha256 == null || !manifestSha256.matches("[0-9a-f]{64}")
                    || !"all".equals(split) || epoch != 0
                    || !TrainingDatasetLifecycleStore.ORDER_VERSION.equals(orderVersion)
                    || start < 0 || start >= stop) {
                throw new IllegalArgumentException("Invalid immutable training range");
            }
            if (columns == null || columns.isEmpty() || columns.size() > MAX_PROJECTED_COLUMNS
                    || columns.stream().anyMatch(value -> !component(value))
                    || new java.util.HashSet<>(columns).size() != columns.size()) {
                throw new IllegalArgumentException("Training projection must contain unique bounded columns");
            }
            columns = List.copyOf(columns);
        }

        Key key(String tenant) {
            return new Key(new TrainingDatasetId(tenant, catalog, schema, name), version);
        }

        private static boolean component(String value) {
            return value != null && !value.isBlank() && value.length() <= 256
                    && value.chars().noneMatch(Character::isISOControl);
        }
    }

    /** Immutable page discovery metadata only; it carries no execution or object-location authority. */
    public record NextPage(Range range, long pageStop, long fullObjectBytes, int objectCount) {
        /** Requires exact nonempty global progress and bounded full-object accounting. */
        public NextPage {
            Objects.requireNonNull(range, "range");
            if (pageStop <= range.start() || pageStop > range.stop()
                    || fullObjectBytes <= 0 || fullObjectBytes > TrainingDatasetReadPlan.MAX_PAGE_OBJECT_BYTES
                    || objectCount <= 0 || objectCount > TrainingDatasetReadPlan.MAX_PAGE_OBJECTS) {
                throw new IllegalArgumentException("Invalid immutable training page");
            }
        }
    }

    public record OpenedRange(Range range, String readId, ResultEndpoint resultEndpoint, long expiresAtEpochMs) { }

    public TrainingDatasetLifecycleStore.Version describe(Key key, QuerySession caller) {
        return statements.describe(key, caller);
    }

    /** Authoritative metadata projection; this does not admit a data read. */
    /** Public metadata observes only admitted current cohort capability, never creates a manifest or lease. */
    public Optional<DatasetPhysicalRead> describePhysicalRead(Key key, QuerySession caller,
            TrainingDatasetStatementService.VersionDescription description) {
        boolean singleton = description.sourceVersions().size() == 1;
        var policy = statements.servingPolicy();
        boolean approved = singleton ? policy.approvesSingleton(description.sourceVersions())
                : policy.approves(description.sourceVersions());
        if (!approved || !qualifiedPhysicalWorker(caller.tenantId(), singleton)) {
            return Optional.empty();
        }
        return statements.describePublicPhysical(key, caller, description);
    }

    private boolean qualifiedPhysicalWorker(String tenant, boolean singleton) {
        try {
            var policy = statements.servingPolicy();
            workerPlacement.get().selectMatching(tenant, candidate -> singleton
                    ? policy.supportsSingleton(candidate.capabilityInventory())
                    : policy.supports(candidate.capabilityInventory()));
            return true;
        } catch (NoAvailableWorkerException unavailable) {
            return false;
        }
    }

    private void requirePublicPhysical(TrainingDatasetStatementService.SnapshotRead read) {
        var sources = read.members().stream().map(member -> member.hold().source()).toList();
        if (!statements.publicPhysicalCohort(read.version(), sources)
                || !qualifiedPhysicalWorker(read.session().tenantId(), sources.size() == 1)) {
            throw new IllegalStateException("Stable physical Dataset supply is not qualified for this deployment");
        }
    }

    private void requirePublicPhysicalPolicy() {
        if (!statements.servingPolicy().publicPhysicalEnabled()) {
            throw new IllegalStateException("Stable physical Dataset supply is not qualified for this release");
        }
    }

    public TrainingDatasetStatementService.VersionDescription describeVersion(Key key, QuerySession caller) {
        return statements.describeVersion(key, caller);
    }

    /** Active ordinary materialized result metadata, without a Worker or a row range. */
    public TrainingDatasetStatementService.VersionDescription describeEmptyResult(Key key, QuerySession caller) {
        return statements.describeEmptyResult(key, caller);
    }

    /** Stateless page discovery reauthorizes the exact retained manifest on every request. */
    public NextPage nextPage(Range range, QuerySession caller) {
        return nextPage(range, caller, MaterializedReadAdmission.ORDINARY);
    }

    /** Private output-page discovery for an actually completed, internally admitted retained vector. */
    public NextPage nextMaterializedQualificationPage(Range range, QuerySession caller) {
        return nextPage(range, caller, MaterializedReadAdmission.QUALIFICATION);
    }

    private NextPage nextPage(Range range, QuerySession caller, MaterializedReadAdmission admission) {
        var publication = statements.publishedPage(range.key(caller.tenantId()), caller, range.manifestSha256(),
                range.start(), range.stop(), TrainingDatasetReadPlan.MAX_PAGE_OBJECT_BYTES,
                TrainingDatasetReadPlan.MAX_PAGE_OBJECTS, admission);
        var page = TrainingDatasetReadPlan.nextPage(publication, range.start(), range.stop(), range.columns());
        return new NextPage(range, page.stop(), page.fullObjectBytes(), page.objectCount());
    }

    /** Reauthorizes and admits one complete bounded page under an exact execution and read lease. */
    public CompletionStage<OpenedRange> open(Range range, QuerySession caller) {
        return open(range, caller, MaterializedReadAdmission.ORDINARY);
    }

    /** Internal qualification executes the same actual Native output reader and physical drain lifecycle. */
    public CompletionStage<OpenedRange> openMaterializedQualificationRange(Range range, QuerySession caller) {
        return open(range, caller, MaterializedReadAdmission.QUALIFICATION);
    }

    private CompletionStage<OpenedRange> open(Range range, QuerySession caller, MaterializedReadAdmission admission) {
        String readId = UUID.randomUUID().toString();
        // The label is diagnostic only; no client SQL enters this internal dispatch.
        var submission = submitRead.submit(readId, "TRAINING DATASET RANGE", caller.withQueryId(readId),
                (state, session) -> {
                    if (!Objects.equals(caller.tenantId(), session.tenantId())) {
                        throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                                "Training read tenant changed during query admission");
                    }
                    return dispatch(range, state, session, admission);
                });
        return submission.thenApply(result -> {
            if (!readId.equals(result.queryId()) || result.resultDisposition() != ResultDisposition.STREAM
                    || result.resultEndpoint() == null || result.state() == QueryState.FAILED
                    || result.state() == QueryState.CANCELLED) {
                cancelRead.accept(readId);
                throw new IllegalStateException("Training range did not establish a readable result");
            }
            var lease = statements.readLeaseByExecution(readId).orElseThrow();
            var request = lease.request();
            if (lease.state() != TrainingDatasetReadState.ACTIVE || !request.expiresAt().isAfter(clock.instant())
                    || !request.key().equals(range.key(caller.tenantId()))
                    || !request.principal().equals(caller.userIdentity().principal())
                    || !Sha256Digests.equalSha256(request.manifestSha256(), range.manifestSha256())
                    || request.start() != range.start() || request.stop() != range.stop()
                    || !request.columns().equals(range.columns())) {
                cancelRead.accept(readId);
                throw new IllegalStateException("Training range no longer admits a readable endpoint");
            }
            requireHeldDirectResult(localReads.get(readId), result.resultEndpoint());
            return new OpenedRange(range, readId, result.resultEndpoint(), request.expiresAt().toEpochMilli());
        }).whenComplete((result, failure) -> {
            if (failure != null) ResourceCloser.closeAll(failure, () -> cancelRead.accept(readId));
        });
    }

    /** Ordinary snapshot SQL stream; deliberately no ordinal range or resumable-split guarantee. */
    public record OpenedSnapshot(String manifestSha256, String readId, ResultEndpoint resultEndpoint,
                                 long admissionDeadlineEpochMs) { }

    /** Opens an admitted ordinary SQL query against the exact retained source. */
    public CompletionStage<OpenedSnapshot> openSnapshot(Key key, String manifestSha256, QuerySession caller,
            Function<String, FlightAcceptance> authenticatedRequest) {
        Objects.requireNonNull(authenticatedRequest, "authenticatedRequest");
        String original = snapshotRequestFingerprint(key, manifestSha256);
        return openRetainedSnapshot(key, manifestSha256, caller, "DATASET SNAPSHOT READ",
                session -> statements.snapshotRead(key, session, manifestSha256),
                (state, read, request) -> TrainingDatasetStatementService.ossTensorSnapshot(read)
                        ? dispatchOssTensorSnapshot(state, read, request)
                        : dispatchSnapshot.dispatch(state, read.sql(), read.session()),
                (result, request) -> result, Optional.empty(), (id, label, session, callback) -> {
                    var issued = authenticatedRequest.apply(id);
                    if (!original.equals(issued.request().requestFingerprint())) {
                        throw new SecurityException("Changed authenticated Dataset snapshot");
                    }
                    return authenticatedSnapshot.submit(id, session, issued.request(), issued.proof(), callback);
                }, true);
    }

    /** Identity of this endpoint, not of Blob, an ordinary SQL statement or an arbitrary manifest. */
    public static String snapshotRequestFingerprint(Key key, String manifestSha256) {
        var id = key.id();
        return org.pangrova.protocol.catalog.DatasetSnapshotRequest.fingerprint(id.tenantId(),
                id.catalogName(), id.schemaName(), id.datasetName(), key.version(), manifestSha256);
    }

    /** Exact immutable page identity. This is an execution receipt, not an application checkpoint. */
    public record PhysicalPageScope(String catalog, String schema, String name, long version,
            String schemaSha256, List<String> columns, String checkpointToken, int maxRows) {
        public PhysicalPageScope {
            columns = List.copyOf(columns);
            if (version <= 0 || !Sha256Digests.isSha256Hex(schemaSha256)
                    || DatasetPhysicalSplitPlan.Checkpoint.fromToken(checkpointToken).exhausted()
                    || maxRows <= 0 || maxRows > PhysicalLocatorPagePlan.MAX_PAGE_ROWS) {
                throw new IllegalArgumentException("Invalid immutable physical page scope");
            }
        }

        static PhysicalPageScope of(ReadRequest request, String schemaSha256,
                DatasetPhysicalSplitPlan.Checkpoint from, int maxRows) {
            return of(request, schemaSha256, from, maxRows, request.columns());
        }

        static PhysicalPageScope of(ReadRequest request, String schemaSha256,
                DatasetPhysicalSplitPlan.Checkpoint from, int maxRows, List<String> columns) {
            var key = request.key();
            if (request.strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
                throw new IllegalArgumentException("Physical page requires an exact snapshot read");
            }
            return new PhysicalPageScope(key.id().catalogName(), key.id().schemaName(), key.id().datasetName(),
                    key.version(), schemaSha256,
                    PhysicalLocatorPagePlan.Projection.resolve(request.columns(), columns).columns(),
                    from.token(), maxRows);
        }

        /** Ensure that the actual activated durable read remains the source of this scope. */
        OpenedPhysicalPage receipt(OpenedSnapshot opened, ReadRequest request) {
            if (!equals(of(request, schemaSha256, DatasetPhysicalSplitPlan.Checkpoint.fromToken(checkpointToken),
                    maxRows, columns))
                    || !opened.readId().equals(request.readId())
                    || !Sha256Digests.equalSha256(opened.manifestSha256(), request.manifestSha256())
                    || opened.admissionDeadlineEpochMs() != request.expiresAt().toEpochMilli()) {
                throw new IllegalStateException("Physical page receipt differs from its exact durable read");
            }
            return new OpenedPhysicalPage(opened, this);
        }
    }

    /** Private physical page serving; the application must confirm consumed positions separately. */
    public record OpenedPhysicalPage(OpenedSnapshot read, PhysicalPageScope scope) { }

    /**
     * Internal qualification through the real Native task and Flight owners. An absent projection
     * selects the entire protected output; an explicit projection selects only its ordered columns.
     * No public resumable capability or application-confirmed checkpoint is created.
     */
    public CompletionStage<OpenedPhysicalPage> openPhysicalPage(Key key, String manifestSha256,
            DatasetPhysicalSplitPlan.Checkpoint from, int maxRows, Optional<List<String>> projection,
            QuerySession caller) {
        return openPhysicalPage(key, manifestSha256, from, maxRows, projection, caller, false);
    }

    /** Public bounded physical read uses the same admitted native page and explicit release proof. */
    public CompletionStage<OpenedPhysicalPage> openPublicPhysicalPage(Key key, String manifestSha256,
            DatasetPhysicalSplitPlan.Checkpoint from, int maxRows, Optional<List<String>> projection,
            QuerySession caller) {
        requirePublicPhysicalPolicy();
        return openPhysicalPage(key, manifestSha256, from, maxRows, projection, caller, true);
    }

    private CompletionStage<OpenedPhysicalPage> openPhysicalPage(Key key, String manifestSha256,
            DatasetPhysicalSplitPlan.Checkpoint from, int maxRows, Optional<List<String>> projection,
            QuerySession caller, boolean publicSupply) {
        Objects.requireNonNull(from);
        var selected = Objects.requireNonNull(projection).map(List::copyOf);
        if (from.exhausted() || maxRows <= 0 || maxRows > PhysicalLocatorPagePlan.MAX_PAGE_ROWS) {
            throw new IllegalArgumentException("Invalid physical Dataset page bounds");
        }
        var scope = new AtomicReference<PhysicalPageScope>();
        Consumer<PhysicalPageScope> recordScope = value -> {
            if (!scope.compareAndSet(null, value)) {
                throw new IllegalStateException("Physical page preparation repeated");
            }
        };
        return openRetainedSnapshot(key, manifestSha256, caller, "DATASET PHYSICAL PAGE",
                session -> publicSupply ? statements.snapshotRead(key, session, manifestSha256)
                        : statements.heldPhysicalSnapshotRead(key, session, manifestSha256),
                (state, read, request) -> dispatchQualificationPage(state, read, request, from, maxRows,
                        PhysicalLocatorPagePlan.Projection.resolve(request.columns(),
                                selected.orElse(request.columns())), recordScope, publicSupply),
                (opened, request) -> Objects.requireNonNull(scope.get(), "Missing admitted physical page scope")
                        .receipt(opened, request));
    }

    /** Private metadata-only discovery. A token never admits a subsequent Worker task by itself. */
    public record PhysicalMember(String manifestSha256, String planSha256, String checkpointToken, boolean complete) {
        public PhysicalMember {
            if (!Sha256Digests.isSha256Hex(manifestSha256) || !Sha256Digests.isSha256Hex(planSha256)
                    || complete != (checkpointToken == null)) {
                throw new IllegalArgumentException("Invalid physical Dataset member discovery");
            }
            if (!complete) {
                var cursor = DatasetPhysicalSplitPlan.Checkpoint.fromToken(checkpointToken);
                if (cursor.exhausted() || !Sha256Digests.equalSha256(cursor.planSha256(), planSha256)) {
                    throw new IllegalArgumentException("Physical Dataset member differs from its exact plan");
                }
            }
        }
    }

    /**
     * Opens or restores the durable manifest inside normal authenticated query ownership. Empty/end
     * inventories return explicit metadata completion: no Native Worker or data read is synthesized.
     */
    public CompletionStage<PhysicalMember> discoverPhysicalMember(Key key, String manifestSha256,
            java.util.Optional<DatasetPhysicalSplitPlan.Checkpoint> checkpoint, QuerySession caller) {
        Objects.requireNonNull(checkpoint);
        return discoverPhysicalMetadata(key, manifestSha256, caller,
                checkpoint.map(DatasetPhysicalSplitPlan.Checkpoint::planSha256), plan -> {
                    var next = checkpoint.isEmpty() ? plan.begin() : plan.resume(checkpoint.orElseThrow());
                    return new PhysicalMember(manifestSha256, plan.sha256(),
                            next.map(DatasetPhysicalSplitPlan.Checkpoint::token).orElse(null), next.isEmpty());
                }, false);
    }

    /** Private metadata-only work allocation. Tokens are starts, not consumption or read receipts. */
    public record PhysicalMemberPage(String manifestSha256, String planSha256, List<String> checkpointTokens,
            String nextMemberId) {
        public PhysicalMemberPage {
            checkpointTokens = List.copyOf(checkpointTokens);
            if (!Sha256Digests.isSha256Hex(manifestSha256) || !Sha256Digests.isSha256Hex(planSha256)
                    || checkpointTokens.size() > DatasetPhysicalManifest.MAX_PAGE_MEMBERS) {
                throw new IllegalArgumentException("Invalid physical member page");
            }
            String previous = "";
            for (String token : checkpointTokens) {
                var value = DatasetPhysicalSplitPlan.Checkpoint.fromToken(token);
                if (!Sha256Digests.equalSha256(value.planSha256(), planSha256)
                        || value.exhausted() || value.confirmedPosition() != -1
                        || previous.compareTo(value.memberId()) >= 0) {
                    throw new IllegalArgumentException("Invalid physical member start");
                }
                previous = value.memberId();
            }
            if (nextMemberId != null && (previous.isEmpty() || !Sha256Digests.equalSha256(previous, nextMemberId))) {
                throw new IllegalArgumentException("Physical member continuation differs from its page");
            }
        }
    }

    /** Discovers a bounded page of members for the original retained Dataset plan. */
    public CompletionStage<PhysicalMemberPage> discoverPhysicalMembers(Key key, String manifestSha256,
            Optional<DatasetPhysicalSplitPlan.MetadataCursor> after, int limit, QuerySession caller) {
        return discoverPhysicalMembers(key, manifestSha256, after, limit, caller, false);
    }

    /** Public explicit first preparation and subsequent bounded member discovery. */
    public CompletionStage<PhysicalMemberPage> discoverPublicPhysicalMembers(Key key, String manifestSha256,
            Optional<DatasetPhysicalSplitPlan.MetadataCursor> after, int limit, QuerySession caller) {
        requirePublicPhysicalPolicy();
        return discoverPhysicalMembers(key, manifestSha256, after, limit, caller, true);
    }

    private CompletionStage<PhysicalMemberPage> discoverPhysicalMembers(Key key, String manifestSha256,
            Optional<DatasetPhysicalSplitPlan.MetadataCursor> after, int limit, QuerySession caller,
            boolean publicSupply) {
        Objects.requireNonNull(after);
        if (limit <= 0 || limit > DatasetPhysicalManifest.MAX_PAGE_MEMBERS) {
            throw new IllegalArgumentException("Invalid Dataset metadata page limit");
        }
        return discoverPhysicalMetadata(key, manifestSha256, caller,
                after.map(DatasetPhysicalSplitPlan.MetadataCursor::planSha256), plan -> {
                    var page = plan.metadataPage(after, limit);
                    var tokens = page.memberIds().stream()
                            .map(id -> new DatasetPhysicalSplitPlan.Checkpoint(plan.sha256(), id, -1).token())
                            .toList();
                    return new PhysicalMemberPage(manifestSha256, plan.sha256(), tokens,
                            page.next().map(DatasetPhysicalSplitPlan.MetadataCursor::lastMemberId).orElse(null));
                }, publicSupply);
    }

    private <T> CompletionStage<T> discoverPhysicalMetadata(Key key, String manifestSha256, QuerySession caller,
            Optional<String> expectedPlanSha256, Function<DatasetPhysicalManifestCursor, T> discover,
            boolean publicSupply) {
        return discoverRetainedMetadata(key, manifestSha256, caller, "DATASET PHYSICAL MEMBER",
                session -> discover.apply(statements.qualificationManifest(key, manifestSha256, session,
                        expectedPlanSha256, publicSupply ? this::requirePublicPhysical : ignored -> {},
                        !publicSupply)));
    }

    private <T> CompletionStage<T> discoverRetainedMetadata(Key key, String manifestSha256, QuerySession caller,
            String label, Function<QuerySession, T> discover) {
        requireSnapshotIdentity(key, manifestSha256, caller);
        return runDatasetMetadataQuery(caller, label,
                (id, operationLabel, session, operation) ->
                        submitRead.submit(id, operationLabel, session, operation::dispatch),
                (session, expiry) -> discover.apply(session));
    }

    /** Qualification-only bounded media read. Normal Dataset and SQL result paths remain unchanged. */
    public CompletionStage<RetainedBlobWindow> readRetainedBlob(Key key, String manifestSha256,
            NativeDatasetReadReceiptPort.BlobWindow window, QuerySession caller) {
        return readRetainedBlob(key, manifestSha256, window, caller, Optional.empty());
    }

    /** Separate signed cohort for the public direct binary producer. */
    public record BlobFlightRole(String workerId, String acceptanceEvidenceSha256, String nativeInventorySha256) {
        public BlobFlightRole {
            if (workerId == null || !workerId.matches("[A-Za-z0-9._-]{1,128}")
                    || !Sha256Digests.isSha256Hex(acceptanceEvidenceSha256)
                    || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
                throw new IllegalArgumentException("Original Blob Flight requires independent release evidence");
            }
        }

        boolean supports(CapabilityInventory inventory) {
            return inventory != null && org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current()
                    .equals(inventory.getProtocol())
                    && Sha256Digests.matchesSha256(inventory.toByteArray(), nativeInventorySha256);
        }
    }

    public record OssBlobRestRole(String workerId, String acceptanceSha256, String nativeInventorySha256) {
        public OssBlobRestRole {
            new BlobFlightRole(workerId, acceptanceSha256, nativeInventorySha256);
        }

        void requireDeclaredWorker(
                org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker declared) {
            if (!workerId.equals(declared.workerId()) || !nativeInventorySha256.equals(declared.inventorySha256())) {
                throw new IllegalStateException("OSS Blob declaration differs from the signed public REST Worker");
            }
        }

        boolean supports(WorkerInfo worker) {
            return workerId.equals(worker.workerId()) && worker.workerExecutionIdentity() != null
                    && new BlobFlightRole(workerId, acceptanceSha256, nativeInventorySha256)
                            .supports(worker.capabilityInventory());
        }
    }

    /** The independent transport role cannot be inferred from the public REST window. */
    public boolean publicBlobFlightEnabled() {
        return ossBlobFlightRole.isPresent()
                || (blobFlightRole.isPresent() && statements.servingPolicy().publicS3BlobReadEnabled());
    }

    /** Uses the exact original Dataset read lifetime; REST readiness does not advertise this result path. */
    public CompletionStage<OpenedSnapshot> openPublicBlobFlight(Key key, String manifestSha256,
            NativeDatasetReadReceiptPort.BlobWindow window, QuerySession caller) {
        return openPublicBlobFlight(key,manifestSha256,window,caller,null);
    }

    public CompletionStage<OpenedSnapshot> openPublicBlobFlight(Key key,String manifestSha256,NativeDatasetReadReceiptPort.BlobWindow window,
            QuerySession caller,java.util.function.Function<String,FlightAcceptance> endpoint) {
        if (requiresOriginalFlightAcceptance() && endpoint==null)throw new SecurityException("Missing authenticated Dataset Flight request");
        if (!publicBlobFlightEnabled()) {
            throw new IllegalStateException("Public Dataset Blob Flight is not independently qualified");
        }
        return openRetainedSnapshot(key, manifestSha256, caller, "DATASET RETAINED BLOB FLIGHT",
                session -> ossBlobFlightRole.isPresent()
                        ? statements.publicOssBlobSnapshotRead(key, session, manifestSha256)
                        : statements.snapshotRead(key, session, manifestSha256),
                (state, read, lease) -> dispatchRetainedBlobFlight(state, read, lease, window),
                (opened, request) -> opened, Optional.of(window.column()),endpoint==null?submitRead:(id,label,session,callback)->{
                    var a=endpoint.apply(id);var identity=key.id();
                    var fingerprint=org.pangrova.protocol.catalog.DatasetBlobFlightTask.request(identity.tenantId(),identity.catalogName(),identity.schemaName(),
                            identity.datasetName(),key.version(),com.google.protobuf.ByteString.fromHex(manifestSha256),window.column(),window.rowId(),window.offset(),window.length());
                    if(!java.util.HexFormat.of().formatHex(fingerprint.toByteArray()).equals(a.request().requestFingerprint()))throw new SecurityException("Changed Flight request");
                    return authenticatedFlight.submit(id,session,a.request(),a.proof(),callback);
                });
    }

    private CompletionStage<QueryDispatchOutcome> dispatchRetainedBlobFlight(QueryStateMachine state,
            TrainingDatasetStatementService.SnapshotRead read, ReadRequest lease,
            NativeDatasetReadReceiptPort.BlobWindow window) {
        if (!state.tryTransition(QueryState.PLANNING)) return cancelled();
        var held = DatasetRetainedSourceAuthority.requireSinglePinned(read.version(), read.members());
        var oss = DatasetBlobStorage.OSS.matches(held.source().location());
        var release = requireBlobFlightRole(oss, ossBlobFlightRole, blobFlightRole);
        var session = read.session();
        var policy = statements.servingPolicy();
        Predicate<CapabilityInventory> capability = inventory -> oss || policy.supportsPublicS3BlobRead(inventory);
        var selector = workerPlacement.get();
        var originalCandidate = new AtomicReference<WorkerInfo>();
        var selected = oss
                ? statements.publicRetainedBlobSource(lease.key(), session, lease.manifestSha256(), window.column(),
                        DatasetBlobStorage.OSS,
                        authorized -> originalCandidate.set(selectBlobFlightCandidate(selector,
                                authorized.session().tenantId(), release, capability)))
                : statements.retainedBlobSource(lease.key(), session, lease.manifestSha256(),
                        window.column(), Optional.of(this::requirePublicPhysical));
        var context = selected.context();
        var source = context.selector().name();
        var binding = selected.selection();
        if (!binding.handle().supportsBlobWindow(window.column(), window.rowId())) {
            throw new IllegalArgumentException("Unsupported Dataset Blob field or stable row ID");
        }
        var identity = binding.schemaIdentity().map(field -> field.tableIdentity())
                .or(binding.handle()::tableIdentity).orElseThrow();
        var candidate = oss ? Objects.requireNonNull(originalCandidate.get())
                : selectBlobFlightCandidate(selector, session.tenantId(), release, capability);
        var placement = recheckPageWorker(selector, candidate,
                org.pangrova.protocol.catalog.NativeLanceBlobCodec.MAX_OBJECT_READ_BYTES);
        var worker = placement.worker();
        var incarnation = Objects.requireNonNull(worker.workerExecutionIdentity());
        var target = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                worker.workerId(), incarnation.admissionDomainId(), incarnation.incarnationId(),
                release.nativeInventorySha256());
        state.bindOriginalInputDefinition(new OriginalInputDefinitionScope(session.queryId(),
                session.tenantId(), source));
        var key = new SourceTableKey(session.tenantId(), new SchemaTableName(source.schema(), source.table()));
        var digest = com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of().parseHex(lease.manifestSha256()));
        var original=originalDatasetBlob;
        org.pangrova.protocol.v2.RetainedBlobReadDetail planned;
        if(original!=null){
            planned=original.open(state,context.connector(),context.deployment().descriptor(),source,selected.publication(),lease,
                    window.column(),originalField(binding,window.column()),target,true).datasetFlightPlan(window,digest);
        }else{
            var port=nativeReadReceipts.apply(context.deployment().descriptor()).orElseThrow();
            var metadata=context.deployment().queryCatalog(context.connector()).metadata();
            planned=org.pangrova.coordinator.metadata.RetainedBlobReads.planHeldDataset(port,metadata,
                    context.connector(),source,key,selected.publication(),window,identity,target,digest,
                    org.pangrova.connector.api.index.SnapshotPinOwner.fromId(held.owner()).requireTrainingDataset());
        }
        selected.requireReadableAt(clock.instant());
        var task = DatasetReadPageTasks.retainedBlob(session, planned, placement.grant(), lease, clock.instant());
        var pending = Objects.requireNonNull(localReads.get(lease.readId()));
        if (!pending.request.equals(lease) || pending.retainedBlobFlight != null) {
            throw new IllegalStateException("Original retained Blob read was already prepared");
        }
        if(original!=null){
            original.bindFlight(state,context.connector(),context.deployment().descriptor(),source,selected.publication(),lease,
                    planned,target,release.acceptanceEvidenceSha256());
        }
        pending.retainedBlobFlight = new RetainedBlobFlightRead(selected, planned, release, incarnation);
        return issuePhysicalPage(state, lease, worker, task,
                () -> DatasetReadLineage.bindRetainedBlob(state, selected));
    }

    static BlobFlightRole requireBlobFlightRole(boolean oss, Optional<BlobFlightRole> ossFlight,
            Optional<BlobFlightRole> s3Flight) {
        return (oss ? ossFlight : s3Flight).orElseThrow(
                () -> new IllegalStateException("Original provider lacks its own Blob Flight qualification"));
    }

    static WorkerInfo selectBlobFlightCandidate(WorkerSelector selector, String tenant, BlobFlightRole release,
            Predicate<CapabilityInventory> capability) {
        return selectPageCandidate(selector, tenant,
                org.pangrova.protocol.catalog.NativeLanceBlobCodec.MAX_OBJECT_READ_BYTES,
                inventory -> release.supports(inventory) && capability.test(inventory),
                worker -> worker.workerId().equals(release.workerId()) && worker.workerExecutionIdentity() != null);
    }

    /** Whether this release can serve public singleton windows, independent of a caller's authorization. */
    public boolean publicBlobWindowEnabled() {
        return statements.servingPolicy().publicS3BlobReadEnabled() || ossBlobRestRole.isPresent();
    }

    /** Public bounded Blob reads use only the approved singleton snapshot, not private qualification. */
    public CompletionStage<RetainedBlobWindow> readPublicRetainedBlob(Key key, String manifestSha256,
            NativeDatasetReadReceiptPort.BlobWindow window, QuerySession caller) {
        if (!publicBlobWindowEnabled()) {
            throw new IllegalStateException("Public Dataset Blob requires its singleton release qualification");
        }
        return readRetainedBlob(key, manifestSha256, window, caller, Optional.of(this::requirePublicPhysical));
    }

    private CompletionStage<RetainedBlobWindow> readRetainedBlob(Key key, String manifestSha256,
            NativeDatasetReadReceiptPort.BlobWindow window, QuerySession caller,
            Optional<Consumer<TrainingDatasetStatementService.SnapshotRead>> publicAdmission) {
        requireSnapshotIdentity(key, manifestSha256, caller);
        return runAdmittedDatasetOperation(caller, "DATASET RETAINED BLOB",
                (id, label, session, operation) -> submitRead.submit(id, label, session, operation::dispatch),
                (session, state) -> {
                    Optional<BlobWindowAdmission> admission = publicAdmission.isPresent()
                            ? Optional.of(authorizePublicBlobWindow(key, manifestSha256, window, session))
                            : Optional.empty();
                    var selected = admission.isPresent() ? admission.orElseThrow().selected()
                            : statements.retainedBlobSource(
                                    key, session, manifestSha256, window.column(), Optional.empty());
                    var context = selected.context();
                    var source = context.selector().name();
                    var target = new SourceTableKey(session.tenantId(), new SchemaTableName(source.schema(),
                            source.table()));
                    var binding = selected.selection();
                    if (!binding.handle().supportsBlobWindow(window.column(), window.rowId())) {
                        throw new IllegalArgumentException("Unsupported Dataset Blob field or stable row ID");
                    }
                    var identity = binding.schemaIdentity().map(field -> field.tableIdentity())
                            .or(binding.handle()::tableIdentity).orElseThrow();
                    state.bindOriginalInputDefinition(new OriginalInputDefinitionScope(session.queryId(),
                            session.tenantId(), source));
                    Optional<NativeDatasetReadReceiptPort.BlobPage> page;
                    if (admission.isPresent() && originalDatasetBlob!=null) {
                        page=readActiveOriginalDataset(state,session,key,manifestSha256,window,admission.orElseThrow());
                    }else{
                        var port=nativeReadReceipts.apply(context.deployment().descriptor()).orElseThrow();
                        page=admission.isPresent()?readPublicBlobPage(port,selected,target,window,identity,admission.orElseThrow().heldOwner()):
                                port.readOriginalBlobWindow(context.connector(),target,selected.publication(),window,identity);
                    }
                    selected.requireReadableAt(clock.instant());
                    var joined = window.response(
                            java.util.HexFormat.of().formatHex(selected.publication().manifestSha256()), page);
                    return new RetainedBlobWindow(manifestSha256, joined);
                });
    }

    private static java.util.OptionalInt originalField(org.pangrova.connector.api.metadata.table.ConnectorReadSelection binding,String column){
        var declared=binding.declaration().metadata().typedColumns().stream().filter(c->c.name().equals(column)).toList();
        if(declared.size()!=1 || !binding.handle().supportsBlobWindow(column,0))throw new SecurityException("Missing original physical Blob field ID");
        return declared.get(0).fieldId();
    }

    private record BlobWindowAdmission(TrainingDatasetSourceRetention.RetainedBlobSource selected,
            org.pangrova.connector.api.index.SnapshotPinOwner heldOwner,TrainingDatasetStatementService.SnapshotRead read) {}

    private Optional<NativeDatasetReadReceiptPort.BlobPage> readActiveOriginalDataset(QueryStateMachine state,
            QuerySession session,Key key,String manifest,NativeDatasetReadReceiptPort.BlobWindow window,BlobWindowAdmission admission) {
        var read=admission.read();var selected=admission.selected();var context=selected.context();
        var source=context.selector().name();var anchor=state.journalGrant();var now=clock.instant();
        if(!state.hasJournalOwnership() || !anchor.executionId().equals(session.queryId())||state.isTerminal()
                || !read.version().definition().columns().contains(window.column())||read.derivedAuthority().isPresent())
            throw new SecurityException("Missing public original Dataset field and execution");
        var end=Instant.ofEpochMilli(Math.min(now.plus(timeout).toEpochMilli(),Math.min(anchor.expiresAt().toEpochMilli(),
                read.version().definition().retentionUntil().toEpochMilli())));
        var request=ReadRequest.snapshot(key,manifest,session.userIdentity().principal(),session.queryId(),List.of(window.column()),
                anchor.ownerId(),anchor.ownerIncarnation(),anchor.fencingToken(),end);
        if(localReads.putIfAbsent(request.readId(),new PendingRead(request))!=null)throw new IllegalStateException("Duplicate Dataset Blob read");
        var prepared=statements.prepareReadLease(request,read.intent(),now);
        if(!prepared.request().equals(request) || prepared.state()!=TrainingDatasetReadState.PREPARING
                || !statements.activateReadLease(request,clock.instant()))throw new SecurityException("Dataset Blob activation was not confirmed");
        var oss=DatasetBlobStorage.OSS.matches(selected.publication().datasetUri());
        WorkerInfo actual;
        String expected;
        if(oss){
            var role=ossBlobRestRole.orElseThrow();
            actual=workerPlacement.get().selectMatching(session.tenantId(),role::supports);expected=role.nativeInventorySha256();
        }else{
            var policy=statements.servingPolicy();
            actual=workerPlacement.get().selectMatching(session.tenantId(),w->w.workerExecutionIdentity()!=null
                    &&policy.supportsPublicS3BlobRead(w.capabilityInventory()));
            expected=Sha256Digests.sha256Hex(actual.capabilityInventory().toByteArray());
        }
        var id=actual.workerExecutionIdentity();
        var target=new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(actual.workerId(),
                id.admissionDomainId(),id.incarnationId(),expected);
        var reader=originalDatasetBlob.open(state,context.connector(),context.deployment().descriptor(),source,selected.publication(),
                request,window.column(),originalField(selected.selection(),window.column()),target,false);
        // An uncertain physical result leaves the lease intact; only a returned joined result can enter closing below.
        var page=reader.window(window);
        selected.requireReadableAt(clock.instant());
        var confirmed=statements.readLeaseByExecution(request.readId()).orElseThrow();
        if(!confirmed.request().equals(request) || confirmed.state()!=TrainingDatasetReadState.ACTIVE)
            throw new SecurityException("Dataset read was revoked before publishing the result");
        // No normal-DAG cancellation here: closing is durable; the exact original physical and query drains are independent.
        var closing=statements.closeReadLease(session.tenantId(),request.readId(),request.principal(),clock.instant()).orElseThrow();
        if(!closing.request().equals(request) || closing.state()!=TrainingDatasetReadState.CLOSING)throw new SecurityException("Dataset close changed");
        return page;
    }

    private BlobWindowAdmission authorizePublicBlobWindow(Key key,
            String manifestSha256, NativeDatasetReadReceiptPort.BlobWindow window, QuerySession session) {
        var read = statements.publicOssBlobSnapshotRead(key, session, manifestSha256);
        var hold = DatasetRetainedSourceAuthority.requireSinglePinned(read.version(), read.members());
        var heldOwner = org.pangrova.connector.api.index.SnapshotPinOwner.fromId(hold.owner()).requireTrainingDataset();
        if (DatasetBlobStorage.OSS.matches(hold.source().location())) {
            var role = ossBlobRestRole.orElseThrow(
                    () -> new IllegalStateException("Public OSS Blob has no independently signed REST role"));
            return new BlobWindowAdmission(statements.publicRetainedBlobSource(
                    key, session, manifestSha256, window.column(),
                    DatasetBlobStorage.OSS,
                    authorized -> workerPlacement.get().selectMatching(authorized.session().tenantId(),
                            role::supports)), heldOwner,read);
        }
        return new BlobWindowAdmission(statements.publicRetainedBlobSource(
                    key, session, manifestSha256, window.column(),
                DatasetBlobStorage.S3, this::requirePublicPhysical), heldOwner,read);
    }

    private Optional<NativeDatasetReadReceiptPort.BlobPage> readPublicBlobPage(
            NativeDatasetReadReceiptPort port, TrainingDatasetSourceRetention.RetainedBlobSource selected,
            SourceTableKey target, NativeDatasetReadReceiptPort.BlobWindow window,
            org.pangrova.connector.api.metadata.table.TableIdentity identity,
            org.pangrova.connector.api.index.SnapshotPinOwner heldOwner) {
        var context = selected.context();
        var connector = context.connector();
        var source = context.selector();
        var metadata = context.deployment().queryCatalog(connector).metadata();
        if (DatasetBlobStorage.OSS.matches(selected.publication().datasetUri())) {
            var role = ossBlobRestRole.orElseThrow();
            var worker = workerPlacement.get().selectMatching(target.tenant(), role::supports);
            var incarnation = worker.workerExecutionIdentity();
            var exact = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                    worker.workerId(), incarnation.admissionDomainId(), incarnation.incarnationId(),
                    role.nativeInventorySha256());
            return org.pangrova.coordinator.metadata.RetainedBlobReads.readHeldDataset(port, metadata, connector,
                    source.name(), target, selected.publication(), window, identity, exact, heldOwner);
        }
        var policy = statements.servingPolicy();
        var worker = workerPlacement.get().selectMatching(target.tenant(),
                candidate -> candidate.workerExecutionIdentity() != null
                        && policy.supportsPublicS3BlobRead(candidate.capabilityInventory()));
        var incarnation = worker.workerExecutionIdentity();
        var selectedWorker = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                worker.workerId(), incarnation.admissionDomainId(), incarnation.incarnationId(),
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()));
        return org.pangrova.coordinator.metadata.RetainedBlobReads.readHeldDataset(port, metadata, connector,
                source.name(), target, selected.publication(), window, identity, selectedWorker, heldOwner);
    }

    /** Discover immutable media membership without exposing Stage coordinates, grants or provider versions. */
    public CompletionStage<ExternalMediaMetadata> describeExternalMedia(Key key, String manifestSha256,
            int page, String expectedMediaRoot, QuerySession caller) {
        requireSnapshotIdentity(key, manifestSha256, caller);
        return runAdmittedDatasetOperation(caller, "DATASET EXTERNAL MEDIA METADATA",
                (id, label, session, operation) -> submitRead.submit(id, label, session, operation::dispatch),
                (session, state) -> {
                    var selected = statements.externalMediaDescription(key, session, manifestSha256, page,
                            expectedMediaRoot);
                    var proof = selected.proof();
                    return new ExternalMediaMetadata(manifestSha256, proof.rootSha256(),
                            proof.ordinal(), proof.nextPage(), proof.members().stream()
                                    .map(member -> new ExternalMediaMember(member.memberId(), member.offset(),
                                            member.length(), member.objectSha256(),
                                            selected.sourceIds().get(member.memberId())))
                                    .toList(), proof.proofFormat(),
                            proof.proofFormat() == null ? null : proof.memberCount());
                });
    }

    public boolean externalMediaEnabled() { return statements.externalMediaEnabled(); }

    public record ExternalMediaMember(String memberId, long offset, long length, String objectSha256,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
            String sourceId) {
        public ExternalMediaMember(String memberId, long offset, long length, String objectSha256) {
            this(memberId, offset, length, objectSha256, null);
        }
    }

    public record ExternalMediaMetadata(String manifestSha256, String mediaRootSha256,
            int page, @com.fasterxml.jackson.annotation.JsonInclude(
                    com.fasterxml.jackson.annotation.JsonInclude.Include.ALWAYS) Integer nextPage,
            List<ExternalMediaMember> members,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
            String proofFormat,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
            Integer memberCount) {
        public ExternalMediaMetadata(String manifestSha256, String mediaRootSha256,
                int page, Integer nextPage, List<ExternalMediaMember> members) {
            this(manifestSha256, mediaRootSha256, page, nextPage, members, null, null);
        }

        public ExternalMediaMetadata {
            members = List.copyOf(members);
        }
    }

    public record ExternalMediaWindow(String manifestSha256, String mediaRootSha256, String memberId,
            long offset, byte[] data, String windowSha256) {
        public ExternalMediaWindow {
            data = data.clone();
        }

        @Override public byte[] data() { return data.clone(); }
    }

    /** One exact immutable member and bounded correlated transfers, without storage identity. */
    public record ExternalMediaWindows(String manifestSha256, String mediaRootSha256,
            List<DatasetExternalMediaWindowBatch.SelectedPart> windows) {
        public ExternalMediaWindows {
            windows = List.copyOf(windows);
        }

        @Override public List<DatasetExternalMediaWindowBatch.SelectedPart> windows() { return List.copyOf(windows); }
    }

    /** Admits a human review through the original Dataset write/query owner and its authenticated session. */
    public CompletionStage<DatasetExternalMediaAnnotation.Event> appendExternalMediaAnnotation(
            Key key, DatasetExternalMediaAnnotation.Command command, QuerySession caller) {
        requireSnapshotIdentity(key, command.target().manifestSha256(), caller);
        return runAdmittedDatasetOperation(caller, "DATASET EXTERNAL MEDIA ANNOTATION", submitMetadataWrite,
                (session, state) -> statements.recordExternalMediaAnnotation(key, session, command, () -> {
                    if (session.queryAuthority().orElseThrow().isClosed() || !state.hasJournalOwnership()
                            || !state.journalGrant().expiresAt().isAfter(clock.instant())) {
                        throw new IllegalStateException("Annotation review execution has retired");
                    }
                }));
    }

    /** Owner-only declaration progress; no Worker or media coordinates escape. */
    public CompletionStage<DatasetMediaPageDeclaration.Progress> mediaDeclarationProgress(
            Key key, QuerySession caller) {
        return runAdmittedDatasetOperation(caller, "DATASET EXTERNAL MEDIA DECLARATION PROGRESS",
                (id, label, session, operation) -> submitRead.submit(id, label, session, operation::dispatch),
                (session, state) -> statements.describeMediaDeclarationProgress(key, session));
    }

    /** Append one bounded, authenticated page to the original immutable Dataset declaration. */
    public CompletionStage<DatasetMediaPageDeclaration.Header> appendMediaDeclaration(
            Key key, DatasetMediaPageDeclaration.Page page, QuerySession caller) {
        return runAdmittedDatasetOperation(caller, "DATASET EXTERNAL MEDIA DECLARATION", submitMetadataWrite,
                (session, state) -> statements.recordMediaDeclarationPage(key, session, page, () -> {
                    if (session.queryAuthority().orElseThrow().isClosed() || !state.hasJournalOwnership()
                            || !state.journalGrant().expiresAt().isAfter(clock.instant())) {
                        throw new IllegalStateException("Media declaration execution has retired");
                    }
                }));
    }

    /** Returns a metadata-only original passing receipt under the current retained Dataset read admission. */
    public record QualityAccess(Optional<DatasetExternalMediaQualityDecision> decision,
            long generation, int checkedPages, int totalPages) {}

    /** Reads an original quality receipt, or advances one bounded metadata-only authority page. */
    public CompletionStage<QualityAccess> externalMediaQuality(
            Key key, String manifestSha256, String mediaRootSha256, QuerySession caller) {
        requireSnapshotIdentity(key, manifestSha256, caller);
        org.pangrova.common.crypto.Sha256Digests.requireSha256(mediaRootSha256, "external media root");
        return runAdmittedDatasetOperation(caller, "DATASET EXTERNAL MEDIA QUALITY",
                (id, label, session, operation) -> submitRead.submit(id, label, session, operation::dispatch),
                (session, state) -> statements.externalMediaQualityDescription(key, session, manifestSha256,
                        mediaRootSha256, () -> {
                            if (session.queryAuthority().orElseThrow().isClosed() || !state.hasJournalOwnership()
                                    || !state.journalGrant().expiresAt().isAfter(clock.instant())) {
                                throw new IllegalStateException("External media Dataset execution has retired");
                            }
                        }));
    }

    /** Reads the exact version only; reuses the same bounded protected transfer pipeline as a batch. */
    public CompletionStage<ExternalMediaWindow> readExternalMedia(Key key, String manifestSha256,
            String mediaRootSha256, String memberId, org.pangrova.file.api.access.StageObjectRetention.Window window,
            QuerySession caller, BooleanSupplier transportStopped) {
        var selected = new DatasetExternalMediaWindowBatch.SelectedRequest(memberId,
                new DatasetExternalMediaWindowBatch.Request("single-window", window));
        return readExternalMediaWindows(key, manifestSha256, mediaRootSha256, List.of(selected), caller,
                transportStopped)
                .thenApply(batch -> {
                    var result = batch.windows().get(0).part();
                    return new ExternalMediaWindow(manifestSha256, mediaRootSha256, memberId, result.offset(),
                            result.data(), result.windowSha256());
                });
    }

    /** Reads explicitly admitted intervals of immutable members without merging their ownership. */
    public CompletionStage<ExternalMediaWindows> readExternalMediaWindows(Key key, String manifestSha256,
            String mediaRootSha256, List<DatasetExternalMediaWindowBatch.SelectedRequest> requests,
            QuerySession caller, BooleanSupplier transportStopped) {
        requireMediaTransport(transportStopped);
        requireSnapshotIdentity(key, manifestSha256, caller);
        org.pangrova.common.crypto.Sha256Digests.requireSha256(mediaRootSha256, "external media root");
        var selected = DatasetExternalMediaWindowBatch.validatedSelection(requests);
        return runAdmittedDatasetOperation(caller, "DATASET EXTERNAL MEDIA WINDOW",
                (id, label, session, operation) -> submitRead.submit(id, label, session, operation::dispatch),
                (session, state) -> {
                    requireMediaTransport(transportStopped);
                    var owner = session.queryAuthority().orElseThrow();
                    var parts = statements.readExternalMediaWindows(key, session, manifestSha256, mediaRootSha256,
                            selected, state.journalGrant().expiresAt(), () -> {
                                requireMediaTransport(transportStopped);
                                if (owner.isClosed() || !state.hasJournalOwnership()
                                        || !state.journalGrant().expiresAt().isAfter(clock.instant())) {
                                    throw new IllegalStateException("External media Dataset execution has retired");
                                }
                            });
                    DatasetReadLineage.bindExternalMedia(state, key, manifestSha256, mediaRootSha256, parts);
                    return new ExternalMediaWindows(manifestSha256, mediaRootSha256, parts);
                });
    }

    static void requireMediaTransport(BooleanSupplier transportStopped) {
        if (transportStopped.getAsBoolean()) {
            throw new java.util.concurrent.CancellationException("Dataset media HTTP transport disconnected");
        }
    }

    /** Exact source and binary window; serialization belongs to the consuming transport. */
    public record RetainedBlobWindow(String manifestSha256, NativeDatasetReadReceiptPort.JoinedBlobWindow window) {}

    private <T> CompletionStage<T> runDatasetMetadataQuery(QuerySession caller, String label,
            MetadataSubmitter submitter, BiFunction<QuerySession, Instant, T> action) {
        return runAdmittedDatasetOperation(caller, label, submitter,
                (session, state) -> action.apply(session, state.journalGrant().expiresAt()));
    }

    private <T> CompletionStage<T> runAdmittedDatasetOperation(QuerySession caller, String label,
            MetadataSubmitter submitter, BiFunction<QuerySession, QueryStateMachine, T> action) {
        String queryId = UUID.randomUUID().toString();
        var resultValue = new AtomicReference<T>();
        var submitted = submitter.submit(queryId, label, caller.withQueryId(queryId),
                (state, session) -> dispatchMetadataOperation(state, session,
                        () -> resultValue.set(Objects.requireNonNull(action.apply(session, state)))));
        return submitted.thenApply(result -> {
            if (!queryId.equals(result.queryId()) || result.state() != QueryState.FINISHED
                    || result.resultDisposition() != ResultDisposition.NONE) {
                throw new IllegalStateException("Dataset metadata query did not finish");
            }
            return Objects.requireNonNull(resultValue.get(), "Missing Dataset metadata operation result");
        }).whenComplete((result, failure) -> {
            if (failure != null) ResourceCloser.closeAll(failure, () -> cancelRead.accept(queryId));
        });
    }

    private CompletionStage<QueryDispatchOutcome> dispatchMetadataOperation(
            QueryStateMachine state, QuerySession session, Runnable action) {
        try (var operation = enterReadOperation.apply(session.queryId())) {
            if (!state.hasJournalOwnership() || state.journalGrant() == null
                    || !state.journalGrant().executionId().equals(session.queryId())) {
                throw new IllegalStateException("Dataset metadata operation requires an admitted query owner");
            }
            if (!state.tryTransition(QueryState.PLANNING)) return cancelled();
            action.run();
            state.markNoResult();
            state.toFinisher().run();
            return CompletableFuture.completedFuture(QueryDispatchOutcome.none());
        }
    }

    /** Internal original history enrollment and publication through the existing admitted query owner. */
    private CompletionStage<TrainingDatasetLifecycleStore.Version> enrollRetainedRealtimeHistory(
            org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement statement, QuerySession caller,
            String originalCommitExecutionId, HistoryRequest request) {
        requireHistoryRole();
        if (originalCommitExecutionId == null || originalCommitExecutionId.isBlank()
                || originalCommitExecutionId.length() > 256) {
            throw new IllegalArgumentException("Expected original event commit execution identity");
        }
        var selected = TrainingDatasetStatementService.key(statement.datasetName(), statement.version(), caller);
        return runDatasetMetadataQuery(caller, RetainedHistoryAction.ENROLL.label(),
                metadataHistory(RetainedHistoryAction.ENROLL, selected, "0".repeat(64), request, false),
                (session, expiry) -> {
                    var defined = statements.createRealtimeHistoryCandidate(statement, session,
                            originalCommitExecutionId, originalHistoryReceipts);
                    var key = defined.definition().key();
                    var planner = historyPlanner(statements.retainedHistoryDescriptor(key, session));
                    long deadline = Math.min(clock.instant().plus(timeout).toEpochMilli(), expiry.toEpochMilli());
                    var limits = new NativeDatasetReadReceiptPort.ReadPlanningLimits(deadline,
                            org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec.MAX_METADATA_BYTES);
                    return statements.publishRealtimeHistoryCandidate(key, session, planner, limits);
                });
    }

    /** The response identifies the joined publication, never the upload or observation alone. */
    public record HistoryBaseMerge(String executionId, long baseVersion, long publishedVersion, long rows) {}

    private HistoryBaseMerge mergeOriginalHistory(Key key, String manifestSha256, QuerySession session,
            QueryStateMachine state, HistoryReadRole role) {
        var expiry = state.journalGrant().expiresAt();
        var history = statements.authorizeHistoryMerge(key, session, manifestSha256);
        var planner = historyPlanner(history.descriptor());
        if (!(planner instanceof org.pangrova.protocol.catalog.RealtimeMergeAuthority.Publisher publisher)) {
            throw new IllegalStateException("Realtime publication is unavailable on the retained deployment");
        }
        var selection = history.selection();
        var grant = role.grant();
        var placement = workerPlacement.get().bindStagePlacement(session.tenantId());
        var worker = selectPageCandidate(placement, session.tenantId(), grant.physicalReadBytes(),
                role::supports, candidate -> candidate.workerExecutionIdentity() != null,
                resource -> resource.getNativeMemoryBytes() >= grant.nativeMemoryBytes());
        var writer = new RealtimeEventHistoryAuthority.HistoryReadTarget(worker.workerId(),
                worker.workerExecutionIdentity().toProto(), worker.capabilityInventory());
        long horizon = history.read().version().definition().retentionUntil().toEpochMilli();
        long deadline = Math.min(horizon,
                Math.min(clock.instant().plus(timeout).toEpochMilli(), expiry.toEpochMilli()));
        var limits = new NativeDatasetReadReceiptPort.ReadPlanningLimits(deadline,
                NativeRealtimeHistoryReadCodec.MAX_METADATA_BYTES);
        var columns = org.pangrova.connector.api.metadata.RealtimeCdcEventSchema.names();
        requireLiveMerge(state, deadline);
        var frozen = planner.observeRetainedRealtimeEventStage(history.connector(), selection, "", columns,
                limits, grant, writer, horizon).orElseThrow(
                        () -> new IllegalStateException("No original committed stage to materialize"));
        if (!frozen.nextStageSha256().isEmpty()) {
            throw new IllegalStateException("Realtime base maintenance requires exactly one retained stage");
        }
        requireLiveMerge(state, deadline);
        var successor = publisher.realtimeMergeTarget(history.connector(), selection, frozen, limits);
        var admitted = recheckPageWorker(placement, worker, grant.physicalReadBytes()).grant();
        if (admitted.getNativeMemoryBytes() < grant.nativeMemoryBytes()) {
            throw new IllegalStateException("Realtime merge exceeds the current Worker memory grant");
        }
        requireLiveMerge(state, deadline);
        var published = publisher.mergeRetainedBase(history.connector(), selection, frozen, successor, writer,
                grant, limits);
        return new HistoryBaseMerge(session.queryId(), selection.base().version(), published.table().version(),
                published.table().rows());
    }

    private void requireLiveMerge(QueryStateMachine state, long deadline) {
        if (state.isTerminal() || !state.hasJournalOwnership() || clock.millis() >= deadline) {
            throw new IllegalStateException("Realtime maintenance lost its original active query grant");
        }
    }

    private RealtimeEventHistoryAuthority.ReadPlanner historyPlanner(CatalogDescriptor descriptor) {
        return retainedHistory.apply(descriptor).orElseThrow(
                        () -> new IllegalStateException("Original retained event read planner is unavailable"));
    }

    /** Private process-selected stage stream, no public row page or ordinary EVENT_TABLE read. */
    public record OpenedRealtimeHistoryStage(OpenedSnapshot read, DatasetPhysicalSplitPlan.Checkpoint stage,
            NativeRealtimeHistoryReadCodec.IndexProgress indexProgress) {}

    private record HistoryAdmission(DatasetPhysicalSplitPlan.Checkpoint stage,
            NativeRealtimeHistoryReadCodec.IndexProgress indexProgress) {
        OpenedRealtimeHistoryStage open(OpenedSnapshot read) {
            return new OpenedRealtimeHistoryStage(read, stage, indexProgress);
        }
    }

    /** Reopens a sealed immutable stage allocation without opening another provider read or manufacturing EOF. */
    private CompletionStage<PhysicalMember> discoverRetainedRealtimeHistoryNext(Key key, String manifestSha256,
            DatasetPhysicalSplitPlan.Checkpoint confirmedStage, QuerySession caller, HistoryRequest request) {
        requireHistoryRole();
        if (!confirmedStage.exhausted() || confirmedStage.confirmedPosition() != -1) {
            throw new IllegalArgumentException("History checkpoint confirms a complete stage, not a row position");
        }
        return runDatasetMetadataQuery(caller, RetainedHistoryAction.SUCCESSOR.label(),
                metadataHistory(RetainedHistoryAction.SUCCESSOR, key, manifestSha256, request, false),
                (session, expiry) -> {
                    var history = statements.retainedHistoryRead(key, session, manifestSha256);
                    var plan = statements.reopenHistoryManifest(history, clock, confirmedStage.planSha256());
                    plan.manifest().requireCheckpoint(confirmedStage);
                    var next = plan.manifest().resume(confirmedStage);
                    next.ifPresent(plan.manifest()::requireCheckpoint);
                    return new PhysicalMember(manifestSha256, plan.manifest().sha256(),
                            next.map(DatasetPhysicalSplitPlan.Checkpoint::token).orElse(null), next.isEmpty());
                });
    }

    /** Internal whole-stage read through the original immutable manifest, query, Flight and drain owners. */
    private CompletionStage<OpenedRealtimeHistoryStage> openRetainedRealtimeHistoryStage(Key key, String manifestSha256,
            Optional<DatasetPhysicalSplitPlan.Checkpoint> from, QuerySession caller, HistoryRequest original) {
        requireHistoryRole();
        var history = new AtomicReference<TrainingDatasetStatementService.RetainedHistoryRead>();
        var stage = new AtomicReference<HistoryAdmission>();
        var action = RetainedHistoryAction.STAGE;
        String fingerprint = historyFingerprint(action, key, manifestSha256);
        return openRetainedSnapshot(key, manifestSha256, caller, action.label(), session -> {
            var selected = statements.retainedHistoryRead(key, session, manifestSha256);
            if (!history.compareAndSet(null, selected)) {
                throw new IllegalStateException("Repeated history read binding");
            }
            return selected.read();
        }, (state, read, lease) -> dispatchHistoryStage(state, history.get(), lease, from, stage),
                (opened, request) -> Objects.requireNonNull(stage.get(), "Missing retained event stage").open(opened),
                Optional.empty(), (id, label, session, callback) -> submitHistory.submit(action, session,
                        original.bind(session, fingerprint, false), original.proof(), callback));
    }

    /** The authenticated original mTLS task channel supplies the actual retained request, not a caller's task. */
    public org.pangrova.protocol.http.TaskFileCustodyReply proveOriginalHistoryRead(
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer,
            org.pangrova.protocol.http.TaskFileCustodyRequest proof,
            org.pangrova.protocol.v2.TaskRequest retained) {
        var wire = org.pangrova.protocol.rest.task.RealtimeHistoryTaskProofWire.require(proof);
        String readId = retained.getAttempt().getQueryOrJobId();
        try (var operation = enterReadOperation.apply(readId)) {
            var task = requireEnteredHistoryTask(peer, wire.getTaskId(), readId, retained);
            var lease = requireRetainedSnapshotLease(task);
            var selection = task.getSplits(0).getFileDetail().getLanceRealtimeHistory();
            var seal = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(task);
            if (!java.security.MessageDigest.isEqual(wire.getOriginalSealSha256().toByteArray(),
                    org.pangrova.protocol.checksum.ProtocolChecksums.sha256(seal.toByteArray())
                            .getDigest().toByteArray())) {
                throw new IllegalArgumentException("History proof differs from its entered task seal");
            }
            var manifest = statements.requireOriginalHistoryManifest(lease, task);
            requireEnteredHistoryTask(peer, wire.getTaskId(), readId, retained);
            if (!lease.equals(requireRetainedSnapshotLease(task))) {
                throw new IllegalStateException("Original retained event read lease changed during proof");
            }
            return org.pangrova.protocol.rest.task.RealtimeHistoryTaskProofWire.reply(wire,
                    org.pangrova.protocol.rest.task.RealtimeHistoryTaskProofWire.selectionSha256(selection),
                    com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of().parseHex(manifest)));
        }
    }

    /** Confirm a read-only Worker result from the existing entered task and current Dataset lease. */
    public org.pangrova.protocol.http.TaskFileCustodyReply proveOriginalRetainedBlobResult(
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer,
            org.pangrova.protocol.http.TaskFileCustodyRequest proof,
            org.pangrova.protocol.v2.TaskRequest retained) {
        var wire = org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.require(proof);
        String readId = retained.getAttempt().getQueryOrJobId();
        try (var operation = enterReadOperation.apply(readId)) {
            var binding = requireEnteredBlobFlight(readId, peer, wire.getTaskId(), retained);
            var held = requireRetainedSnapshotLease(retained);
            if (!java.security.MessageDigest.isEqual(wire.getOriginalSealSha256().toByteArray(),
                    org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.taskSealSha256(retained)
                            .toByteArray())) {
                throw new IllegalArgumentException("Blob result differs from its entered task seal");
            }
            var verified = binding.requireProof(retained, held, clock.instant());
            if (binding != requireEnteredBlobFlight(readId, peer, wire.getTaskId(), retained)
                    || !held.equals(requireRetainedSnapshotLease(retained))) {
                throw new IllegalStateException("Original retained Blob read changed during proof");
            }
            return org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.reply(wire, verified);
        }
    }

    private RetainedBlobFlightRead requireEnteredBlobFlight(String readId,
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer, String taskId,
            org.pangrova.protocol.v2.TaskRequest retained) {
        var pending = localReads.get(readId);
        var binding = pending == null ? null : pending.retainedBlobFlight;
        var entered = enteredRetainedReadTarget.apply(readId, taskId);
        if (binding == null || entered == null || !entered.request().taskRequest().equals(retained)
                || !peer.equals(entered.worker().workerExecutionIdentity())
                || !peer.toProto().equals(retained.getAttempt().getWorkerExecutionIdentity())
                || blobFlightProofRole(binding).filter(role -> binding.supports(role, entered.worker().workerId(),
                        entered.worker().workerExecutionIdentity(), entered.worker().capabilityInventory())).isEmpty()
                || retained.getDeadlineEpochMs() <= clock.millis()) {
            throw new IllegalStateException("Original Blob result proof has no exact entered live task");
        }
        if (binding.prepared().getSelection().getClosureProfile()
                == org.pangrova.protocol.v2.LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK) {
            var port = nativeReadReceipts.apply(binding.source().context().deployment().descriptor()).orElseThrow();
            var target = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                    entered.worker().workerId(), peer.admissionDomainId(), peer.incarnationId(),
                    binding.admittedRelease().nativeInventorySha256());
            port.requireCurrentRetainedExtentBlobResult(binding.source().publication(), target,
                    binding.prepared().getExtentRoleSha256());
        }
        return binding;
    }

    private Optional<BlobFlightRole> blobFlightProofRole(RetainedBlobFlightRead binding) {
        return DatasetBlobStorage.OSS.matches(binding.source().publication().datasetUri())
                ? ossBlobFlightRole : blobFlightRole;
    }

    private org.pangrova.protocol.v2.TaskRequest requireEnteredHistoryTask(
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer, String taskId, String readId,
            org.pangrova.protocol.v2.TaskRequest retained) {
        var entered = enteredHistoryReadTarget.apply(readId, taskId);
        if (entered == null || !entered.request().taskRequest().equals(retained)
                || !peer.equals(entered.worker().workerExecutionIdentity())
                || !peer.toProto().equals(retained.getAttempt().getWorkerExecutionIdentity())
                || !requireHistoryRole().supports(entered.worker().capabilityInventory())
                || retained.getDeadlineEpochMs() <= clock.millis()) {
            throw new IllegalStateException("Original history proof has no exact entered live task");
        }
        return entered.request().taskRequest();
    }

    private ReadRequest requireRetainedSnapshotLease(org.pangrova.protocol.v2.TaskRequest task) {
        var attempt = task.getAttempt();
        var observed = statements.readLeaseByExecution(attempt.getQueryOrJobId()).orElseThrow();
        var lease = observed.request();
        var current = statements.checkSnapshotRead(lease, clock.instant());
        var owner = attempt.getExecutionOwner();
        if ((current.state() != TrainingDatasetReadState.PREPARING
                    && current.state() != TrainingDatasetReadState.ACTIVE)
                || lease.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || !lease.expiresAt().isAfter(clock.instant())
                || task.getDeadlineEpochMs() > lease.expiresAt().toEpochMilli()
                || !lease.key().id().tenantId().equals(task.getSecurity().getTenantId())
                || !lease.principal().equals(task.getSecurity().getPrincipal())
                || !lease.readId().equals(attempt.getQueryOrJobId())
                || !lease.ownerId().equals(owner.getOwnerId())
                || !lease.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || lease.ownerFence() != owner.getFencingToken()) {
            throw new IllegalStateException(
                    "Original read proof differs from its current durable Dataset snapshot lease");
        }
        return lease;
    }

    private CompletionStage<QueryDispatchOutcome> dispatchHistoryStage(QueryStateMachine state,
            TrainingDatasetStatementService.RetainedHistoryRead history, ReadRequest lease,
            Optional<DatasetPhysicalSplitPlan.Checkpoint> from,
            AtomicReference<HistoryAdmission> openedStage) {
        if (!state.tryTransition(QueryState.PLANNING)) return cancelled();
        var read = history.read();
        // A supplied stage checkpoint belongs to an already sealed history, never to first observation.
        var resumed = from.map(cursor -> {
            statements.checkPreparingHistory(lease, clock);
            return statements.reopenHistoryManifest(history, clock, cursor.planSha256());
        });
        var planner = historyPlanner(history.descriptor());
        var role = requireHistoryRole();
        var grant = role.grant();
        var placement = workerPlacement.get().bindStagePlacement(read.session().tenantId());
        var worker = selectPageCandidate(placement, read.session().tenantId(), grant.physicalReadBytes(),
                role::supports, candidate -> candidate.workerExecutionIdentity() != null,
                resource -> resource.getNativeMemoryBytes() >= grant.nativeMemoryBytes());
        var target = new RealtimeEventHistoryAuthority.HistoryReadTarget(worker.workerId(),
                worker.workerExecutionIdentity().toProto(), worker.capabilityInventory());
        var admitted = recheckPageWorker(placement, worker, grant.physicalReadBytes()).grant();
        if (admitted.getNativeMemoryBytes() < grant.nativeMemoryBytes()) {
            throw new IllegalStateException("Original retained event stage exceeds its current Worker memory grant");
        }
        var plan = resumed.orElseGet(() ->
                statements.prepareHistoryManifest(history, lease, planner, grant, target, clock));
        var member = plan.requireMember(from);
        if (resumed.isPresent()) statements.checkPreparingHistory(lease, clock);
        var stage = member.descriptor();
        var split = stage.split();
        long bytes = DatasetRealtimeHistoryManifest.readBytes(split);
        if (bytes > grant.physicalReadBytes()) {
            throw new IllegalStateException("Original retained event stage exceeds its explicit read budget");
        }
        var selected = new DatasetPhysicalSplitPlan.Checkpoint(plan.manifest().sha256(), member.id(), -1);
        var admission = new HistoryAdmission(selected, NativeRealtimeHistoryReadCodec.indexProgress(split));
        if (!openedStage.compareAndSet(null, admission)) {
            throw new IllegalStateException("Repeated history read stage");
        }
        read.validateOwner().accept(read.members().get(0).hold());
        var currentGrant = recheckPageWorker(placement, worker, grant.physicalReadBytes()).grant();
        if (currentGrant.getNativeMemoryBytes() < grant.nativeMemoryBytes()) {
            throw new IllegalStateException("Original retained event stage no longer fits the current Worker grant");
        }
        var exact = DatasetReadPageTasks.realtimeHistory(read.session(), read.relation().planBytes(), split,
                plan.manifest().sha256(), bytes,
                currentGrant.toBuilder().setObjectStoreReadBytes(grant.physicalReadBytes()).build(), lease,
                read.relation().stageGraph().stages().get(0).resultColumnTypes(), clock.instant());
        return issuePhysicalPage(state, lease, worker, exact, Optional.of(stage));
    }

    private <T> CompletionStage<T> openRetainedSnapshot(Key key, String manifestSha256,
            QuerySession caller, String label, RetainedReadDispatch dispatch,
            BiFunction<OpenedSnapshot, ReadRequest, T> receipt) {
        return openRetainedSnapshot(key, manifestSha256, caller, label,
                session -> statements.snapshotRead(key, session, manifestSha256), dispatch, receipt);
    }

    private <T> CompletionStage<T> openRetainedSnapshot(Key key, String manifestSha256,
            QuerySession caller, String label,
            Function<QuerySession, TrainingDatasetStatementService.SnapshotRead> bind,
            RetainedReadDispatch dispatch,
            BiFunction<OpenedSnapshot, ReadRequest, T> receipt) {
        return openRetainedSnapshot(key,manifestSha256,caller,label,bind,dispatch,receipt,Optional.empty());
    }

    private <T> CompletionStage<T> openRetainedSnapshot(Key key,String manifestSha256,QuerySession caller,String label,
            Function<QuerySession, TrainingDatasetStatementService.SnapshotRead> bind,RetainedReadDispatch dispatch,
            BiFunction<OpenedSnapshot,ReadRequest,T> receipt,Optional<String> selectedField) {
        return openRetainedSnapshot(key,manifestSha256,caller,label,bind,dispatch,receipt,selectedField,submitRead,false);
    }
    private <T> CompletionStage<T> openRetainedSnapshot(Key key,String manifestSha256,QuerySession caller,String label,
            Function<QuerySession, TrainingDatasetStatementService.SnapshotRead> bind,RetainedReadDispatch dispatch,
            BiFunction<OpenedSnapshot,ReadRequest,T> receipt,Optional<String> selectedField,ReadSubmitter original) {
        return openRetainedSnapshot(key,manifestSha256,caller,label,bind,dispatch,receipt,selectedField,original,false);
    }
    private <T> CompletionStage<T> openRetainedSnapshot(Key key,String manifestSha256,QuerySession caller,String label,
            Function<QuerySession, TrainingDatasetStatementService.SnapshotRead> bind,RetainedReadDispatch dispatch,
            BiFunction<OpenedSnapshot,ReadRequest,T> receipt,Optional<String> selectedField,ReadSubmitter original, boolean ordinarySnapshot) {
        requireSnapshotIdentity(key, manifestSha256, caller);
        String readId = UUID.randomUUID().toString();
        return original.submit(readId, label, caller.withQueryId(readId),
                (state, session) -> dispatchRetainedSnapshot(key, manifestSha256, state, session, bind, dispatch,selectedField, ordinarySnapshot))
                .thenApply(result -> {
                    if (!readId.equals(result.queryId()) || result.resultDisposition() != ResultDisposition.STREAM
                            || result.resultEndpoint() == null || result.state() == QueryState.FAILED
                            || result.state() == QueryState.CANCELLED) {
                        throw new IllegalStateException("Dataset snapshot did not establish an ordinary query result");
                    }
                    // Ordinary SQL publishes its Flight endpoint before the DAG finishes. Activate
                    // the exact prepared lease under its execution fence before returning that endpoint.
                    var pending = localReads.get(readId);
                    if (pending == null) throw new IllegalStateException("Dataset snapshot read is no longer local");
                    var request = pending.request;
                    if (request.strategy() != TrainingDatasetReadStrategy.SNAPSHOT || !request.key().equals(key)
                            || !request.principal().equals(caller.userIdentity().principal())
                            || request.derivedReadBinding().filter(binding -> !binding.subjectSha256().equals(
                                    org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority.subjectSha256(
                                            caller.userIdentity()))).isPresent()
                            || !Sha256Digests.equalSha256(request.manifestSha256(), manifestSha256)
                            || !statements.activateReadLease(request, clock.instant())) {
                        throw new IllegalStateException("Dataset snapshot read lost its exact admission");
                    }
                    if (pending.directResult != null) requireHeldDirectResult(pending, result.resultEndpoint());
                    return receipt.apply(new OpenedSnapshot(manifestSha256, readId, result.resultEndpoint(),
                            request.expiresAt().toEpochMilli()), request);
                }).whenComplete((result, failure) -> {
                    if (failure != null) ResourceCloser.closeAll(failure, () -> cancelRead.accept(readId));
                });
    }

    private static void requireSnapshotIdentity(Key key, String manifestSha256, QuerySession caller) {
        if (!key.id().tenantId().equals(caller.tenantId()) || !Sha256Digests.isSha256Hex(manifestSha256)) {
            throw new IllegalArgumentException("Invalid Dataset snapshot read identity");
        }
    }

    private CompletionStage<QueryDispatchOutcome> dispatchRetainedSnapshot(Key key, String manifestSha256,
            QueryStateMachine state, QuerySession session,
            Function<QuerySession, TrainingDatasetStatementService.SnapshotRead> bind, RetainedReadDispatch dispatch, Optional<String> selectedField, boolean ordinarySnapshot) {
        var operation = enterReadOperation.apply(session.queryId());
        try {
            var anchor = state.journalGrant();
            if (anchor == null || !state.hasJournalOwnership() || !anchor.executionId().equals(session.queryId())) {
                throw new IllegalStateException("Dataset snapshot read requires an admitted query owner");
            }
            Runnable owner = () -> {
                if (!state.hasJournalOwnership() || state.isTerminal()
                        || session.queryAuthority().map(lifetime -> lifetime.isClosed()).orElse(true)) {
                    throw new IllegalStateException("Derived snapshot read lost its original query owner");
                }
            };
            owner.run();
            var enrollment = ordinarySnapshot ? statements.ordinarySnapshotEnrollment(key, session, manifestSha256)
                    : Optional.<TrainingDatasetStatementService.SnapshotEnrollment>empty();
            var before = enrollment.isPresent() ? null : bind.apply(session);
            var version = enrollment.isPresent() ? enrollment.orElseThrow().version() : before.version();
            var intent = enrollment.isPresent() ? version.intent().orElseThrow() : before.intent();
            var ancestry = enrollment.isPresent() ? enrollment.orElseThrow().ancestry()
                    : statements.currentDerivedReadAuthority(before, session, owner);
            Instant now = clock.instant();
            Instant expires = Instant.ofEpochMilli(Math.min(now.plus(timeout).toEpochMilli(),
                    Math.min(anchor.expiresAt().toEpochMilli(), version.definition().retentionUntil().toEpochMilli())));
            var columns=version.definition().columns();
            if(selectedField.isPresent()){
                if(!columns.contains(selectedField.orElseThrow()))throw new SecurityException("Field is outside the original Dataset projection");
                columns=List.of(selectedField.orElseThrow());
            }
            var originalRequest = ReadRequest.snapshot(key, manifestSha256, session.userIdentity().principal(),
                    session.queryId(), columns, anchor.ownerId(),
                    anchor.ownerIncarnation(), anchor.fencingToken(), expires);
            var request = ancestry.map(originalRequest::withDerivedReadBinding).orElse(originalRequest);
            var pending = new PendingRead(request);
            if (localReads.putIfAbsent(session.queryId(), pending) != null) {
                throw new IllegalStateException("Dataset snapshot read identity was already issued");
            }
            if (state.isTerminal()) throw new IllegalStateException("Dataset snapshot read was cancelled");
            var lease = ancestry.isPresent()
                    ? statements.prepareDerivedReadLease(request, intent, session.userIdentity(),
                            ancestry.orElseThrow(), now)
                    : statements.prepareReadLease(request, intent, now);
            if (lease.state() != TrainingDatasetReadState.PREPARING || !lease.request().equals(request)) {
                throw new IllegalStateException("Dataset snapshot read preparation differs from exact query owner");
            }
            owner.run();
            var read = before != null ? before : bind.apply(session);
            if (enrollment.isPresent() && (!version.equals(read.version()) || !intent.equals(read.intent())
                    || !ancestry.equals(statements.currentDerivedReadAuthority(read, session, owner)))) {
                throw new SecurityException("The original Dataset publication changed after read enrollment");
            }
            owner.run();
            // Both SQL and the private one-member Native page share the exact retained read lease.
            return dispatch.dispatch(state, read, request)
                    .whenComplete((result, failure) -> ResourceCloser.closeAll(failure, operation::close));
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, operation::close);
            throw failure;
        }
    }

    private CompletionStage<QueryDispatchOutcome> dispatchQualificationPage(QueryStateMachine state,
            TrainingDatasetStatementService.SnapshotRead read, ReadRequest lease,
            DatasetPhysicalSplitPlan.Checkpoint from, int maxRows, PhysicalLocatorPagePlan.Projection projection,
            Consumer<PhysicalPageScope> admittedScope, boolean publicSupply) {
        if (publicSupply) requirePublicPhysical(read);
        if (read.members().size() > 1) {
            return dispatchVectorPage(state, read, lease, from, maxRows, projection, admittedScope, publicSupply);
        }
        return switch (TrainingDatasetStatementService.locatorDomain(read)) {
            case OBJECT_REVISION -> dispatchPhysicalPage(
                    state, read, lease, from, maxRows, projection, admittedScope, publicSupply);
            case MANIFEST_PARTITION -> dispatchNativePartitionPage(
                    state, read, lease, from, maxRows, projection, admittedScope, publicSupply);
        };
    }

    private CompletionStage<QueryDispatchOutcome> dispatchVectorPage(QueryStateMachine state,
            TrainingDatasetStatementService.SnapshotRead read, ReadRequest lease,
            DatasetPhysicalSplitPlan.Checkpoint from, int maxRows, PhysicalLocatorPagePlan.Projection projection,
            Consumer<PhysicalPageScope> admittedScope, boolean publicSupply) {
        if (!state.tryTransition(QueryState.PLANNING)) return cancelled();
        var plan = statements.vectorManifest(read, Optional.of(from.planSha256()));
        var page = plan.preparePage(from, maxRows, projection.columns(), lease.expiresAt(), nativeReadReceipts);
        admittedScope.accept(PhysicalPageScope.of(lease, read.version().definition().outputSchemaSha256(),
                page.from(), maxRows, projection.columns()));
        var selector = workerPlacement.get().bindStagePlacement(read.session().tenantId());
        var placement = selectPageWorker(selector, read.session().tenantId(),
                page.objectBytes(), publicSupply ? statements.servingPolicy()::supports
                        : PhysicalLocatorPagePlan::supportsPage);
        var logicalTypes = projection.logicalTypes(read.relation().stageGraph().stages().get(0).resultColumnTypes());
        var task = DatasetReadPageTasks.vector(read.session(), page, placement.grant(), lease, logicalTypes,
                clock.instant());
        return issuePhysicalPage(state, lease, placement.worker(), task);
    }

    private CompletionStage<QueryDispatchOutcome> dispatchPhysicalPage(QueryStateMachine state,
            TrainingDatasetStatementService.SnapshotRead read, ReadRequest lease,
            DatasetPhysicalSplitPlan.Checkpoint from, int maxRows, PhysicalLocatorPagePlan.Projection projection,
            Consumer<PhysicalPageScope> admittedScope, boolean publicSupply) {
        if (!state.tryTransition(QueryState.PLANNING)) return cancelled();
        var plan = statements.physicalManifest(read, Optional.of(from.planSha256()));
        var page = plan.preparePage(from, read.relation(), maxRows, projection.columns());
        admittedScope.accept(PhysicalPageScope.of(lease, read.version().definition().outputSchemaSha256(),
                page.from(), maxRows, projection.columns()));
        var selector = workerPlacement.get().bindStagePlacement(read.session().tenantId());
        var placement = selectPageWorker(selector, read.session().tenantId(),
                page.member().file().revision().sizeBytes(), publicSupply
                        ? statements.servingPolicy()::supportsSingleton : PhysicalLocatorPagePlan::supportsPage);
        var worker = placement.worker();
        var grant = placement.grant();
        var logicalTypes = projection.logicalTypes(read.relation().stageGraph().stages().get(0).resultColumnTypes());
        var exact = DatasetReadPageTasks.wholeObject(read.session(), page, grant, lease, logicalTypes, clock.instant());
        return issuePhysicalPage(state, lease, worker, exact);
    }

    private CompletionStage<QueryDispatchOutcome> dispatchOssTensorSnapshot(QueryStateMachine state,
            TrainingDatasetStatementService.SnapshotRead read, ReadRequest lease) {
        if (!state.tryTransition(QueryState.PLANNING)) return cancelled();
        var role = statements.requirePublicOssTensor();
        var plan = statements.partitionManifest(read, Optional.empty());
        var target = plan.worker().orElseThrow();
        var selector = workerPlacement.get().bindStagePlacement(read.session().tenantId());
        long minimum = plan.empty() ? 0 : 1;
        var worker = selectPageCandidate(selector, read.session().tenantId(), minimum,
                inventory -> Sha256Digests.matchesSha256(inventory.toByteArray(), role.nativeInventorySha256()),
                candidate -> matchesRetainedWorker(candidate, target));
        var offered = recheckPageWorker(selector, worker, minimum).grant();
        var data = plan.prepareTensor(lease.expiresAt(), offered.getObjectStoreReadBytes(), role, nativeReadReceipts);
        if (!data.worker().equals(target)) throw new IllegalStateException("Original OSS tensor Worker changed");
        var grant = recheckPageWorker(selector, worker, data.objectBytes()).grant().toBuilder()
                .setObjectStoreReadBytes(data.objectBytes()).setShuffleSendBytes(0).setShuffleReceiveBytes(0).build();
        read.members().forEach(member -> read.validateOwner().accept(member.hold()));
        statements.checkSnapshotRead(lease, clock.instant());
        var task = DatasetReadPageTasks.ossTensor(read.session(), data, role, grant, lease,
                read.relation().stageGraph().stages().get(0).resultColumnTypes(), clock.instant());
        return issuePhysicalPage(state, lease, worker, task, () -> {
            if (data.splits().isEmpty()) {
                DatasetReadLineage.bindEmptyTensor(state, task.taskRequest(), data);
            } else {
                DatasetReadLineage.bindTensor(state, task.taskRequest());
            }
        }, () -> {
            statements.checkSnapshotRead(lease, clock.instant());
            read.members().forEach(member -> read.validateOwner().accept(member.hold()));
            recheckPageWorker(selector, worker, data.objectBytes());
        });
    }

    private CompletionStage<QueryDispatchOutcome> dispatchNativePartitionPage(QueryStateMachine state,
            TrainingDatasetStatementService.SnapshotRead read, ReadRequest lease,
            DatasetPhysicalSplitPlan.Checkpoint from, int maxRows, PhysicalLocatorPagePlan.Projection projection,
            Consumer<PhysicalPageScope> admittedScope, boolean publicSupply) {
        if (!state.tryTransition(QueryState.PLANNING)) return cancelled();
        var plan = statements.partitionManifest(read, Optional.of(from.planSha256()));
        var page = plan.preparePage(from, maxRows, projection.columns(), lease.expiresAt(), nativeReadReceipts);
        admittedScope.accept(PhysicalPageScope.of(lease, read.version().definition().outputSchemaSha256(),
                page.from(), maxRows, projection.columns()));
        var selector = workerPlacement.get().bindStagePlacement(read.session().tenantId());
        java.util.function.Predicate<CapabilityInventory> inventory = publicSupply
                ? statements.servingPolicy()::supportsSingleton : PhysicalLocatorPagePlan::supportsPage;
        var placement = plan.worker().map(target -> {
            var exactWorker = selectPageCandidate(selector, read.session().tenantId(), page.exactObjectBytes(),
                    inventory, candidate -> matchesRetainedWorker(candidate, target));
            return recheckPageWorker(selector, exactWorker, page.exactObjectBytes());
        }).orElseGet(() -> selectPageWorker(selector, read.session().tenantId(),
                page.exactObjectBytes(), inventory));
        var logicalTypes = projection.logicalTypes(read.relation().stageGraph().stages().get(0).resultColumnTypes());
        var exact = DatasetReadPageTasks.nativePartition(read.session(), page, placement.grant(),
                lease, logicalTypes, clock.instant());
        return issuePhysicalPage(state, lease, placement.worker(), exact);
    }

    private CompletionStage<QueryDispatchOutcome> issuePhysicalPage(QueryStateMachine state,
            ReadRequest lease, WorkerInfo worker, SubmitTaskRequest exact) {
        return issuePhysicalPage(state, lease, worker, exact, Optional.empty());
    }

    private CompletionStage<QueryDispatchOutcome> issuePhysicalPage(QueryStateMachine state,
            ReadRequest lease, WorkerInfo worker, SubmitTaskRequest exact,
            Optional<DatasetRealtimeHistoryManifest.Stage> historyStage) {
        return issuePhysicalPage(state, lease, worker, exact, () -> {
            if (historyStage.isPresent()) {
                DatasetReadLineage.bindRetainedHistory(state, exact.taskRequest(), historyStage.orElseThrow());
            } else {
                DatasetReadLineage.bindPhysical(state, exact.taskRequest());
            }
        });
    }

    private CompletionStage<QueryDispatchOutcome> issuePhysicalPage(QueryStateMachine state,
            ReadRequest lease, WorkerInfo worker, SubmitTaskRequest exact, Runnable bindLineage) {
        return issuePhysicalPage(state, lease, worker, exact, bindLineage, () -> {});
    }

    private CompletionStage<QueryDispatchOutcome> issuePhysicalPage(QueryStateMachine state,
            ReadRequest lease, WorkerInfo worker, SubmitTaskRequest exact, Runnable bindLineage,
            Runnable requireCurrent) {
        if (!state.tryTransition(QueryState.SCHEDULING)) return cancelled();
        bindLineage.run();
        state.markReadOnlyTaskExecution();
        state.requireStreamResultBeforeFinish();
        var dispatcher = taskDispatch.get();
        var partitions = new StagePartitionDispatcher(dispatcher, dispatchCanceller, bound -> {
            CanonicalTaskRequests.validateForAdmission(bound.taskRequest());
            return bound;
        }, journal);
        var issued = partitions.dispatch(exact, worker, bound -> {
            requireCurrent.run();
            var prepared = statements.readLeaseByExecution(lease.readId()).orElseThrow();
            if (state.isTerminal() || !lease.expiresAt().isAfter(clock.instant())
                    || prepared.state() != TrainingDatasetReadState.PREPARING || !prepared.request().equals(lease)) {
                throw new IllegalStateException("Dataset physical read no longer admits a Worker task");
            }
        });
        return issued.acknowledgement().thenApply(ack -> admitDirectResult(state, localReads.get(lease.readId()),
                issued.request(), worker, ack, false));
    }

    private QueryDispatchOutcome admitDirectResult(QueryStateMachine state, PendingRead pending,
            SubmitTaskRequest issued, WorkerInfo worker, DispatchResult ack, boolean activateMaterialized) {
        var result = DirectReadResult.require(issued, worker, ack);
        var outcome = result.admit(state,
                () -> heldDirectResult(pending, result, result.endpoint()),
                () -> !activateMaterialized || statements.activateReadLease(pending.request, clock.instant()));
        pending.directResult = result;
        return outcome;
    }

    private void requireHeldDirectResult(PendingRead pending, ResultEndpoint endpoint) {
        var result = pending == null ? null : pending.directResult;
        if (result == null || !heldDirectResult(pending, result, endpoint)) {
            throw new IllegalStateException("Dataset receipt lost its original Flight result");
        }
    }

    private boolean heldDirectResult(PendingRead pending, DirectReadResult result, ResultEndpoint endpoint) {
        Instant now = clock.instant();
        return pending != null && pending.request.expiresAt().isAfter(now)
                && result.stillHeld(endpoint, retainsDirectReadResult, now);
    }

    private static void settleDirectResultState(QueryStateMachine state) {
        // An exact Native FINISHED report can precede the submission ACK.
        // It settles logical execution, not the independently retained Flight buffer.
        state.tryTransition(QueryState.RUNNING);
        var status = state.status();
        requireDirectResultState(status);
        if (status.state() == QueryState.SCHEDULING) {
            throw new IllegalStateException("Dataset read lost its running ownership");
        }
    }

    private static void requireDirectResultState(QueryStateMachine.Status status) {
        switch (status.state()) {
            case SCHEDULING, RUNNING, FINISHING, FINISHED -> {
                if (!status.drained() && status.disposition() != ResultDisposition.NONE) return;
            }
            default -> { }
        }
        throw new IllegalStateException("Dataset read is no longer available for a Flight receipt");
    }

    private CompletionStage<QueryDispatchOutcome> dispatch(Range range, QueryStateMachine state,
            QuerySession session, MaterializedReadAdmission admission) {
        String readId = session.queryId();
        var operation = enterReadOperation.apply(readId);
        try {
            return dispatchOwned(range, state, session, admission).whenComplete((result, failure) ->
                    ResourceCloser.closeAll(failure, operation::close));
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, operation::close);
            throw failure;
        }
    }

    private CompletionStage<QueryDispatchOutcome> dispatchOwned(
            Range range, QueryStateMachine state, QuerySession session, MaterializedReadAdmission admission) {
        var anchor = state.journalGrant();
        if (anchor == null || !state.hasJournalOwnership() || !anchor.executionId().equals(session.queryId())) {
            throw new IllegalStateException("Training read requires an admitted durable execution owner");
        }
        if (!state.tryTransition(QueryState.PLANNING)) return cancelled();
        var publication = statements.publishedPage(range.key(session.tenantId()), session, range.manifestSha256(),
                range.start(), range.stop(), TrainingDatasetReadPlan.MAX_PAGE_OBJECT_BYTES,
                TrainingDatasetReadPlan.MAX_PAGE_OBJECTS, admission);
        var plan = TrainingDatasetReadPlan.create(publication, session.queryId(),
                range.start(), range.stop(), range.columns(), admission);
        var selector = workerPlacement.get().bindStagePlacement(session.tenantId());
        // Require the actual Native-configured cache ceiling in its admitted
        // immutable inventory. This is not free bytes or a reservation; Worker
        // runtime cache admission remains authoritative under concurrent reads.
        var placement = selectPageWorker(selector, session.tenantId(), plan.objectBytes(),
                inventory -> canReadPage(inventory, plan.objectBytes())
                        && (publication.logicalTypes().isEmpty() || WorkerCapabilityMatcher.supports(inventory,
                                BuiltInCapabilityCatalog.tabularExportTypedVectorPlanRef(),
                                BuiltInCapabilityCatalog.tabularExportFormat()))
                        && publication.qualifiedNativeInventory().map(digest ->
                                Sha256Digests.matchesSha256(inventory.toByteArray(), digest)).orElse(true),
                candidate -> publication.typedOssWorkers().isEmpty()
                        || publication.typedOssWorkers().contains(candidate.workerId()));
        var worker = placement.worker();
        var grant = placement.grant().toBuilder().setObjectStoreReadBytes(plan.objectBytes()).build();
        Instant now = clock.instant();
        Instant expires = Instant.ofEpochMilli(Math.min(now.plus(timeout).toEpochMilli(),
                Math.min(anchor.expiresAt().toEpochMilli(),
                        publication.version().definition().retentionUntil().toEpochMilli())));
        var leaseRequest = new ReadRequest(range.key(session.tenantId()), range.manifestSha256(),
                session.userIdentity().principal(), session.queryId(), range.start(), range.stop(), range.columns(),
                worker.workerId(), worker.workerExecutionIdentity().incarnationId(), anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken(), expires);
        var pendingRead = new PendingRead(leaseRequest);
        var request = TaskRequestFactory.buildLeafTaskRequest(new TaskRequestFactory.LeafTask(
                new StageExecutionContext.Live(session), new TaskRequestFactory.FrozenStagePlan(plan.bytes()),
                new TaskStage(0, TaskPurpose.OUTPUT), 0, grant, List.of(), null, List.of(),
                new StageTaskDeadline(expires.toEpochMilli(), now), TaskAttemptDescriptor.of(1, 0),
                List.of(), null, plan.projectedLogicalTypes()));
        var canonical = request.taskRequest();
        var exact = request.withBoundTask(canonical.toBuilder().setAttempt(canonical.getAttempt().toBuilder()
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                        .setOwnerIncarnation(anchor.ownerIncarnation())
                        .setFencingToken(anchor.fencingToken()))).build());
        if (!state.tryTransition(QueryState.SCHEDULING)) return cancelled();
        DatasetReadLineage.bindMaterialized(state, publication.version().definition().key(),
                publication.version().readManifestSha256().orElseThrow());
        state.markReadOnlyTaskExecution();
        state.requireStreamResultBeforeFinish();
        var dispatcher = taskDispatch.get();
        var partitions = new StagePartitionDispatcher(dispatcher,
                dispatchCanceller, bound -> {
                    CanonicalTaskRequests.validateForAdmission(bound.taskRequest());
                    return bound;
                }, facts -> {
                    // Register the drain observer before entering the immutable
                    // task issuance. A concurrent cancel can seal that attempt even
                    // before the read-lease transaction starts.
                    journal.accept(facts);
                    if (localReads.putIfAbsent(session.queryId(), pendingRead) != null) {
                        throw new IllegalStateException("Training read identity was already issued");
                    }
                });
        var issued = partitions.dispatch(exact, worker, bound -> {
            // Entering issuance commits the obligation to collect a real Worker
            // drain proof, including failure or uncertainty during lease creation.
            // The lock orders a concurrent early cancellation's proof against the
            // transaction: a sealed read can never be newly prepared afterward.
            synchronized (pendingRead) {
                if (pendingRead.drained || state.isTerminal()) {
                    throw new IllegalStateException("Training read was sealed before its lease");
                }
                var intent = publication.version().intent().orElseThrow();
                var prepared = admission == MaterializedReadAdmission.QUALIFICATION
                        ? statements.prepareQualificationReadLease(leaseRequest, intent, clock.instant())
                        : statements.prepareReadLease(leaseRequest, intent, clock.instant());
                if (prepared.state() != TrainingDatasetReadState.PREPARING || !prepared.request().equals(leaseRequest)
                        || !prepared.generation().equals(publication.manifest().generation())) {
                    throw new IllegalStateException("Training read preparation differs from exact issued authority");
                }
            }
        });
        return issued.acknowledgement().thenApply(ack ->
                admitDirectResult(state, pendingRead, issued.request(), worker, ack, true));
    }

    record PageWorker(WorkerInfo worker, StageResourceGrant grant) {}

    static PageWorker selectPageWorker(WorkerSelector selector, String tenant, long objectBytes,
            Predicate<CapabilityInventory> supportsPage) {
        return selectPageWorker(selector, tenant, objectBytes, supportsPage, candidate -> true);
    }

    private static PageWorker selectPageWorker(WorkerSelector selector, String tenant, long objectBytes,
            Predicate<CapabilityInventory> supportsPage, Predicate<WorkerInfo> eligible) {
        var worker = selectPageCandidate(selector, tenant, objectBytes, supportsPage, eligible);
        try {
            return recheckPageWorker(selector, worker, objectBytes);
        } catch (NoAvailableWorkerException departed) {
            // No Worker task has been issued. Give the same bounded page one
            // opportunity to use another qualified live incarnation.
            try {
                var replacement = selectPageCandidate(selector, tenant, objectBytes, supportsPage,
                        candidate -> eligible.test(candidate) && !sameWorkerIncarnation(worker, candidate));
                return recheckPageWorker(selector, replacement, objectBytes);
            } catch (NoAvailableWorkerException unavailable) {
                if (unavailable != departed) departed.addSuppressed(unavailable);
                throw departed;
            }
        }
    }

    private static WorkerInfo selectPageCandidate(WorkerSelector selector, String tenant, long objectBytes,
            Predicate<CapabilityInventory> supportsPage, Predicate<WorkerInfo> available) {
        return selectPageCandidate(selector, tenant, objectBytes, supportsPage, available, ignored -> true);
    }

    static WorkerInfo selectPageCandidate(WorkerSelector selector, String tenant, long objectBytes,
            Predicate<CapabilityInventory> supportsPage, Predicate<WorkerInfo> available,
            Predicate<org.pangrova.protocol.v2.StageResourceGrant> supportsGrant) {
        return selector.selectMatching(tenant, candidate -> {
            if (!available.test(candidate) || !supportsPage.test(candidate.capabilityInventory())) return false;
            try {
                var grant = selector.computeResourceLimit(1, 1, candidate);
                return DatasetReadPageTasks.fitsPage(grant, objectBytes) && supportsGrant.test(grant);
            } catch (NoAvailableWorkerException departed) {
                // The active-worker listing and live grant are separate observations.
                return false;
            }
        });
    }

    private static boolean matchesRetainedWorker(WorkerInfo worker,
            org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker target) {
        var identity = worker.workerExecutionIdentity();
        return identity != null && worker.workerId().equals(target.workerId())
                && identity.admissionDomainId().equals(target.admissionDomainId())
                && identity.incarnationId().equals(target.incarnationId())
                && org.pangrova.common.crypto.Sha256Digests.matchesSha256(
                        worker.capabilityInventory().toByteArray(), target.inventorySha256());
    }

    private static boolean sameWorkerIncarnation(WorkerInfo first, WorkerInfo second) {
        return first.workerId().equals(second.workerId())
                && Objects.equals(first.workerExecutionIdentity(), second.workerExecutionIdentity());
    }

    private static PageWorker recheckPageWorker(WorkerSelector selector, WorkerInfo worker, long objectBytes) {
        // Filtering is not a reservation. Recheck the exact selected incarnation before issuing work.
        var grant = selector.computeResourceLimit(1, 1, worker);
        if (!DatasetReadPageTasks.fitsPage(grant, objectBytes)) {
            throw new NoAvailableWorkerException("Dataset page no longer fits the selected Worker's resource grant");
        }
        return new PageWorker(worker, grant.toBuilder().setCpuSlots(1).setObjectStoreWriteBytes(0).build());
    }

    static boolean canReadPage(CapabilityInventory inventory, long requiredBytes) {
        return requiredBytes > 0 && inventory.getImmutableArtifactCacheCapacityBytes() >= requiredBytes
                && WorkerCapabilityMatcher.supports(inventory,
                        BuiltInCapabilityCatalog.tabularExportPlanRef(), BuiltInCapabilityCatalog.tabularExportFormat())
                && WorkerCapabilityMatcher.supports(inventory,
                        BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef(), null);
    }

    private static CompletionStage<QueryDispatchOutcome> cancelled() {
        return CompletableFuture.failedFuture(new IllegalStateException("Training read cancelled before dispatch"));
    }

    /** Persists close intent; only an exact physical drain proof releases the read lease. */
    public void close(String tenant, String readId, String principal) {
        statements.closeReadLease(tenant, readId, principal, clock.instant())
                .filter(lease -> lease.state() != TrainingDatasetReadState.DRAINED)
                .ifPresent(this::closeReadLease);
    }

    private void closeReadLease(ReadLease lease) {
        String readId = lease.request().readId();
        cancelRead.accept(readId);
        var pending = localReads.get(readId);
        var result = pending == null ? null : pending.directResult;
        if (result != null) result.releaseIfClosed(lease, pending.request, finishedRead, releaseDirectReadResult);
    }

    /** Observes local close intents and recovers durable retired reads after coordinator loss. */
    public void pollCloseRequests() {
        statements.reconcileReadLeases(readReconciler, localReads, pending -> pending.request,
                queryRetired, cancelRead, this::closeReadLease, clock);
    }

    private void localDrained(TaskReport report) {
        var pending = localReads.get(report.getAttempt().getQueryOrJobId());
        if (pending == null || pending.request.strategy() == TrainingDatasetReadStrategy.SNAPSHOT) return;
        synchronized (pending) {
            var request = pending.request;
            verifyDrain(request, report);
            // The store serializes the original physical release against lease admission.
            statements.acknowledgeReadDrain(request, report, clock.instant());
            pending.drained = true;
            localReads.remove(request.readId(), pending);
        }
    }

    /** The recovery poll calls this only after validating the original exact task admission seal. */
    public void recoveredDrained(TaskReport report) {
        var lease = statements.readLeaseByExecution(report.getAttempt().getQueryOrJobId());
        lease.filter(value -> value.request().strategy() == TrainingDatasetReadStrategy.MATERIALIZED)
                .ifPresent(value -> recordDrained(value.request(), report));
    }

    private void recordDrained(ReadRequest request, TaskReport report) {
        verifyDrain(request, report);
        if (!statements.acknowledgeReadDrain(request, report, clock.instant())) {
            throw new IllegalStateException("Exact training read drain was not persisted");
        }
    }

    static void verifyDrain(ReadRequest request, TaskReport report) {
        var attempt = report.getAttempt();
        if (!request.readId().equals(attempt.getQueryOrJobId())
                || !request.workerIncarnation().equals(attempt.getWorkerExecutionIdentity().getIncarnationId())
                || request.ownerFence() != attempt.getExecutionOwner().getFencingToken()
                || !request.ownerId().equals(attempt.getExecutionOwner().getOwnerId())
                || !request.ownerIncarnation().equals(attempt.getExecutionOwner().getOwnerIncarnation())
                || attempt.getStageId() != 0 || attempt.getPartitionId() != 0 || attempt.getAttemptId() != 0
                || attempt.getPlanEpoch() != 1
                || attempt.getFencingToken() != TaskAttemptDescriptor.of(1, 0).fencingToken()
                || !nativeDrain(report.getExecutionDrainState())) {
            throw new IllegalStateException("Training read drain differs from exact issued authority");
        }
    }

    private static boolean nativeDrain(ExecutionDrainState state) {
        return state == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                || state == ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER
                || state == ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_INCARNATION_RETIRED;
    }
}
