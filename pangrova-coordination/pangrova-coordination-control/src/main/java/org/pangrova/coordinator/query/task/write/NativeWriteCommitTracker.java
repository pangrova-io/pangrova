package org.pangrova.coordinator.query.task.write;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.StatementAuthorityBinding;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.common.file.CopyFileCommitClaim;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Tracks commit metadata fragments from native write tasks per query.
 *
 * <p>When native DML (DELETE/UPDATE/MERGE) is dispatched to workers, each worker
 * produces commit metadata via {@code NativeWriteExecutor.commitWrite()}. The
 * coordinator collects these fragments as task status reports arrive, then
 * aggregates them for a single atomic catalog commit via
 * {@code ConnectorMetadata.finishDistributedWrite()}.</p>
 *
 * <p>Concurrency strategy: ConcurrentHashMap for per-query entries; each
 * {@link WriteCommitState} uses synchronized access for fragment collection
 * to ensure thread-safe aggregation from concurrent task status reports.</p>
 */
@ThreadSafe
public class NativeWriteCommitTracker {

    private static final Logger LOG = LoggerFactory.getLogger(NativeWriteCommitTracker.class);

    /** Default stale entry timeout: 30 minutes with no fragment updates. */
    private static final long DEFAULT_STALE_TIMEOUT_MS = 30L * 60 * 1000;

    private final ConcurrentHashMap<String, ReservationEntry> reservations =
            new ConcurrentHashMap<>();
    private final long staleTimeoutMs;
    private final Optional<ManagedInsertAuthority> inserts;

    /** Dedicated SQL hosts receive no catalog-registry write authority. */
    public NativeWriteCommitTracker(ManagedInsertAuthority inserts) {
        staleTimeoutMs = DEFAULT_STALE_TIMEOUT_MS;
        this.inserts = Optional.of(inserts);
    }

    public Optional<ManagedInsertAuthority> managedInserts() { return inserts; }

    /** Return only the authority which allocated this particular elected output. */
    public ManagedInsertAuthority.Approval managedApproval(String queryId, WriteCommitState state) {
        var entry = reservations.get(queryId);
        if (state == null || entry == null || entry.cancelled || completedState(entry) != state
                || entry.approval == null) {
            throw new SecurityException("Missing or replaced managed INSERT approval");
        }
        var current = entry.approval.requireCurrent();
        if (entry.cancelled || reservations.get(queryId) != entry) {
            throw new SecurityException("Managed INSERT approval expired during verification");
        }
        return current;
    }

    public NativeWriteCommitTracker() {
        this(DEFAULT_STALE_TIMEOUT_MS);
    }

    public NativeWriteCommitTracker(long staleTimeoutMs) {
        this.inserts = Optional.empty();
        this.staleTimeoutMs = staleTimeoutMs > 0 ? staleTimeoutMs : DEFAULT_STALE_TIMEOUT_MS;
    }

    /** Elects one allocator without performing SDK I/O under a map or monitor lock. */
    public WriteReservation reserveWriteContext(String queryId, Optional<SqlSessionAdmission> session,
            ManagedInsertAuthority.Approval approval) {
        return reserveWriteContext(queryId, session, Optional.empty(), approval);
    }

    public WriteReservation reserveWriteContext(String queryId, Optional<SqlSessionAdmission> session,
            Optional<StatementAuthorityBinding> maintenance, ManagedInsertAuthority.Approval approval) {
        return reserveWriteContext(queryId, session, maintenance, Optional.empty(), approval);
    }

    public WriteReservation reserveWriteContext(String queryId, Optional<SqlSessionAdmission> session,
            Optional<StatementAuthorityBinding> maintenance, Optional<QuerySession.RetainedFileAuthority> file,
            ManagedInsertAuthority.Approval approval) {
        checkNotNull(queryId, "queryId must not be null");
        var candidate = new ReservationEntry();
        if (session.isPresent() && !queryId.equals(session.orElseThrow().queryId())) {
            throw new SecurityException("Write reservation belongs to another SQL session");
        }
        if (maintenance.isPresent() && (session.isPresent()
                || !queryId.equals(maintenance.orElseThrow().queryId())
                || approval == null || approval.maintenanceStatementAuthority().orElse(null) != maintenance.orElseThrow())
                || maintenance.isEmpty() && approval != null && approval.maintenanceStatementAuthority().isPresent()) {
            throw new SecurityException("Write reservation lost its original scheduled materialization");
        }
        if (file.isPresent() && (session.isPresent() || maintenance.isPresent()
                || !queryId.equals(file.orElseThrow().queryId())
                || !(approval instanceof ManagedInsertAuthority.BlobExtentApproval))
                || approval != null && approval.retainedFileAuthority().orElse(null) != file.orElse(null)) {
            throw new SecurityException("Write reservation lost its original FILE input");
        }
        if (inserts.isPresent() != (approval != null)
                || approval != null && (session.isEmpty() && maintenance.isEmpty() && file.isEmpty()) != (approval instanceof ManagedInsertAuthority.StageApproval)
                || approval instanceof ManagedInsertAuthority.StageApproval stage
                        && !queryId.equals(stage.permit().childExecutionId())) {
            throw new SecurityException("Write reservation does not match its original authority");
        }
        candidate.approval = approval;
        candidate.admission = session;
        candidate.maintenance = maintenance;
        candidate.file = file;
        var existing = reservations.putIfAbsent(queryId, candidate);
        if (existing != null && (existing.admission.orElse(null) != session.orElse(null)
                || existing.maintenance.orElse(null) != maintenance.orElse(null)
                || existing.file.orElse(null) != file.orElse(null)
                || !java.util.Objects.equals(existing.approval, approval))) {
            throw new SecurityException("Write allocation has a different original admission");
        }
        return new WriteReservation(queryId, existing == null ? candidate : existing, existing == null);
    }

    /**
     * Registers write context for a query before native DML tasks are dispatched.
     *
     * @param queryId      the query identifier
     * @param catalogName  the target catalog name
     * @param outputHandle the output table handle from beginInsert/beginDelete/beginOverwrite
     * @param session      the connector session for the write operation
     * @param writeOutputBinding exact canonical binding dispatched to Workers
     * @param copyFile exact durable COPY admission, absent for ordinary writes
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    public void registerWriteContext(String queryId, String catalogName,
                                     ConnectorOutputTableHandle outputHandle,
                                     ConnectorSession session,
                                     byte[] writeOutputBinding,
                                     WriteAuthorizationReceipt authorizationReceipt,
                                     WriteAllocationIntent allocationIntent,
                                     CopyFileCommitClaim copyFile,
                                     CdcSourceCommitIdentity cdcSource) {
        checkNotNull(queryId, "queryId must not be null");
        checkNotNull(catalogName, "catalogName must not be null");
        checkNotNull(outputHandle, "outputHandle must not be null");
        checkNotNull(session, "session must not be null");
        checkNotNull(writeOutputBinding, "writeOutputBinding must not be null");
        checkNotNull(authorizationReceipt, "authorizationReceipt must not be null");
        checkNotNull(allocationIntent, "allocationIntent must not be null");
        if (session.getUser() == null || session.getUser().isBlank()) {
            throw new IllegalArgumentException("Write context requires its real authenticated principal");
        }
        if (writeOutputBinding.length == 0) {
            throw new IllegalArgumentException("writeOutputBinding must not be empty");
        }
        var state = new WriteCommitState(catalogName, outputHandle, session, writeOutputBinding,
                authorizationReceipt, allocationIntent, copyFile, cdcSource);
        var candidate = new ReservationEntry();
        candidate.result.complete(state);
        var existing = reservations.putIfAbsent(queryId, candidate);
        if (existing != null && !existing.result.complete(state)) {
            throw new IllegalStateException("Write context already registered or quarantined: " + queryId);
        }
    }

    /**
     * Adds a commit metadata fragment from a completed write task.
     *
     * @param queryId        the query identifier
     * @param commitMetadata the serialized commit metadata from the worker
     * @throws IllegalStateException if no write context is registered for the query
     * @throws IllegalArgumentException if commitMetadata is null or empty
     */
    public void addCommitFragment(String queryId, byte[] commitMetadata) {
        checkNotNull(queryId, "queryId must not be null");
        if (commitMetadata == null || commitMetadata.length == 0) {
            throw new IllegalArgumentException(
                    "commitMetadata must not be null or empty for queryId=" + queryId);
        }
        WriteCommitState state = peekWriteState(queryId);
        if (state == null) {
            throw new IllegalStateException(
                    "No write context registered for queryId=" + queryId
                            + "; native write tasks completed but coordinator has no record"
                            + " of the write operation");
        }
        state.addFragment(commitMetadata.clone());
    }

    /**
     * Returns whether a write context is registered for the given query.
     */
    public boolean hasWriteContext(String queryId) {
        return peekWriteState(queryId) != null;
    }

    /**
     * Retrieves and removes the write commit state for a query.
     * Returns null if no write context was registered.
     *
     * @param queryId the query identifier
     * @return the write commit state, or null if not registered
     */
    public WriteCommitState removeWriteState(String queryId) {
        var removed = new java.util.concurrent.atomic.AtomicReference<WriteCommitState>();
        reservations.computeIfPresent(queryId, (id, entry) -> {
            removed.set(completedState(entry));
            if (entry.result.isDone() && !entry.cancelled) return null;
            entry.cancelled = true;
            entry.result.completeExceptionally(new IllegalStateException("Write allocation was cancelled: " + queryId));
            return entry.allocationStarted ? entry : null;
        });
        return removed.get();
    }

    /**
     * Retrieves the write commit state for a query WITHOUT removing it.
     *
     * <p>F-WRITE-001 / A-COMMIT-01: the commit state machine peeks the state,
     * persists a durable commit intent, performs the catalog commit, and only
     * removes the tracker entry after the commit is durably marked COMMITTED.
     * Peeking (instead of removing up front) guarantees the write context
     * (session / output handle / fragments) survives a failure or crash that
     * occurs before the commit is durable, so the recovery path can reconcile
     * it rather than losing the only copy.</p>
     *
     * @param queryId the query identifier
     * @return the write commit state, or null if not registered
     */
    public WriteCommitState peekWriteState(String queryId) {
        return completedState(reservations.get(queryId));
    }

    /** The ordinary file authority uses the original state associated with its issued execution. */
    public org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Original originalOrdinaryFile(
            org.pangrova.protocol.v2.TaskRequest task) {
        var state = peekWriteState(task.getAttempt().getQueryOrJobId());
        if (state == null) {
            throw new IllegalStateException("No original ordinary file write is registered");
        }
        return state.ordinaryFileOriginal(task);
    }

    /**
     * Removes write state without returning it (cleanup on query failure/cancellation).
     */
    public void clearWriteState(String queryId) {
        removeWriteState(queryId);
    }

    /**
     * Clears write state for multiple query IDs in bulk.
     * Used by multi-phase DML (MERGE decomposition) to clean up all
     * pending phase write contexts when a later phase fails.
     *
     * @param queryIds the query identifiers to clear
     * @return the number of entries actually removed
     */
    public int clearWriteStates(java.util.Collection<String> queryIds) {
        int removed = 0;
        for (String queryId : queryIds) {
            if (removeWriteState(queryId) != null) {
                removed++;
            }
        }
        return removed;
    }

    /**
     * Evicts write states that have not received any fragment updates within
     * the configured stale timeout. Should be called periodically (e.g., from
     * a scheduled cleanup task) to prevent memory leaks from abandoned writes.
     *
     * @return the number of stale entries evicted
     */
    public int evictStaleEntries() {
        long now = System.currentTimeMillis();
        int evicted = 0;
        for (var entry : reservations.entrySet()) {
            var state = completedState(entry.getValue());
            long updated = state == null ? entry.getValue().createdAtMs : state.lastUpdateTimeMs();
            if (!entry.getValue().cancelled && now - updated > staleTimeoutMs) {
                if (removeWriteState(entry.getKey()) != null) evicted++;
            }
        }
        return evicted;
    }

    /** Retains exact known, never-dispatched allocations when no real generic abort exists. */
    public Optional<ConnectorOutputTableHandle> unpublishedAllocation(String queryId) {
        var entry = reservations.get(queryId);
        return entry == null ? Optional.empty() : Optional.ofNullable(entry.unpublishedOutput);
    }

    private static WriteCommitState completedState(ReservationEntry entry) {
        return entry == null || !entry.result.isDone() || entry.result.isCompletedExceptionally()
                ? null : entry.result.join();
    }

    /** Only the selected allocation can borrow its original admission. Never expose it to the connector. */
    public SqlSessionAdmission requireAdmission(String queryId, WriteCommitState state) {
        var entry = reservations.get(queryId);
        if (entry == null || entry.cancelled || completedState(entry) != state) {
            throw new SecurityException("Write reservation changed before quality evaluation");
        }
        return entry.admission.orElseThrow(() -> new SecurityException("Missing SQL admission for managed write"));
    }

    public StatementAuthorityBinding requireStatementAuthority(String queryId, WriteCommitState state) {
        var entry = reservations.get(queryId);
        if (entry == null || entry.cancelled || completedState(entry) != state) {
            throw new SecurityException("Write reservation changed before original statement selection");
        }
        return entry.admission.<StatementAuthorityBinding>map(value -> value).or(() -> entry.maintenance)
                .or(() -> entry.file)
                .orElseThrow(() -> new SecurityException("Managed write has no original statement authority"));
    }

    private static final class ReservationEntry {
        ManagedInsertAuthority.Approval approval;
        Optional<SqlSessionAdmission> admission = Optional.empty();
        Optional<StatementAuthorityBinding> maintenance = Optional.empty();
        Optional<QuerySession.RetainedFileAuthority> file = Optional.empty();
        final CompletableFuture<WriteCommitState> result = new CompletableFuture<>();
        final long createdAtMs = System.currentTimeMillis();
        volatile boolean allocationStarted;
        volatile boolean cancelled;
        volatile ConnectorOutputTableHandle unpublishedOutput;
    }

    /** One reservation generation; cancellation cannot let its old winner publish into a retry. */
    public final class WriteReservation {
        private final String queryId;
        private final ReservationEntry entry;
        private final boolean owner;

        private WriteReservation(String queryId, ReservationEntry entry, boolean owner) {
            this.queryId = queryId;
            this.entry = entry;
            this.owner = owner;
        }

        public boolean owner() { return owner; }

        /** Waits outside every map/monitor lock for the actual winner result. */
        public WriteCommitState awaitResult() {
            try {
                return entry.result.get();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted waiting for write allocation", interrupted);
            } catch (ExecutionException failed) {
                throw new IllegalStateException("Write allocation did not complete", failed.getCause());
            }
        }

        /** Marks the exact point before SDK allocation so cancellation is not mistaken for compensation. */
        public void beginAllocation() {
            requireOwner();
            reservations.compute(queryId, (id, current) -> {
                requireActive(current);
                entry.allocationStarted = true;
                return current;
            });
        }

        /** Publishes only already-produced in-memory metadata; callbacks must never do SDK or codec I/O. */
        public void publish(Runnable registration) {
            requireOwner();
            reservations.compute(queryId, (id, current) -> {
                requireActive(current);
                registration.run();
                if (completedState(entry) == null) {
                    throw new IllegalStateException("Write registration did not publish");
                }
                return current;
            });
        }

        /** Removes a failed allocation for retry, or quarantines a known handle instead of inventing an abort. */
        public void fail(Throwable failure, ConnectorOutputTableHandle knownOutput) {
            requireOwner();
            reservations.computeIfPresent(queryId, (id, current) -> {
                if (current != entry) return current;
                entry.result.completeExceptionally(failure);
                if (knownOutput != null || entry.cancelled) {
                    entry.unpublishedOutput = knownOutput;
                    entry.cancelled = true;
                    return entry;
                }
                return null;
            });
            if (knownOutput != null) {
                LOG.error("event=undispatched_allocation_quarantined queryId={} target={} mode={}",
                        queryId, knownOutput.targetTable(), knownOutput.writeMode());
            }
        }

        private void requireOwner() {
            if (!owner) throw new IllegalStateException("Only the elected allocator can publish");
        }

        private void requireActive(ReservationEntry current) {
            if (current != entry || entry.cancelled || entry.result.isDone()) {
                throw new IllegalStateException("Write allocation reservation is no longer active: " + queryId);
            }
        }
    }

    /** Only the original accepted winning Native task may contribute a synchronous generated manifest. */
    public boolean addSynchronousCommitFragment(String queryId, org.pangrova.protocol.v2.TaskRequest request,
            org.pangrova.protocol.rest.task.TaskStatusReport report, byte[] metadata) {
        var state = peekWriteState(queryId);
        if (state == null || !state.synchronousWrite()) return false;
        if (request == null) {
            throw new IllegalArgumentException("Synchronous INSERT requires the exact registered Native request");
        }
        state.addSynchronousFragment(request, report, metadata);
        return true;
    }

    /**
     * Holds the write context and collected commit metadata fragments for a single query.
     */
    public static final class WriteCommitState {

        private final String catalogName;
        private final ConnectorOutputTableHandle outputHandle;
        private final ConnectorSession session;
        private final byte[] writeOutputBinding;
        private final WriteAuthorizationReceipt authorizationReceipt;
        private final WriteAllocationIntent allocationIntent;
        private final CopyFileCommitClaim copyFile;
        private final CdcSourceCommitIdentity cdcSource;
        private final List<byte[]> fragments = new ArrayList<>();
        private final boolean synchronousWrite;
        private final ClosedInsertValues qualityInput = new ClosedInsertValues();
        private WriteAuthorizationReceipt completedSynchronousReceipt;
        private volatile long lastUpdateTimeMs;

        WriteCommitState(String catalogName, ConnectorOutputTableHandle outputHandle,
                         ConnectorSession session, byte[] writeOutputBinding,
                         WriteAuthorizationReceipt authorizationReceipt,
                         WriteAllocationIntent allocationIntent, CopyFileCommitClaim copyFile,
                         CdcSourceCommitIdentity cdcSource) {
            this.catalogName = catalogName;
            this.outputHandle = outputHandle;
            this.session = session;
            this.writeOutputBinding = writeOutputBinding.clone();
            this.authorizationReceipt = authorizationReceipt;
            this.synchronousWrite = authorizationReceipt.declaration().hasGeneratedColumns()
                    && DeferredAuthorizationScopeCodec.synchronousWrite(authorizationReceipt).isPresent();
            this.allocationIntent = allocationIntent;
            this.copyFile = copyFile;
            this.cdcSource = cdcSource;
            this.lastUpdateTimeMs = System.currentTimeMillis();
        }

        /** Observe only elected reports. The source is always the registered request. */
        public synchronized void observeQualityInput(TaskRequest request, TaskStatusReport report) {
            qualityInput.observe(request, report);
        }

        /** Empty means the original task cannot prove an entire supported append. */
        public synchronized List<TypedRow> qualityRows(ExecutionAnchor parent, List<byte[]> commitFragments) {
            return qualityInput.rows(parent, this, commitFragments);
        }

        synchronized void addFragment(byte[] fragment) {
            if (synchronousWrite) {
                throw new IllegalArgumentException("Synchronous INSERT fragments require their Native completion");
            }
            fragments.add(fragment);
            lastUpdateTimeMs = System.currentTimeMillis();
        }

        private boolean synchronousWrite() { return synchronousWrite; }

        private synchronized void addSynchronousFragment(org.pangrova.protocol.v2.TaskRequest request,
                org.pangrova.protocol.rest.task.TaskStatusReport report, byte[] fragment) {
            byte[] owned = java.util.Objects.requireNonNull(fragment, "fragment").clone();
            var completed = SynchronousGeneratedWriteCompletion.observe(authorizationReceipt, session,
                    writeOutputBinding, request, report, owned);
            if (completedSynchronousReceipt != null) {
                if (!completedSynchronousReceipt.equals(completed) || fragments.size() != 1
                        || !java.util.Arrays.equals(fragments.get(0), owned)) {
                    throw new IllegalArgumentException("Conflicting synchronous generated write completion");
                }
                return;
            }
            if (!fragments.isEmpty()) throw new IllegalStateException("Synchronous INSERT has unrelated output");
            completedSynchronousReceipt = completed;
            fragments.add(owned);
            lastUpdateTimeMs = System.currentTimeMillis();
        }

        /** The original scope gains only its actual winning write proof before durable PENDING. */
        public synchronized WriteAuthorizationReceipt commitAuthorizationReceipt() {
            if (!synchronousWrite) return authorizationReceipt;
            if (completedSynchronousReceipt == null) {
                throw new IllegalStateException("Synchronous INSERT has no actual Native output receipt");
            }
            return completedSynchronousReceipt;
        }

        /** Returns the timestamp of the last fragment addition or creation. */
        long lastUpdateTimeMs() {
            return lastUpdateTimeMs;
        }

        public String catalogName() {
            return catalogName;
        }

        public ConnectorOutputTableHandle outputHandle() {
            return outputHandle;
        }

        public ConnectorSession session() {
            return session;
        }

        public byte[] writeOutputBinding() {
            return writeOutputBinding.clone();
        }

        /** Returns the actual scope observed when this write was admitted, never reconstructed groups. */
        public WriteAuthorizationReceipt authorizationReceipt() { return authorizationReceipt; }

        public WriteAllocationIntent allocationIntent() { return allocationIntent; }

        /** Exact ordinary metadata from this original admitted host; the Catalog independently rechecks it. */
        private org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Original ordinaryFileOriginal(
                org.pangrova.protocol.v2.TaskRequest task) {
            var write = task.getExecutionOptions().getWrite();
            if (!allocationIntent.sqlWriteMode().equals(write.getWriteMode())
                    || !allocationIntent.staticPartitions().isEmpty()
                    || !org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.matchesMode(
                            write.getOutputBinding().getLance(), allocationIntent.sqlWriteMode())
                    || copyFile != null || cdcSource != null
                    || !session.getUser().equals(task.getSecurity().getPrincipal())
                    || !task.getSecurity().getTenantId().equals(session.getProperties().get("tenant_id"))) {
                throw new IllegalArgumentException("Original ordinary file host differs from its admitted write");
            }
            return new org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Original(task.toByteArray(),
                    writeOutputBinding, outputHandle.nativeDatasetFileSource().orElseThrow(), authorizationReceipt);
        }

        public CopyFileCommitClaim copyFile() { return copyFile; }

        public CdcSourceCommitIdentity cdcSource() { return cdcSource; }

        /**
         * Returns an immutable copy of collected fragments.
         */
        public synchronized List<byte[]> fragments() {
            return List.copyOf(fragments);
        }

        /**
         * Returns the number of collected fragments.
         */
        public synchronized int fragmentCount() {
            return fragments.size();
        }
    }
}
