package org.pangrova.coordinator.query.task;

import java.util.function.BiFunction;
import java.util.function.Supplier;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.write.WriteCommitFencer;

import java.util.List;
import java.util.Optional;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.quality.WriteQualityGate;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.planner.mv.DynamicTableRewriter;
import org.pangrova.protocol.rest.data.WriteResultDescriptor;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Publication;
import org.pangrova.connector.api.metadata.CopyFilePublicationMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.common.file.CopyFilePublication;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Owns distributed write publication and its existing fenced redo journal, not task execution. */
@ThreadSafe
final class NativeTaskWriteCompletion {
    private static final Logger LOG = LoggerFactory.getLogger(NativeTaskWriteCompletion.class);
    private final CatalogRegistry catalogRegistry;
    private final NativeWriteCommitTracker writeCommitTracker;
    private final WriteCommitJournal writeCommitJournal;
    private volatile WriteCommitFencer writeCommitFencer;
    private final ManagedWriteQualityGate managedWriteQualityGate;
    private final ManagedWriteJournal managedWriteJournal;
    private volatile BiFunction<ExecutionAnchor, Supplier<List<TypedRow>>, WriteQualityGate> writeQualityGate;
    private volatile org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime originalSdkWrites;

    NativeTaskWriteCompletion(TaskStatusReceiverContext deps) {
        catalogRegistry = deps.catalogRegistry();
        writeCommitTracker = deps.writeCommitTracker();
        writeCommitJournal = deps.writeCommitJournal();
        managedWriteQualityGate = deps.managedWrite() == null ? null : deps.managedWrite().gate();
        managedWriteJournal = deps.managedWrite() == null ? null : deps.managedWrite().journal();
    }

    void setOriginalSdkWrites(org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime runtime) {
        if (originalSdkWrites != null) throw new IllegalStateException("Original SDK runtime is already installed");
        originalSdkWrites = java.util.Objects.requireNonNull(runtime);
    }

    void setFencer(WriteCommitFencer fencer) { writeCommitFencer = fencer; }
    WriteCommitFencer fencer() { return writeCommitFencer; }

    void setWriteQualityGate(BiFunction<ExecutionAnchor, Supplier<List<TypedRow>>, WriteQualityGate> gate) {
        writeQualityGate = gate;
    }

    void collectWriteCommitMetadata(String queryId, TaskStatusReport report) {
        collectWriteCommitMetadata(queryId, report, null);
    }

    void collectWriteCommitMetadata(String queryId, TaskStatusReport report,
            org.pangrova.protocol.rest.task.SubmitTaskRequest expected) {
        if (writeCommitTracker == null) {
            return;
        }
        WriteResultDescriptor writeResult = report.writeResult();
        verifySelectedOriginalReceipt(queryId, report, expected, writeResult);
        if (writeQualityGate != null || managedWriteQualityGate != null) {
            var state = writeCommitTracker.peekWriteState(queryId);
            if (state != null) state.observeQualityInput(expected == null ? null : expected.taskRequest(), report);
        }
        if (writeResult == null) {
            LOG.debug("event=write_task_no_commit_metadata queryId={} taskId={}",
                    queryId, report.taskId());
            return;
        }
        List<byte[]> fragments = writeResult.commitFragments();
        if (writeCommitTracker.addSynchronousCommitFragment(queryId,
                expected == null ? null : expected.taskRequest(), report,
                fragments.isEmpty() ? writeResult.commitMetadata() : null)) {
            return;
        }
        if (!fragments.isEmpty()) {
            if (!writeCommitTracker.hasWriteContext(queryId)) {
                LOG.debug("event=write_commit_metadata_skipped queryId={} taskId={} reason=no_write_context",
                        queryId, report.taskId());
                return;
            }
            fragments.forEach(fragment -> writeCommitTracker.addCommitFragment(queryId, fragment));
            LOG.info("event=write_commit_fragments_collected queryId={} taskId={} fragmentCount={}",
                    queryId, report.taskId(), fragments.size());
            return;
        }
        byte[] commitMetadata = writeResult.commitMetadata();
        if (commitMetadata == null || commitMetadata.length == 0) {
            LOG.debug("event=write_task_no_commit_metadata queryId={} taskId={}",
                    queryId, report.taskId());
            return;
        }
        if (!writeCommitTracker.hasWriteContext(queryId)) {
            LOG.debug("event=write_commit_metadata_skipped queryId={} taskId={} reason=no_write_context",
                    queryId, report.taskId());
            return;
        }
        writeCommitTracker.addCommitFragment(queryId, commitMetadata);
        LOG.info("event=write_commit_metadata_collected queryId={} taskId={} metadataBytes={}",
                queryId, report.taskId(), commitMetadata.length);
    }

    private void verifySelectedOriginalReceipt(String queryId, TaskStatusReport report,
            org.pangrova.protocol.rest.task.SubmitTaskRequest expected, WriteResultDescriptor result) {
        var state = writeCommitTracker.peekWriteState(queryId);
        if (state != null && writeCommitTracker.managedInserts().isPresent() && "WRITE".equals(report.taskType())) {
            if (expected == null || result == null || !result.commitFragments().isEmpty()
                    || result.commitMetadata() == null || !queryId.equals(report.queryId())
                    || !report.taskId().equals(expected.taskRequest().getAttempt().getTaskId())) {
                throw new SecurityException("Managed INSERT lacks its elected original output");
            }
            var approved = writeCommitTracker.managedApproval(queryId, state);
            if (approved instanceof ManagedInsertAuthority.BlobExtentApproval genesis) {
                genesis.requireReleased(expected.taskRequest(), report, result.commitMetadata());
            } else {
                approved.requireIssuedReceipt(expected.taskRequest(), result.commitMetadata());
            }
            return;
        }
        var runtime = originalSdkWrites;
        if (state == null || runtime == null || !state.outputHandle().requiresOriginalSdkPublication()
                || !"WRITE".equals(report.taskType())) return;
        // Only this already elected attempt enters here, before the original stage is marked terminal.
        var catalog = catalogRegistry.getCatalog(state.catalogName());
        String tenant = state.session().getProperties().get("tenant_id");
        if (catalog == null || tenant == null || !runtime.qualifies(catalog.getDescriptor(), tenant)) {
            throw new IllegalStateException("Selected original SDK writer lost its admitted catalog role");
        }
        runtime.verifySelectedWriteReceipt(catalog.getDescriptor(), tenant, state.outputHandle(),
                expected == null ? null : expected.taskRequest(), result);
    }

    /**
     * Executes the distributed write commit when all tasks for a write query have finished.
     * Retrieves the accumulated commit metadata fragments and calls
     * ConnectorMetadata.finishDistributedWrite() for a single atomic catalog commit.
     *
     * <p>Integrates with {@link WriteCommitJournal} for idempotent recovery:
     * already-committed writes (detected via journal) are skipped.</p>
     */
    WriteCommitOutcome commitDistributedWriteIfNeeded(String queryId, boolean readOnlyTaskExecution) {
        if (writeCommitTracker == null) {
            return WriteCommitOutcome.proceed(null);
        }
        if (catalogRegistry == null && writeCommitTracker.managedInserts().isEmpty()) {
            return withoutWrite(queryId);
        }

        WriteCommitFencer fencer = this.writeCommitFencer;
        ExecutionAnchor anchor = fencer != null
                ? fencer.currentAnchor(queryId) : null;
        if (!isCurrentExecutionOwner(queryId, fencer, anchor, "before_query_finalization")) {
            return WriteCommitOutcome.fenced();
        }
        if (readOnlyTaskExecution) {
            return withoutWrite(queryId);
        }

        NativeWriteCommitTracker.WriteCommitState writeState = writeCommitTracker.peekWriteState(queryId);
        if (writeState == null) {
            if (managedWriteJournal == null) finishFromTerminalReceipt(queryId, null);
            return WriteCommitOutcome.proceed(null);
        }

        List<byte[]> fragments = writeState.fragments();
        WriteCommitEntry intent = createWriteCommitIntent(queryId, writeState, fragments, anchor);
        Publication publication;
        try {
            publication = enforceWriteQuality(writeState, intent, anchor);
        } catch (PangrovaException qualityFailure) {
            // An already-published outcome remains authoritative if quality rules changed before a replay.
            if (writeCommitTracker.managedInserts().isEmpty() && finishFromTerminalReceipt(queryId, intent)) {
                return WriteCommitOutcome.proceed(null);
            }
            throw qualityFailure;
        }

        if (publication != null) {
            var prepared = managedWriteJournal.recordIntent(intent, publication);
            if (!isCurrentExecutionOwner(queryId, fencer, anchor, "before_catalog_commit")) {
                return WriteCommitOutcome.fenced();
            }
            var applied = commitCatalog(writeState, intent, anchor, prepared);
            prepared.requireCommitted();
            writeCommitTracker.removeWriteState(queryId);
            LOG.info("event=managed_write_committed queryId={} fragmentCount={} rows_written={}",
                    queryId, fragments.size(), applied.committed().rowsWritten());
            return WriteCommitOutcome.proceed(applied.committed());
        }
        if (writeCommitTracker.managedInserts().isPresent()) {
            throw new SecurityException("Managed INSERT requires a guarded journal");
        }
        if (writeCommitJournal.recordIntent(intent) == WriteCommitState.COMMITTED) {
            // A commit this coordinator did not perform itself has no row evidence in this process. Reporting
            // nothing is truthful; the journal receipt proves the commit, not its row counts.
            finishCommittedWrite(queryId, intent.commitFingerprint(), needsSpecializedReplay(intent));
            return WriteCommitOutcome.proceed(null);
        }

        if (!isCurrentExecutionOwner(queryId, fencer, anchor, "before_catalog_commit")) {
            return WriteCommitOutcome.fenced();
        }

        var catalogCommit = commitCatalog(writeState, intent, anchor, publication);
        CopyFilePublication copyPublication = catalogCommit.copyFile();

        if (copyPublication != null) {
            if (!isCurrentExecutionOwner(queryId, fencer, anchor, "before_copy_publication")) {
                return WriteCommitOutcome.fenced();
            }
            writeCommitJournal.recordCopyFilePublication(intent, copyPublication);
        }
        if (anchor == null) {
            writeCommitJournal.markCommitted(queryId);
        } else if (!writeCommitJournal.recordTerminalOutcome(
                intent, anchor.fencingToken(), WriteCommitState.COMMITTED)) {
            LOG.warn("event=distributed_write_fenced queryId={} fencingToken={} phase=journal_outcome",
                    queryId, anchor.fencingToken());
            return WriteCommitOutcome.fenced();
        }
        retireCommittedWrite(intent);
        LOG.info("event=distributed_write_committed queryId={} catalog={} fragmentCount={} rows_written={} "
                        + "affected_rows={}",
                queryId, writeState.catalogName(), fragments.size(),
                catalogCommit.committed().rowsWritten(), catalogCommit.committed().affectedRows());
        return WriteCommitOutcome.proceed(catalogCommit.committed());
    }

    private WriteCommitOutcome withoutWrite(String queryId) {
        if (writeCommitTracker.hasWriteContext(queryId)) {
            throw new IllegalStateException("Cannot finalize the original write without its publication authority");
        }
        return WriteCommitOutcome.proceed(null);
    }

    /**
     * Whether query finalization may proceed, and the row evidence the commit this call performed published.
     * A fenced outcome carries no evidence because this execution owner's commit never became authoritative.
     */
    record WriteCommitOutcome(boolean mayFinalize, CommittedWrite committed) {
        static WriteCommitOutcome proceed(CommittedWrite committed) {
            return new WriteCommitOutcome(true, committed);
        }

        static WriteCommitOutcome fenced() {
            return new WriteCommitOutcome(false, null);
        }
    }

    /** The catalog commit's own row evidence plus the COPY publication it may require. */
    record CatalogCommit(CommittedWrite committed, CopyFilePublication copyFile) {}

    private boolean finishFromTerminalReceipt(String queryId, WriteCommitEntry candidate) {
        var receipt = writeCommitJournal.getReceipt(queryId).orElse(null);
        if (receipt == null) {
            return false;
        }
        if (receipt.state() != WriteCommitState.COMMITTED) {
            throw new IllegalStateException("Cannot complete an aborted write: " + queryId);
        }
        if (candidate != null && !receipt.commitFingerprint().equals(candidate.commitFingerprint())) {
            throw new IllegalStateException("Write replay differs from its terminal receipt: " + queryId);
        }
        finishCommittedWrite(queryId, receipt.commitFingerprint(), needsSpecializedReplay(candidate));
        return true;
    }

    private static boolean needsSpecializedReplay(WriteCommitEntry candidate) {
        return candidate != null && (candidate.copyFile() != null || candidate.cdcSource() != null);
    }

    private void finishCommittedWrite(String queryId, String fingerprint, boolean requireRedo) {
        WriteCommitEntry committed = writeCommitJournal.getEntry(queryId).orElse(null);
        if (committed == null) {
            if (requireRedo) {
                throw new IllegalStateException("Specialized write replay requires its source-specific proof");
            }
            writeCommitTracker.removeWriteState(queryId);
            return;
        }
        if (committed.state() != WriteCommitState.COMMITTED
                || !fingerprint.equals(committed.commitFingerprint())) {
            throw new IllegalStateException("Write terminal receipt differs from retained redo: " + queryId);
        }
        if (committed.copyFile() != null) {
            var reconciler = new DefaultWriteCommitReconciler(writeCommitJournal, name -> {
                CatalogHandle catalog = catalogRegistry.getCatalog(name);
                return catalog instanceof ConnectorCatalogHandle connector ? connector : null;
            });
            if (reconciler.reconcile(committed, committed.executionFencingToken())
                    != org.pangrova.coordinator.enums.WriteRecoveryOutcome.COMMITTED) {
                throw new IllegalStateException("COMMITTED COPY lost its current Iceberg snapshot proof");
            }
        }
        LOG.info("event=distributed_write_already_committed queryId={}", queryId);
        retireCommittedWrite(committed);
    }

    private CatalogCommit commitCatalog(NativeWriteCommitTracker.WriteCommitState writeState,
            WriteCommitEntry intent, ExecutionAnchor owner,
            org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Publication publication) {
        var approval = writeCommitTracker.managedInserts().isPresent()
                ? writeCommitTracker.managedApproval(intent.queryId(), writeState) : null;
        CatalogHandle catalogHandle = approval == null
                ? catalogRegistry.getCatalog(writeState.catalogName()) : approval.catalog();
        if (approval != null && publication == null) throw new SecurityException("Missing managed INSERT permit");
        if (!(catalogHandle instanceof ConnectorCatalogHandle connectorCatalog)) {
            throw new IllegalStateException(
                    "Distributed write catalog is no longer a connector catalog");
        }
        var boundHandle = DefaultWriteCommitReconciler.decodeExactHandle(
                intent, writeState.outputHandle().targetTable().orElseThrow(),
                connectorCatalog);
        if (approval != null && (approval.ordinaryIcebergAppend() || approval.privateMaterializationNative())
                || approval instanceof ManagedInsertAuthority.OriginalSdk
                || approval instanceof ManagedInsertAuthority.LanceApproval) {
            if (!(publication instanceof ManagedWriteJournal.Original original)
                    || owner == null || intent.copyFile() != null || intent.cdcSource() != null
                    || !approval.receipt().equals(intent.authorizationReceipt())) {
                throw new SecurityException("Missing original managed publication authority");
            }
            return new CatalogCommit(original.commitOriginal(approval, intent), null);
        }
        if (boundHandle.requiresOriginalSdkPublication()) {
            if (publication != null) {
                throw new IllegalStateException("Managed gate cannot authorize an external SDK write");
            }
            var runtime = originalSdkWrites;
            if (owner == null || runtime == null || intent.copyFile() != null || intent.cdcSource() != null
                    || !runtime.qualifies(catalogHandle.getDescriptor(), intent.tenantId())) {
                throw new IllegalStateException("Original SDK publication lacks its qualified durable owner");
            }
            return new CatalogCommit(runtime.commit(owner, catalogHandle.getDescriptor(), boundHandle, intent), null);
        }
        ConnectorMetadata metadata = approval == null
                ? catalogHandle.getMetadata(writeState.session()) : approval.metadata();
        if (publication != null) {
            if (metadata.requiresPublicationClaim() || intent.copyFile() != null || intent.cdcSource() != null
                    || DynamicTableRewriter.isInternalExecution(writeState.session())) {
                throw new SecurityException("Incompatible managed write publication");
            }
            return new CatalogCommit(metadata.finishDistributedWrite(writeState.session(), boundHandle,
                    intent.fragments(), intent.commitContext().withPublication(publication)), null);
        }
        boolean required = DynamicTableRewriter.isInternalExecution(writeState.session())
                && writeCommitJournal.requiresPublication(intent);
        var committed = RequiredWritePublication.commit(writeCommitJournal, metadata, writeState.session(),
                boundHandle, intent, intent.executionFencingToken(), required, publication);
        if (intent.copyFile() == null) {
            return new CatalogCommit(committed, null);
        }
        if (!(metadata instanceof CopyFilePublicationMetadata copyMetadata)) {
            throw new IllegalStateException("COPY target connector cannot prove snapshot publication");
        }
        return new CatalogCommit(committed, copyMetadata.confirmCopyFilePublication(
                writeState.session(), boundHandle, intent.commitContext()));
    }

    /**
     * Evaluates the target table's enabled quality rules before the catalog commit.
     *
     * <p>An ERROR-severity failure blocks the write before any durable intent is
     * recorded, so the catalog is never asked to publish data that governance
     * rejects. A gate that cannot evaluate its rules is treated as a failure:
     * a write is never admitted on missing evidence.</p>
     */
    private Publication enforceWriteQuality(
            NativeWriteCommitTracker.WriteCommitState writeState, WriteCommitEntry intent, ExecutionAnchor anchor) {
        String queryId = intent.queryId();
        var gate = writeQualityGate;
        var managed = managedWriteQualityGate;
        if (gate == null && managed == null) {
            return null;
        }
        Optional<SchemaTableName> target = writeState.outputHandle().targetTable();
        if (target.isEmpty()) {
            throw new PangrovaException(PangrovaErrorCode.GOVERNANCE_QUALITY_CHECK_FAILED,
                    "Write quality gate requires a recoverable target table for query " + queryId);
        }
        SchemaTableName table = target.get();
        boolean allowed;
        try {
            if (managed != null) {
                var approval = writeCommitTracker.managedInserts().isPresent()
                        ? writeCommitTracker.managedApproval(queryId, writeState) : null;
                var catalog = approval == null ? catalogRegistry.getCatalog(intent.catalogName()) : approval.catalog();
                if (catalog == null) throw new IllegalStateException("Missing write catalog");
                if (managed.managed(catalog.getDescriptor())) {
                    if (approval instanceof ManagedInsertAuthority.StageApproval child) {
                        if (!(managed instanceof ManagedWriteQualityGate.Stage gateOwner)) {
                            throw new SecurityException("Stage write requires its parent publication authority");
                        }
                        return java.util.Objects.requireNonNull(gateOwner.authorizeStage(anchor, intent, table, child));
                    }
                    if (approval != null && approval.maintenanceStatementAuthority().isPresent()) {
                        var authority = writeCommitTracker.requireStatementAuthority(queryId, writeState);
                        if (!(managed instanceof ManagedWriteQualityGate.Materialization gateOwner)
                                || approval.maintenanceStatementAuthority().orElseThrow() != authority) {
                            throw new SecurityException("Scheduled write lacks its original refresh authority");
                        }
                        return java.util.Objects.requireNonNull(gateOwner.authorizeScheduledMaterialization(anchor,
                                authority, intent, table, () -> writeState.qualityRows(anchor, intent.fragments()),
                                approval, () -> writeCommitFencer.currentAnchor(queryId)));
                    }
                    if (approval != null && approval.retainedFileAuthority().isPresent()) {
                        var file = approval.retainedFileAuthority().orElseThrow();
                        if (!(approval instanceof ManagedInsertAuthority.BlobExtentApproval blob)
                                || !(managed instanceof ManagedWriteQualityGate.RetainedFile gateOwner)
                                || writeCommitTracker.requireStatementAuthority(queryId, writeState) != file) {
                            throw new SecurityException("Retained FILE write lost its original statement");
                        }
                        return java.util.Objects.requireNonNull(gateOwner.authorizeFile(anchor, file, intent, table,
                                () -> writeState.qualityRows(anchor, intent.fragments()), blob,
                                () -> writeCommitFencer.currentAnchor(queryId)));
                    }
                    var admission = writeCommitTracker.requireAdmission(queryId, writeState);
                    return java.util.Objects.requireNonNull(managed.authorize(anchor, admission, intent, table,
                            () -> writeState.qualityRows(anchor, intent.fragments()), approval,
                            () -> writeCommitFencer.currentAnchor(queryId)));
                }
            }
            if (gate == null) return null;
            allowed = gate.apply(anchor, () -> writeState.qualityRows(anchor, intent.fragments()))
                    .allowsWrite(intent.tenantId(), intent.catalogName(), table.schema(), table.table());
        } catch (ManagedWriteQualityGate.Rejected rejected) {
            allowed = false;
        } catch (RuntimeException failure) {
            // A writer need not own the rule. Preserve the cause for operators only.
            String message = failure instanceof GovernanceQueryException query && query.runnerUnavailable()
                    ? query.getMessage() : "Write quality gate could not evaluate rules";
            throw new PangrovaException(PangrovaErrorCode.GOVERNANCE_QUALITY_CHECK_FAILED, message, failure);
        }
        if (!allowed) {
            LOG.warn("event=distributed_write_quality_blocked queryId={} table={}.{}",
                    queryId, writeState.catalogName(), table);
            throw new PangrovaException(PangrovaErrorCode.GOVERNANCE_QUALITY_CHECK_FAILED,
                    "Write blocked by quality rules");
        }
        return null;
    }

    private void retireCommittedWrite(WriteCommitEntry entry) {
        if (!entry.authorizationReceipt().declaration().hasGeneratedColumns()) {
            writeCommitJournal.acknowledgeNoDeferredWork(entry.commitFingerprint());
        } else if (org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                .requireCompletedSynchronousWriteIfPresent(entry.authorizationReceipt(), entry.queryId(),
                        entry.fragments())) {
            writeCommitJournal.acknowledgeSynchronousGeneratedWrite(entry.commitFingerprint());
        }
        writeCommitTracker.removeWriteState(entry.queryId());
        writeCommitJournal.purge(entry.queryId());
    }

    private static WriteCommitEntry createWriteCommitIntent(
            String queryId,
            NativeWriteCommitTracker.WriteCommitState writeState,
            List<byte[]> fragments,
            ExecutionAnchor anchor) {
        var outputHandle = writeState.outputHandle();
        String tableName = outputHandle.targetTable()
                .orElseThrow(() -> new IllegalStateException(
                        "Distributed write handle lacks a recoverable target table"))
                .toString();
        String tenantId = writeState.session().getProperties().get("tenant_id");
        if (tenantId == null || tenantId.isBlank()) {
            throw new IllegalStateException(
                    "Distributed write commit requires tenant_id in the connector session");
        }
        long baseSnapshotId = outputHandle.writeBaseSnapshotId().orElse(-1L);
        byte[] writeOutputBinding = writeState.writeOutputBinding();
        var commitAuthority = writeState.commitAuthorizationReceipt();
        String fingerprint = WriteCommitFingerprint.compute(
                new org.pangrova.connector.api.commit.WriteCommitFingerprint.Intent(
                        queryId,
                        tenantId,
                        writeState.catalogName(),
                        tableName,
                        outputHandle.writeMode(),
                        baseSnapshotId,
                        writeOutputBinding,
                        writeState.session().getUser(),
                        commitAuthority, writeState.copyFile(),
                        writeState.cdcSource()),
                fragments);
        return new WriteCommitEntry(
                queryId,
                writeState.catalogName(),
                tableName,
                WriteCommitState.PENDING,
                System.currentTimeMillis(),
                fragments,
                outputHandle.writeMode(),
                fingerprint,
                tenantId,
                writeState.session().getUser(),
                commitAuthority,
                baseSnapshotId,
                writeOutputBinding,
                fingerprint,
                anchor != null ? anchor.ownerId() : null,
                anchor != null ? anchor.ownerIncarnation() : null,
                anchor != null ? anchor.fencingToken() : 0L,
                null, writeState.copyFile(), writeState.cdcSource());
    }

    private static boolean isCurrentExecutionOwner(
            String queryId,
            WriteCommitFencer fencer,
            ExecutionAnchor anchor,
            String phase) {
        if (fencer == null) {
            return true;
        }
        if (anchor != null && fencer.isCurrent(queryId, anchor.fencingToken())) {
            return true;
        }
        LOG.error("event=distributed_write_fenced queryId={} owner={} incarnation={} "
                        + "fencingToken={} phase={} reason=stale_execution_owner",
                queryId,
                anchor != null ? anchor.ownerId() : "missing",
                anchor != null ? anchor.ownerIncarnation() : "missing",
                anchor != null ? anchor.fencingToken() : 0L,
                phase);
        return false;
    }

    /**
     * An ambiguous catalog-commit failure must retain its durable PENDING intent for recovery.
     * Only the JVM-only handle is released; purging the redo record here would turn a crash or
     * timeout after catalog publication into silent data loss or duplicate publication.
     */
    void cleanupWriteStateAfterCommitFailure(String queryId) {
        if (writeCommitTracker != null) {
            writeCommitTracker.clearWriteState(queryId);
        }
    }

    /**
     * Cleans up write state when a query fails, preventing memory leaks.
     * Retains pending redo evidence because task failure cannot prove catalog abort.
     */
    void cleanupWriteStateOnFailure(String queryId) {
        if (writeCommitTracker != null) {
            writeCommitTracker.clearWriteState(queryId);
        }
        if (managedWriteJournal == null) writeCommitJournal.purge(queryId);
    }

}
