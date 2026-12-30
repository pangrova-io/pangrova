package org.pangrova.coordinator.file.importing;

import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.coordinator.file.importing.enums.StageImportChildObservation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageFrozenNativeInputs;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.lifecycle.AcceptedQueryControl;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.StageImportWritePermit;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Uses normal query admission and exact durable write evidence, never query success alone. */
public final class StageImportChildWriter implements StageImportJobService.ChildWriter {
    private final AcceptedQueryControl queries;
    private final ChildHistory history;
    private final ChildCommits writes;
    private final ExecutionTraceContextFactory traces;

    /** An empty result requires confirmed absence of both the original query and its acceptance key. */
    @FunctionalInterface
    public interface ChildHistory {
        Optional<QueryState> observe(String tenant, String childId, QueryAcceptanceRequest request);
    }

    /** Read only the original fenced child. Missing and unresolved permit different actions. */
    public interface ChildCommits {
        boolean exists(StageImportManifest manifest, String childId, ExecutionAnchor owner);
        Optional<StageImportStore.SnapshotPublication> accepted(StageImportStore.State state,
                StageImportStore.StageWriteIntent binding, ExecutionAnchor owner);
        boolean aborted(StageImportManifest manifest, String childId);
    }

    /** Binds the exact child history and publication authority to the same admission path. */
    public StageImportChildWriter(AcceptedQueryControl queries, ChildHistory history,
            ChildCommits writes, ExecutionTraceContextFactory traces) {
        this.queries = Objects.requireNonNull(queries);
        this.history = Objects.requireNonNull(history);
        this.writes = Objects.requireNonNull(writes);
        this.traces = Objects.requireNonNull(traces);
    }

    /** Binds normal query admission and durable journals. */
    public StageImportChildWriter(AcceptedQueryControl queries, ChildHistory history,
                                  WriteCommitJournal writes, ExecutionTraceContextFactory traces) {
        this(queries, history, new OriginalJournal(Objects.requireNonNull(writes)), traces);
    }

    @Override
    public Optional<StageImportStore.SnapshotPublication> advance(StageImportStore.State state,
            StageImportStore.StageWriteIntent binding, StageImportRows.Plan plan, UserIdentity actor,
            ExecutionAnchor parent, boolean allowSubmission) {
        var manifest = state.manifest();
        String childId = binding.childExecutionId();
        if (!state.writeBinding().filter(binding::equals).isPresent() || !childId.equals(plan.childExecutionId())
                || !binding.sqlSha256().equals(plan.sqlSha256())
                || !binding.rowManifestSha256().equals(plan.rowManifestSha256())) throw denied();
        var permit = StageImportWriteAdmission.permit(binding, manifest.importId(), manifest.sha256(), parent);
        return submitOriginal(manifest, plan, actor, permit, () -> allowSubmission) == StageImportChildObservation.ACCEPTED
                ? writes.accepted(state, binding, parent) : Optional.empty();
    }


    /** Uses only the exact original claim and original normal durable query acceptance, not a separate SQL writer. */
    public StageImportChildObservation startFrozen(StageFrozenNativeInputs imports, StageImportManifest manifest,
            FrozenStageNativeInput.Prepared input, StageImportStore.FrozenNativeClaim claim, UserIdentity actor,
            StageImportWritePermit permit, boolean allowSubmission) {
        if (!permit.equals(input.nativePermit(claim)) || !manifest.importId().equals(permit.importId())
                || !manifest.sha256().equals(permit.manifestSha256()) || !manifest.principal().equals(actor.principal())
                || !actor.groups().isEmpty()
                || !imports.observeFrozenNativeClaim(manifest.importId(), manifest.sha256(), actor,
                        permit.parentAnchor()).filter(claim::equals).isPresent()) {
            throw denied();
        }
        if (!imports.requireStartedFrozenWrite(manifest.importId(), manifest.sha256(), actor, permit.parentAnchor())
                .write().equals(input.binding())) throw denied();
        return submitOriginal(manifest, input.rows(), actor, permit, () -> allowSubmission
                && imports.authorizeFrozenNativeDispatch(manifest.importId(), manifest.sha256(), claim, actor,
                        permit.parentAnchor()));
    }

    private StageImportChildObservation submitOriginal(StageImportManifest manifest, StageImportRows.Plan plan,
            UserIdentity actor, StageImportWritePermit permit, java.util.function.BooleanSupplier authorizeDispatch) {
        String childId = plan.childExecutionId();
        if (!manifest.principal().equals(actor.principal())) throw denied();
        var request = original(manifest, childId, plan.sqlSha256(), plan.rowManifestSha256());
        if (history.observe(manifest.tenantId(), childId, request).isPresent()) {
            return StageImportChildObservation.ACCEPTED;
        }
        // A durable write or a running candidate also prevents submitting a second child.
        if (writes.exists(manifest, childId, permit.parentAnchor()) || queries.getQueryState(childId).isPresent()
                || !authorizeDispatch.getAsBoolean()) return StageImportChildObservation.UNRESOLVED;
        var session = new QuerySession(childId, Map.of(), actor, manifest.tenantId(), Optional.empty(),
                traces.capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withStageImportWrite(permit);
        // The normal durable acceptance path owns duplicate/unknown response reconciliation.
        queries.submitQuery(childId, plan.sql(), session, request);
        return StageImportChildObservation.SUBMITTED;
    }

    private record OriginalJournal(WriteCommitJournal writes) implements ChildCommits {
        @Override
        public boolean exists(StageImportManifest manifest, String childId, ExecutionAnchor owner) {
            return writes.getReceipt(childId).isPresent() || writes.getEntry(childId).isPresent();
        }

        @Override
        public boolean aborted(StageImportManifest manifest, String id) {
            return writes.getReceipt(id).filter(receipt -> receipt.queryId().equals(id)
                    && receipt.tenantId().equals(manifest.tenantId())
                    && receipt.state() == WriteCommitState.ABORTED).isPresent();
        }

        @Override
        public Optional<StageImportStore.SnapshotPublication> accepted(StageImportStore.State state,
                StageImportStore.StageWriteIntent binding, ExecutionAnchor owner) {
            return writes.getReceipt(binding.childExecutionId()).flatMap(receipt -> {
                if (receipt.state() != WriteCommitState.COMMITTED) return Optional.empty();
                var actual = receipt.publication();
                if (actual == null || actual.outcome() != NativeWriteCommitOutcome.COMMITTED
                        || !receipt.queryId().equals(binding.childExecutionId())
                        || !receipt.tenantId().equals(state.manifest().tenantId())
                        || !receipt.catalogName().equals(binding.catalogName())
                        || !receipt.tableName().equals(binding.schemaName() + "." + binding.tableName())
                        || !"INSERT".equals(receipt.writeMode()) || receipt.copyWrite() || receipt.cdcWrite()
                        || receipt.baseSnapshotId() != binding.baseVersion()
                        || actual.publishedVersion() != Math.addExact(binding.baseVersion(), 1)) throw denied();
                // V160 independently verifies accepted source identity and exact durable commit/current authority.
                return Optional.of(new StageImportStore.SnapshotPublication(binding.destinationTableId(),
                        actual.publishedVersion(), receipt.commitFingerprint(), state.manifest().sha256(),
                        HexFormat.of().formatHex(actual.manifestSha256())));
            });
        }
    }

    @Override
    public void requestCancellation(StageImportStore.StageWriteIntent binding) {
        queries.cancelQuery(binding.childExecutionId());
    }

    @Override
    public boolean terminalFailure(StageImportManifest manifest, StageImportStore.StageWriteIntent binding) {
        String id = binding.childExecutionId();
        var request = original(manifest, id, binding.sqlSha256(), binding.rowManifestSha256());
        var status = history.observe(manifest.tenantId(), id, request);
        return status.filter(state -> state == QueryState.FAILED || state == QueryState.CANCELLED).isPresent()
                || writes.aborted(manifest, id);
    }

    static QueryAcceptanceRequest original(StageImportManifest manifest, String childId,
            String sqlSha256, String rowManifestSha256) {
        if (!StageImportRows.childExecutionId(manifest.importId()).equals(childId)) throw denied();
        return new QueryAcceptanceRequest(manifest.principal(),
                StageImportRows.idempotencyKeyDigest(manifest.importId()),
                StageImportRows.requestFingerprint(manifest, sqlSha256, rowManifestSha256));
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Exact Stage child query or write receipt is not established");
    }
}
