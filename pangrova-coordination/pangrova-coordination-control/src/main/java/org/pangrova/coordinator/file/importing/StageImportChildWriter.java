package org.pangrova.coordinator.file.importing;

import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.coordinator.file.importing.enums.StageImportChildObservation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateJournalReader;
import org.pangrova.query.api.lifecycle.AcceptedQueryControl;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.StageImportWritePermit;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;

/** Uses normal query admission and exact durable write evidence, never query success alone. */
public final class StageImportChildWriter implements StageImportJobService.ChildWriter {
    private final AcceptedQueryControl queries;
    private final QueryStateJournalReader queryJournal;
    private final BiFunction<String, String, Optional<QueryAcceptance>> acceptance;
    private final WriteCommitJournal writes;
    private final ExecutionTraceContextFactory traces;

    /** Binds normal query admission and durable journals. */
    public StageImportChildWriter(AcceptedQueryControl queries, QueryStateJournal queryJournal,
                                  WriteCommitJournal writes, ExecutionTraceContextFactory traces) {
        this.queries = Objects.requireNonNull(queries);
        this.queryJournal = Objects.requireNonNull(queryJournal);
        this.acceptance = queryJournal::findAcceptance;
        this.writes = Objects.requireNonNull(writes);
        this.traces = Objects.requireNonNull(traces);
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
        return submitOriginal(manifest, plan, actor, permit, allowSubmission) == StageImportChildObservation.ACCEPTED
                ? publication(state, binding) : Optional.empty();
    }


    /** Uses only the exact original claim and original normal durable query acceptance, not a separate SQL writer. */
    public StageImportChildObservation startFrozen(StageImportStore imports, StageImportManifest manifest,
            FrozenStageNativeInput.Prepared input, StageImportStore.FrozenNativeClaim claim, UserIdentity actor,
            StageImportWritePermit permit, boolean allowSubmission) {
        if (!permit.equals(input.nativePermit(claim)) || !manifest.importId().equals(permit.importId())
                || !manifest.sha256().equals(permit.manifestSha256()) || !manifest.principal().equals(actor.principal())
                || !actor.groups().isEmpty()
                || !imports.observeFrozenNativeClaim(manifest.importId(), manifest.sha256(), actor,
                        permit.parentAnchor()).filter(claim::equals).isPresent()) {
            throw denied();
        }
        return submitOriginal(manifest, input.rows(), actor, permit, allowSubmission);
    }

    private StageImportChildObservation submitOriginal(StageImportManifest manifest, StageImportRows.Plan plan,
            UserIdentity actor, StageImportWritePermit permit, boolean allowSubmission) {
        String childId = plan.childExecutionId();
        String key = StageImportRows.idempotencyKeyDigest(manifest.importId());
        String fingerprint = StageImportRows.requestFingerprint(manifest, plan);
        var prior = acceptance.apply(actor.principal(), key);
        if (prior.isPresent()) {
            var accepted = prior.orElseThrow();
            if (!childId.equals(accepted.receipt().queryId()) || !fingerprint.equals(accepted.requestFingerprint())) {
                throw denied();
            }
            return StageImportChildObservation.ACCEPTED;
        }
        // A journalled child without its exact acceptance is an indeterminate state, never a new SQL submission.
        if (queryJournal.latestQueryEvent(childId).isPresent() || writes.getReceipt(childId).isPresent()
                || writes.getEntry(childId).isPresent() || queries.getQueryState(childId).isPresent()
                || !allowSubmission) return StageImportChildObservation.UNRESOLVED;
        var session = new QuerySession(childId, Map.of(), actor, manifest.tenantId(), Optional.empty(),
                traces.capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withStageImportWrite(permit);
        // The normal durable acceptance path owns duplicate/unknown response reconciliation.
        queries.submitQuery(childId, plan.sql(), session, new QueryAcceptanceRequest(actor.principal(), key,
                fingerprint));
        return StageImportChildObservation.SUBMITTED;
    }

    private Optional<StageImportStore.SnapshotPublication> publication(StageImportStore.State state,
            StageImportStore.StageWriteIntent binding) {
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

    @Override
    public void requestCancellation(StageImportStore.StageWriteIntent binding) {
        queries.cancelQuery(binding.childExecutionId());
    }

    @Override
    public boolean terminalFailure(StageImportStore.StageWriteIntent binding) {
        String id = binding.childExecutionId();
        return writes.getReceipt(id).filter(receipt -> receipt.state() == WriteCommitState.ABORTED).isPresent()
                || queryJournal.latestQueryEvent(id).filter(event ->
                        "FAILED".equals(event.state()) || "CANCELLED".equals(event.state())).isPresent();
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Exact Stage child query or write receipt is not established");
    }
}
