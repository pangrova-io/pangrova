package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance.SettlementSource;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.coordinator.query.statement.CompactionSettlementReplay;
import org.pangrova.metastore.client.LanceCompactionJournal;
import org.pangrova.metastore.client.LanceCompactionJournal.Call;
import org.pangrova.metastore.client.LanceCompactionJournal.Role;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalAssignment;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Target;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Settled;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.protocol.catalog.enums.LanceFinalizationRole.OBSERVER;
import static org.pangrova.protocol.catalog.enums.LanceFinalizationRole.PRODUCER;

/** Run-scoped bridge from the recorded Native plan to its one Meta publication transaction. */
final class MetaLanceCompactionPublication implements LanceCompactionAuthority {
    private static final HexFormat HEX = HexFormat.of();
    private final MetaLanceMaintenanceSource source;
    private final MetaLanceMaintenanceSource.Selection selected;
    private final MetaLanceSlots slots;
    private final LanceOrdinaryRewriteGroup.Profile profile;
    private final Runnable requireOwned;
    private final CompactionPlanningRequest request;
    private final Admission admission;
    private final Instant started;
    private final LanceCompactionJournal journal;
    private volatile FinalPublication publication;
    private volatile LanceCompactionFinalAssignment assignment;

    MetaLanceCompactionPublication(MetaLanceMaintenanceSource source, MetaLanceMaintenanceSource.Selection selected,
            MetaLanceSlots slots, LanceOrdinaryRewriteGroup.Profile profile, Runnable requireOwned) {
        this.source = source;
        this.selected = selected;
        this.slots = slots;
        this.profile = profile;
        this.requireOwned = requireOwned;
        request = selected.admission().request();
        admission = new Admission(request.principal(), slots.plan(), selected.admission().source());
        requireOwned.run();
        // Allocate the parent once, before independent stage Writers compete for the first group.
        started = slots.parent().admit();
        journal = source.runtime().compactionPage().lance(slots.parent().header().key());
    }

    private Call call() {
        requireOwned.run();
        var current = slots.parent().call();
        if (current.successor().isPresent()) throw mismatch();
        return new Call(current.owner(), current.deadline(), current.workflow());
    }

    private void requireAdmission(Admission value) {
        if (!value.equals(admission)) throw mismatch();
        requireOwned.run();
    }

    @Override
    public StageSource openPlanningSource(PlanningAdmission original) {
        if (!selected.admission().equals(original)) throw mismatch();
        requireOwned.run();
        var current = source.select(request);
        LanceRecordedPlanningCommand.from(request, selected.members(), profile)
                .requireOriginal(request, current.members(), profile);
        return current.members();
    }

    @Override
    public AssignedPlanningSource openAssignedPlanningSource(PlanningAdmission original,
            LanceRecordedPlanningCommand locator, LanceOrdinaryRewriteGroup.Profile selectedProfile, Target worker) {
        if (!selected.admission().equals(original) || !profile.equals(selectedProfile)) throw mismatch();
        return source.assigned(original, locator, profile, worker.workerId(), worker.identity());
    }

    @Override
    public Stage openStage(Admission original, CompactionStageRequest task) {
        requireAdmission(original);
        if (!task.attempt().plan().equals(original.plan())) throw mismatch();
        return source.openStage(task);
    }

    @Override
    public void completeNoRewrite(NoRewrite original) {
        requireAdmission(original.admission());
        source.completeNoRewrite(original);
    }

    @Override
    public Settled reopenSettledStageObjects(Admission original, long pageOrdinal, CompactionStage.Receipt receipt) {
        requireAdmission(original);
        return slots.settled(pageOrdinal, receipt);
    }

    private SourcePublicationReservation reservation(SettlementSource settlements) {
        if (!(settlements instanceof CompactionSettlementReplay.BoundedSource sealed)) throw mismatch();
        var settled = sealed.newCursor().settlementSha256();
        var intent = admission.fingerprint(settled);
        var original = admission.source();
        return new SourcePublicationReservation(original.table(), request.run().runId().toString(), intent,
                LanceCompactionAuthority.finalManifestRelativePath(intent), Optional.of(original.reference()),
                original.reference().exactRevisionScopeSha256(), SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    @Override
    public SourcePublicationReservation reservePublication(Admission original, SettlementSource settlements) {
        return reserveVerifiedPublication(original, settlements);
    }

    @Override
    public SourcePublicationReservation reserveVerifiedPublication(Admission original, SettlementSource settlements) {
        return openPublicationObjects(original, settlements).reservation();
    }

    @Override
    public FinalPublication openPublicationObjects(Admission original, SettlementSource settlements) {
        requireAdmission(original);
        var reservation = reservation(settlements);
        var committed = ((CompactionSettlementReplay.BoundedSource) settlements).newCursor().settlementSha256();
        journal.reserve(call(), new LanceCompactionJournal.Reservation(original.plan().identity().admissionSha256(),
                committed, reservation.fingerprint(), started));
        var finalSlots = slots.beginFinal(reservation.fingerprint());
        var opened = new FinalPublication(reservation, started, finalSlots.session(), finalSlots::inventory);
        publication = opened;
        return opened;
    }

    @Override
    public Optional<LanceCompactionFinalAssignment> finalAssignment(Admission original,
            SourcePublicationReservation reservation, CompactionPlanningRequest offered,
            Optional<LanceCompactionFinalAssignment> proposed) {
        requireAdmission(original);
        if (!request.equals(offered) || !publication.reservation().equals(reservation)) throw mismatch();
        var lookup = call();
        var previous = journal.role(lookup, reservation.fingerprint(), PRODUCER).map(Role::assignment);
        if (previous.isPresent() && proposed.isPresent() && !previous.equals(proposed)) throw mismatch();
        // The selected pair is persisted atomically with the first issuance, before any Worker contact.
        var choice = previous.or(() -> proposed);
        choice.ifPresent(pair -> {
            pair.requireOwner(lookup.owner().anchor());
            if (pair.producer().controlEpoch() != source.runtime().executionAuthorityEpoch()
                    || pair.producer().deadlineEpochMs() > request.deadlineEpochMs()
                    || pair.producer().indexedContributor() != null) throw mismatch();
            assignment = pair;
        });
        return choice;
    }

    private String requireDispatch(FinalizationDispatch dispatch) {
        requireAdmission(dispatch.admission());
        if (!request.equals(dispatch.request()) || !dispatch.profile().equals(profile)
                || !publication.reservation().equals(dispatch.reservation())
                || dispatch.lease().controlEpoch() != source.runtime().executionAuthorityEpoch()
                || dispatch.lease().deadlineEpochMs() <= System.currentTimeMillis()) throw mismatch();
        assignment.requireDispatch(dispatch);
        return dispatch.lease().digest(request, admission, publication.identity(), selected.members(), profile);
    }

    private Role original(FinalizationDispatch dispatch) {
        var expected = requireDispatch(dispatch);
        var retained = journal.role(call(), publication.reservation().fingerprint(), dispatch.lease().role())
                .orElseThrow(MetaLanceCompactionPublication::mismatch);
        if (!retained.assignment().equals(assignment)
                || !retained.command().requestSha256().equals(expected)) throw mismatch();
        return retained;
    }

    private static FinalizationIssued issued(Role role) {
        var locator = role.command();
        var invocation = new SourcePrepareInvocation(locator.run().toString(), locator.intentSha256(),
                locator.invocationId(), LanceCompactionFinalCommand.pageIndex(locator.role()),
                LanceCompactionFinalCommand.afterPath(locator.role()), role.endpoint().toString(),
                HEX.parseHex(locator.requestSha256()));
        locator.requireOriginal(locator.role(), invocation);
        return new FinalizationIssued(invocation, role.joined().map(LanceCompactionJournal.Join::digest));
    }

    @Override
    public FinalizationIssued issueFinalization(FinalizationDispatch dispatch) {
        var digest = requireDispatch(dispatch);
        var intent = publication.reservation().fingerprint();
        var role = dispatch.lease().role();
        var prior = journal.role(call(), intent, role);
        if (prior.isPresent()) {
            var existing = prior.get();
            if (!existing.assignment().equals(assignment) || !existing.command().requestSha256().equals(digest)) {
                throw mismatch();
            }
            if (existing.joined().isEmpty()) {
                throw new IllegalStateException("Original Lance finalization remains unconfirmed, refusing redispatch");
            }
            if (role == PRODUCER) evidence(List.of()).reopen(existing, issued(existing).invocation());
            return issued(existing);
        }
        var command = new LanceCompactionFinalCommand(1, role, request.run().runId(), intent,
                UUID.randomUUID().toString().replace("-", ""), digest);
        var proposed = new Role(assignment, command, Optional.empty());
        journal.issue(call(), proposed);
        return issued(proposed);
    }

    @Override
    public FinalizationIssued reopenFinalization(FinalizationDispatch dispatch, SourcePrepareInvocation offered, Target worker) {
        var locator = LanceCompactionFinalCommand.from(dispatch.lease().role(), offered);
        if (!dispatch.privateEndpoint().toString().equals(offered.workerEndpoint())) throw mismatch();
        return reopenFinalization(dispatch, locator, worker);
    }

    @Override
    public FinalizationIssued reopenFinalization(FinalizationDispatch dispatch, LanceCompactionFinalCommand locator,
            Target worker) {
        dispatch.lease().requireLocal(worker);
        var row = original(dispatch);
        if (!row.command().equals(locator) || row.joined().isPresent()) throw mismatch();
        slots.parent().requireCurrent();
        return issued(row);
    }

    private MetaLanceFinalEvidence evidence(List<Settled> settled) {
        return new MetaLanceFinalEvidence(admission, publication.reopenVerifiedMetadata(), selected.members(), settled);
    }

    @Override
    public FinalizationIssued joinFinalization(FinalizationDispatch dispatch, LanceCompactionFinalJoin joined,
            Target worker, FinalizationDrain drain) {
        dispatch.lease().requireLocal(worker);
        if (dispatch.lease().role() != PRODUCER) throw mismatch();
        var row = original(dispatch);
        var proof = evidence(List.of()).verify(row, issued(row).invocation(), joined, drain);
        return join(row, proof);
    }

    private FinalizationIssued join(Role row, LanceCompactionJournal.Join proof) {
        var completed = new Role(row.assignment(), row.command(), Optional.of(proof));
        if (row.joined().isPresent()) {
            if (!row.equals(completed)) throw mismatch();
        } else {
            journal.join(call(), completed);
        }
        return issued(completed);
    }

    /** Settlement visitation reopens original pages and groups. Never enumerate provider keys. */
    private List<Settled> settled(SettlementSource settlements) {
        if (!publication.reservation().equals(reservation(settlements))) throw mismatch();
        var results = new ArrayList<Settled>();
        settlements.visit(page -> {
            if (!page.page().cursor().plan().equals(admission.plan())
                    || page.page().groups().size() != page.receipts().size()) throw mismatch();
            for (var receipt : page.receipts()) {
                if (results.size() >= org.pangrova.protocol.catalog.SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
                    throw mismatch();
                }
                results.add(reopenSettledStageObjects(admission, page.page().cursor().ordinal(), receipt));
            }
        });
        if (results.isEmpty()) throw mismatch();
        return List.copyOf(results);
    }

    @Override
    public void retainFinalObservation(FinalizationDispatch dispatch, SourcePrepareInvocation issued,
            SettlementSource settlements, LanceCompactionFinalJoin observed, Target worker, FinalizationDrain drain) {
        dispatch.lease().requireLocal(worker);
        var row = original(dispatch);
        if (dispatch.lease().role() != OBSERVER || !row.endpoint().toString().equals(issued.workerEndpoint())) throw mismatch();
        row.command().requireOriginal(OBSERVER, issued);
        var proof = evidence(settled(settlements)).verify(row, issued, observed, drain);
        join(row, proof);
    }

    @Override
    public Optional<LanceCompactionFinalJoin> reopenFinalObservation(FinalizationDispatch dispatch,
            SourcePrepareInvocation issued, SettlementSource settlements) {
        var row = original(dispatch);
        if (dispatch.lease().role() != OBSERVER || !row.endpoint().toString().equals(issued.workerEndpoint())) throw mismatch();
        row.command().requireOriginal(OBSERVER, issued);
        return row.joined().map(proof -> evidence(settled(settlements)).reopen(row, issued));
    }

    @Override
    public SourceSnapshot adoptFinalization(FinalizationAdoption adoption) {
        var dispatch = adoption.dispatch();
        dispatch.lease().requireLocal(adoption.authenticatedTarget());
        if (dispatch.lease().role() != OBSERVER) throw mismatch();
        var row = original(dispatch);
        var evidence = evidence(settled(adoption.settlements()));
        var reopened = evidence.reopen(row, issued(row).invocation());
        if (!reopened.equals(adoption.joined())) throw mismatch();
        var observed = ((LanceCompactionFinalJoin.Observation) reopened.outcome()).observed();
        var closure = LanceCompactionVerifiedClosure.reconcile(admission, evidence.metadata(),
                selected.members(), evidence.stages(), observed);
        var next = adoption.next();
        var base = admission.source().table();
        if (!next.key().equals(base.key()) || !next.tableId().equals(base.tableId())
                || !next.datasetUri().equals(base.datasetUri()) || next.generation() != base.generation()
                || next.version() != observed.version() || next.rows() != base.rows()
                || next.revision() != Math.incrementExact(base.revision())
                || !Arrays.equals(next.schemaSha256(), base.schemaSha256())) throw mismatch();
        var reservation = publication.reservation();
        var metadata = closure.finalMetadata();
        var manifest = metadata.manifest();
        var deployment = request.deployment();
        var accepted = new AcceptedSourceSnapshot(deployment, request.tenant(), next.tableId(), next.generation(),
                next.datasetUri(), next.version(), reservation.manifestRelativePath(), HEX.parseHex(manifest.sha256()),
                next.schemaSha256(), manifest.revision().sizeBytes(), "V2", reservation.fingerprint(),
                deployment.revision(), reservation.exactRevisionScopeSha256());
        var joined = row.joined().orElseThrow();
        var metrics = closure.publicationMetrics();
        var after = LanceCompactionAuthority.version(next.tableId(), next.version(), next.revision()).token();
        journal.adopt(call(), new LanceCompactionJournal.Adoption(reservation.fingerprint(),
                Sha256Digests.sha256Hex(next.payload()), next.rows(), joined.digest(), joined.closure().orElseThrow(),
                metrics.inputFilesReplaced(), metrics.outputFilesPublished(), after));
        return new SourceSnapshot(next, accepted);
    }

    private static SecurityException mismatch() {
        return new SecurityException("The original Lance publication, Worker assignment or receipt changed");
    }
}
