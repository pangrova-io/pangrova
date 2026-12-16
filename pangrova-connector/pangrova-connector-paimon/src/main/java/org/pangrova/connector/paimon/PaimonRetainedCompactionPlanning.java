package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.enums.PaimonRetainedCompactionCohort;
import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.CommitMessage;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonFrozenMemberPages;
import org.pangrova.protocol.catalog.PaimonObjectReservationAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStageOutputCommitment;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.function.Supplier;
import java.util.function.LongConsumer;

/**
 * Reopens the durable original maintenance owner through the official SDK on the same
 * retained filesystem route. This is a planning session, not a physical reservation,
 * dispatch grant, Worker drain, or publication. The caller must retain the host's
 * maintenance lease until all subsequent durable ownership steps complete.
 */
final class PaimonRetainedCompactionPlanning implements PaimonRetainedCompactionSession {
    private final PaimonCompactionAuthority.OriginalSource source;
    private final PaimonCompactionAuthority.Recorded recorded;
    private final PaimonCatalogAppendSession.AcceptedInput input;
    private final PaimonCompactionMaintenance maintenance;
    private final PaimonRetainedMowMaintenance mow;
    private final PaimonRetainedDynamicHashMaintenance dynamic;
    private final PaimonRetainedLookupMorMaintenance lookup;
    private final ObjectLocation location;
    private final Supplier<ObjectStoreAccessorProvider> stores;
    private final TableSchema schema;
    private final PaimonStageReadBudget workerReads;
    private final long rowBound;
    private boolean closed;
    private volatile PhysicalStage physicalStage;
    private volatile boolean cancellationRequested;

    private PaimonRetainedCompactionPlanning(PaimonCompactionAuthority.OriginalSource source,
            PaimonCompactionAuthority.Recorded recorded, PaimonCatalogAppendSession.AcceptedInput input,
            PaimonCompactionMaintenance maintenance, PaimonRetainedMowMaintenance mow,
            PaimonRetainedDynamicHashMaintenance dynamic, PaimonRetainedLookupMorMaintenance lookup,
            ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, TableSchema schema, PaimonStageReadBudget workerReads,
            long rowBound) {
        this.source = source;
        this.recorded = recorded;
        this.input = input;
        this.maintenance = maintenance;
        this.mow = mow;
        this.dynamic = dynamic;
        this.lookup = lookup;
        this.location = location;
        this.stores = stores;
        this.schema = schema;
        this.workerReads = workerReads;
        this.rowBound = rowBound;
    }

    static PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, PaimonCompactionGroupBudget groupBudget,
            PaimonManifestClosure.Budget schemaBudget, Runnable checkpoint) throws IOException {
        return open(authority, recorded, location, stores, groupBudget, schemaBudget, false, checkpoint);
    }

    static PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, PaimonCompactionGroupBudget groupBudget,
            PaimonManifestClosure.Budget schemaBudget, boolean qualifiedMow, Runnable checkpoint) throws IOException {
        return open(authority, recorded, location, stores, groupBudget, schemaBudget,
                qualifiedMow ? PaimonRetainedCompactionCohort.FIXED_MOW : PaimonRetainedCompactionCohort.ORIGINAL,
                checkpoint);
    }

    static PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, PaimonCompactionGroupBudget groupBudget,
            PaimonManifestClosure.Budget schemaBudget, PaimonRetainedCompactionCohort cohort,
            Runnable checkpoint) throws IOException {
        var opening = new Opening();
        try {
            return opening.open(authority, recorded, location, stores, groupBudget, schemaBudget, cohort,
                    checkpoint);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                opening.close();
            } catch (IOException | RuntimeException | Error close) {
                if (failure != close) failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    /** A Worker retains this owner before any SDK/provider acquisition can fail. */
    static final class Opening implements AutoCloseable {
        private boolean begun;
        private ObjectStoreAccessorProvider provider;
        private PaimonCatalogAppendSession.AcceptedInput input;
        private volatile PaimonRetainedCompactionPlanning session;
        private volatile boolean cancellationRequested;

        /** Cancels the stage the owned session opened so a Worker cancellation reaches the SDK. */
        void requestCancellation() {
            cancellationRequested = true;
            var current = session;
            if (current != null) {
                current.requestCancellation();
            }
        }

        PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority authority,
                PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
                Supplier<ObjectStoreAccessorProvider> stores, PaimonCompactionGroupBudget groupBudget,
                PaimonManifestClosure.Budget schemaBudget, Runnable checkpoint) throws IOException {
            return open(authority, recorded, location, stores, groupBudget, schemaBudget,
                    PaimonRetainedCompactionCohort.ORIGINAL, checkpoint);
        }

        PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority authority,
                PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
                Supplier<ObjectStoreAccessorProvider> stores, PaimonCompactionGroupBudget groupBudget,
                PaimonManifestClosure.Budget schemaBudget, boolean qualifiedMow, Runnable checkpoint)
                throws IOException {
            return open(authority, recorded, location, stores, groupBudget, schemaBudget,
                    qualifiedMow ? PaimonRetainedCompactionCohort.FIXED_MOW : PaimonRetainedCompactionCohort.ORIGINAL,
                    checkpoint);
        }

        PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority authority,
                PaimonCompactionAuthority.Recorded recorded, ObjectLocation location,
                Supplier<ObjectStoreAccessorProvider> stores, PaimonCompactionGroupBudget groupBudget,
                PaimonManifestClosure.Budget schemaBudget, PaimonRetainedCompactionCohort cohort, Runnable checkpoint)
                throws IOException {
            var source = new PaimonCompactionAuthority.OriginalSource() {
                @Override public PaimonCompactionAuthority.Recorded recorded() { return recorded; }

                @Override public void requireActive() {
                    var original = recorded.admission();
                    if (!recorded.equals(authority.reopenRecorded(
                            original.key(), original.principal(), original.run()))) {
                        throw new IllegalStateException(
                                "Paimon retained plan differs from its durable original owner");
                    }
                }

                @Override public List<CatalogObjectMembership.Receipt> originalMembers(long start, int limit) {
                    return authority.originalMembers(recorded, start, limit);
                }

                @Override public java.util.Optional<CatalogObjectMembership.Receipt> originalMember(String uri) {
                    return authority.originalMember(recorded, uri);
                }
            };
            return open(source, location, stores, groupBudget, schemaBudget, null, 0, cohort, checkpoint);
        }

        PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority.OriginalSource source,
                ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores,
                PaimonCompactionGroupBudget groupBudget, PaimonManifestClosure.Budget schemaBudget,
                Runnable checkpoint) throws IOException {
            return open(source, location, stores, groupBudget, schemaBudget, null, 0, checkpoint);
        }

        PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority.OriginalSource source,
                ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores,
                PaimonCompactionGroupBudget groupBudget, PaimonManifestClosure.Budget schemaBudget,
                PaimonStageReadBudget workerReads, long rowBound, Runnable checkpoint) throws IOException {
            return open(source, location, stores, groupBudget, schemaBudget, workerReads, rowBound, false, checkpoint);
        }

        PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority.OriginalSource source,
                ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores,
                PaimonCompactionGroupBudget groupBudget, PaimonManifestClosure.Budget schemaBudget,
                PaimonStageReadBudget workerReads, long rowBound, boolean qualifiedMow,
                Runnable checkpoint) throws IOException {
            return open(source, location, stores, groupBudget, schemaBudget, workerReads, rowBound,
                    qualifiedMow ? PaimonRetainedCompactionCohort.FIXED_MOW : PaimonRetainedCompactionCohort.ORIGINAL,
                    checkpoint);
        }

        PaimonRetainedCompactionPlanning open(PaimonCompactionAuthority.OriginalSource source,
                ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores,
                PaimonCompactionGroupBudget groupBudget, PaimonManifestClosure.Budget schemaBudget,
                PaimonStageReadBudget workerReads, long rowBound, PaimonRetainedCompactionCohort cohort,
                Runnable checkpoint) throws IOException {
            var recorded = source.recorded();
            if (begun) throw new IllegalStateException("Original Paimon opening already started");
            begun = true;
            if (cancellationRequested) throw new CancellationException("Paimon opening cancellation requested");
            checkpoint.run();
            source.requireActive();
            var admission = recorded.admission();
            var publication = admission.publication();
            input = PaimonCatalogAppendSession.openOriginalCompact(source, location, () -> {
                provider = Objects.requireNonNull(stores.get());
                return provider;
            }, workerReads == null ? ignored -> {} : workerReads, checkpoint, this::requireLocalOpeningActive);
            provider = null; // The created FileIO owns the provider now.
            var snapshot = input.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(input.head(), publication.root().schemaFingerprint(),
                    snapshot, input.io(), schemaBudget);
            var table = FileStoreTableFactory.create(input.io(), new Path(input.head().tableRoot()),
                    bound.schema(), PaimonCatalogAppendSession.environment(input.loader(), null));
            source.requireActive();
            checkpoint.run();
            PaimonRetainedMowMaintenance mow = null;
            PaimonCompactionMaintenance maintenance = null;
            PaimonRetainedDynamicHashMaintenance dynamic = null;
            PaimonRetainedLookupMorMaintenance lookup = null;
            if (cohort == PaimonRetainedCompactionCohort.LOOKUP_MOR) {
                var original = PaimonSnapshotCommitPolicy.verifyLookupMorOriginal(
                        input.head(), snapshot, bound, input.io(), publication, checkpoint);
                lookup = new PaimonRetainedLookupMorMaintenance(admission, table, snapshot, original, groupBudget);
            } else if (cohort == PaimonRetainedCompactionCohort.DYNAMIC_HASH) {
                var original = PaimonSnapshotCommitPolicy.dynamicHashPlanningSelection(
                        input.head(), snapshot, bound, input.io(), publication, checkpoint);
                dynamic = new PaimonRetainedDynamicHashMaintenance(admission, table, snapshot, original, groupBudget);
            } else if (cohort == PaimonRetainedCompactionCohort.FIXED_MOW) {
                var inventory = PaimonSnapshotCommitPolicy.mowPlanningSelection(input.head(), snapshot, bound,
                        input.io(), publication, checkpoint);
                mow = new PaimonRetainedMowMaintenance(admission, table, snapshot,
                        inventory, input.io().retainedInventory(), groupBudget);
            } else {
                maintenance = PaimonFixedPrimaryKeyCompaction.supports(table)
                        ? PaimonCompactionMaintenance.fixedPrimaryKey(() -> table, groupBudget, () -> {
                            throw new UnsupportedOperationException("Retained planning has no Worker spool authority");
                        }, admission) : new PaimonCompactionMaintenance(table, groupBudget, admission);
            }
            session = new PaimonRetainedCompactionPlanning(source, recorded, input,
                    maintenance, mow, dynamic, lookup, location, stores, bound.schema(), workerReads, rowBound);
            input = null; // The session owns the complete accepted input.
            if (cancellationRequested) session.requestCancellation();
            return session;
        }

        private void requireLocalOpeningActive() {
            if (cancellationRequested || Thread.currentThread().isInterrupted()) {
                throw new CancellationException("Paimon original member capture was cancelled");
            }
        }

        @Override public void close() throws IOException {
            if (session != null) {
                session.close();
                session = null;
            }
            if (input != null) {
                input.close();
                input = null;
            }
            if (provider != null) {
                provider.close();
                provider = null;
            }
        }
    }

    @Override
    public synchronized CompactionPlan plan(CompactionPlan.Budget budget, Runnable checkpoint) {
        requireActive(checkpoint);
        var admission = recorded.admission();
        var root = admission.publication().root();
        var identity = new TableIdentity("PAIMON", root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint());
        try {
            var result = lookup != null ? lookup.plan(identity, budget, checkpoint)
                    : dynamic != null ? dynamic.plan(admission.run(), identity, budget, checkpoint)
                    : mow == null ? maintenance.plan(admission.run(), identity, budget, checkpoint)
                            : mow.plan(admission.run(), identity, budget, checkpoint);
            requireActive(checkpoint);
            return result;
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException("Cannot reopen the original Paimon compaction plan", failure);
        }
    }

    @Override
    public synchronized CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable checkpoint) {
        requireActive(checkpoint);
        try {
            var result = lookup != null ? lookup.nextPage(cursor, checkpoint)
                    : dynamic != null ? dynamic.nextPage(cursor, checkpoint)
                    : mow == null ? maintenance.nextPage(cursor, checkpoint) : mow.nextPage(cursor, checkpoint);
            requireActive(checkpoint);
            return result;
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException("Cannot reopen the original Paimon compaction page", failure);
        }
    }

    @Override
    public synchronized List<CatalogObjectMembership.ExactReceipt> retainedInputs(CompactionPlanPage page,
            CompactionPlan.Group group, Runnable checkpoint) throws IOException {
        requireActive(checkpoint);
        var result = lookup != null ? lookup.retainedInputs(page, group, checkpoint)
                : dynamic != null ? dynamic.retainedInputs(page, group, checkpoint)
                : mow == null ? maintenance.retainedInputs(page, group, checkpoint)
                        : mow.retainedInputs(page, group, checkpoint);
        requireActive(checkpoint);
        return result;
    }

    /**
     * Executes exactly one original Worker group with the supplied host-fenced
     * physical reservation session. Returns exact immutable output evidence only
     * after SDK writers, executor and provider resources close successfully.
     * Neither this result nor the session implies durable Worker drain or publication.
     */
    @Override
    public synchronized StageResult stage(CompactionPlanPage page, CompactionStage.Attempt attempt,
            PaimonCompactionAuthority.StageReservations reservations, java.nio.file.Path drafts,
            java.nio.file.Path spill, long fileBytes, long spoolBytes, Runnable checkpoint) throws IOException {
        Objects.requireNonNull(reservations);
        if (!attempt.plan().equals(page.cursor().plan()) || !recorded.equals(reservations.recorded())
                || !attempt.equals(reservations.attempt())) {
            throw new IllegalArgumentException("Paimon compaction stage differs from its original Worker attempt");
        }
        Runnable active = () -> {
            requireNotCancelled();
            checkpoint.run();
            reservations.requireActive();
        };
        requireActive(active);
        if (physicalStage != null) {
            throw new IllegalStateException("An original Paimon physical stage has not joined");
        }
        // Re-open the official original plan and verify the exact selected input receipts
        // before opening a write-capable provider or allocating a draft.
        retainedInputs(page, attempt.group(), active);
        var publication = recorded.admission().publication();
        var stagedPlan = new PaimonStagedObject.Plan(publication.root(), publication.revision(), publication.snapshot(),
                recorded.admission().fingerprint());
        var prior = input.io().retainedInventory();
        // A restart or a lost reply must not produce another set of SDK names for this attempt.
        reservations.beginStage();
        active.run();
        StageResult result;
        // A failed SDK writer close must leave the exact sub-owner reachable by
        // the Worker lease. Do not close its FileIO before the writer has joined.
        physicalStage = new PhysicalStage(Objects.requireNonNull(stores.get()));
        try {
            var io = physicalStage.open(stagedPlan, prior, reservations, drafts, fileBytes, spoolBytes, active);
            var table = FileStoreTableFactory.create(io, new Path(publication.root().scope().tableRoot()), schema,
                    PaimonCatalogAppendSession.environment(input.loader(), null));
            physicalStage.sdk = openSdkStage(table, page, attempt, spill, active);
            if (cancellationRequested) physicalStage.requestCancellation();
            var executed = physicalStage.sdk.execute(active);
            physicalStage.closeSdk();
            active.run();
            var scope = publication.root().scope();
            var physical = exactOutputs(scope, prior, io.freezeStageOutputs(scope), executed, active);
            var receipt = PaimonCompactionMaintenance.receiptFor(attempt, executed);
            if (receipt.outputFiles() > attempt.plan().budget().maxOutputFilesPerGroup()
                    || receipt.outputBytes() > attempt.plan().budget().maxOutputBytesPerGroup()) {
                throw new IOException("Retained Paimon stage output exceeds its admitted Worker budget");
            }
            result = new StageResult(receipt, physical);
            closePhysicalStage();
        } catch (IOException | RuntimeException | Error failure) {
            try {
                closePhysicalStage();
            } catch (IOException | RuntimeException | Error close) {
                if (close != failure) failure.addSuppressed(close);
            }
            throw failure;
        }
        requireActive(active);
        reservations.sealOutputs(result.receipt(), PaimonStageOutputCommitment.selected(
                publication.root().scope(), result.outputs()));
        requireActive(active);
        return result;
    }

    private PaimonAppendCompactionStage openSdkStage(FileStoreTable table, CompactionPlanPage page,
            CompactionStage.Attempt attempt, java.nio.file.Path spill, Runnable active) throws IOException {
        if (lookup != null) {
            if (workerReads == null || rowBound <= 0) {
                throw new IOException("LOOKUP stage requires the original cumulative Worker grant");
            }
            return lookup.openStage(table, attempt, spill, rowBound, active);
        }
        if (dynamic != null) {
            if (workerReads == null || rowBound <= 0) {
                throw new IOException("Dynamic Paimon stage requires the original cumulative Worker grant");
            }
            return dynamic.openStage(table, page, attempt, spill, rowBound, active);
        }
        if (mow != null) {
            if (workerReads == null || rowBound <= 0) {
                throw new IOException("MOW stage requires the original cumulative Worker grant");
            }
            return mow.openStage(table, attempt, spill, rowBound, active);
        }
        if (!maintenance.fixedPrimaryKey()) return maintenance.openRetainedStage(table, attempt, spill, active);
        if (workerReads == null || rowBound <= 0) {
            throw new IOException("Fixed primary-key stage requires the original cumulative Worker grant");
        }
        return maintenance.openFixedKeyStage(table, page, attempt, spill, rowBound, active);
    }

    /**
     * Requests cooperative cancellation of the SDK stage this session owns.
     *
     * <p>The Worker interrupts its runner, but the SDK runs part of a rewrite on an executor that the
     * interrupted thread never joins, so the stage has to learn the request itself. No drain is claimed:
     * the caller still joins the stage through the lease.</p>
     */
    void requestCancellation() {
        // The stage itself holds the session monitor during ordinary SDK work.
        // Publish the stop request without waiting for that work to return.
        cancellationRequested = true;
        var current = physicalStage;
        if (current != null) current.requestCancellation();
    }

    private void closePhysicalStage() throws IOException {
        if (physicalStage != null) {
            physicalStage.close();
            physicalStage = null;
        }
    }

    /** Stores the exact SDK and provider owner until both actually join, in dependency order. */
    private final class PhysicalStage implements AutoCloseable {
        private ObjectStoreAccessorProvider provider;
        private PaimonSharedObjectFileIO io;
        private volatile PaimonAppendCompactionStage sdk;

        PhysicalStage(ObjectStoreAccessorProvider provider) { this.provider = provider; }

        PaimonSharedObjectFileIO open(PaimonStagedObject.Plan plan, PaimonRetainedObjects prior,
                PaimonCompactionAuthority.StageReservations reservations, java.nio.file.Path drafts,
                long fileBytes, long spoolBytes, Runnable active) throws IOException {
            LongConsumer charge = workerReads == null ? ignored -> {} : workerReads;
            io = PaimonSharedObjectFileIO.staging(plan, input.loader(), Optional.of(prior), reservations,
                    location, provider, drafts, fileBytes, spoolBytes, charge, active);
            provider = null; // FileIO now owns the original provider.
            return io;
        }

        /** Cooperative cancellation for the stage currently inside the SDK call, if any. */
        void requestCancellation() {
            var stage = sdk;
            if (stage != null) {
                stage.requestCancellation();
            }
        }

        void closeSdk() throws IOException {
            if (sdk != null) {
                sdk.close();
                sdk = null;
            }
        }

        @Override public void close() throws IOException {
            closeSdk();
            if (io != null) {
                io.close();
                io = null;
            }
            if (provider != null) {
                provider.close();
                provider = null;
            }
        }
    }

    @Override
    public synchronized PaimonRetainedPublication publish(CompactionPlan plan,
            PaimonCompactionAuthority.Preparation preparation, java.nio.file.Path drafts,
            long fileBytes, long spoolBytes, Runnable checkpoint) throws Exception {
        var completed = preparation.completed();
        if (!recorded.equals(completed.recorded())) {
            throw new IllegalArgumentException("Paimon preparation differs from the original completed owner");
        }
        Runnable active = () -> {
            checkpoint.run();
            completed.requireActive();
        };
        requireActive(active);
        if (!plan(plan.budget(), active).equals(plan)) {
            throw new IllegalArgumentException("Paimon preparation differs from its exact original plan");
        }
        var publication = recorded.admission().publication();
        var parent = input.loader().load().orElseThrow();
        var prior = input.io().retainedInventory();
        var stagedPlan = new PaimonStagedObject.Plan(publication.root(), publication.revision(), publication.snapshot(),
                recorded.admission().fingerprint());
        var existing = preparation.restore();
        if (existing.isPresent()) {
            var proposal = existing.orElseThrow();
            PaimonPreparedCompactionCommit.requireProposal(stagedPlan, input.loader().snapshotUuid(), proposal);
            active.run();
            return PaimonPreparedCompactionCommit.requirePublished(stagedPlan, proposal, preparation.publish(proposal));
        }
        var originalTable = FileStoreTableFactory.create(input.io(), new Path(publication.root().scope().tableRoot()),
                schema, PaimonCatalogAppendSession.environment(input.loader(), null));
        var fixed = maintenance != null && maintenance.fixedPrimaryKey()
                ? maintenance.fixedSelection(originalTable, parent, plan.budget(), active) : null;
        var original = maintenance == null ? null
                : fixed == null ? originalAppendSelection(originalTable, parent, active) : fixed.physical();
        preparation.begin();
        try (var io = openStage(stagedPlan, prior, preparation, drafts, fileBytes, spoolBytes)) {
            var stagedTable = FileStoreTableFactory.create(io, new Path(publication.root().scope().tableRoot()), schema,
                    PaimonCatalogAppendSession.environment(input.loader(), null));
            var settled = reopenCompleted(plan, completed, io, stagedTable, active);
            var messages = settled.messages();
            var effects = settled.effects();
            PaimonPreparedCompactionCommit.Candidate candidate =
                    snapshot -> openCandidate(io, publication.root().scope());
            var callback = lookup != null
                    ? PaimonPreparedCompactionCommit.lookupMor(stagedPlan, input.loader().snapshotUuid(), parent,
                            lookup.original(), messages.stream()
                                    .map(org.apache.paimon.table.sink.CommitMessageImpl.class::cast).toList(),
                            preparation, candidate, active)
                    : dynamic != null
                    ? PaimonPreparedCompactionCommit.dynamicHash(stagedPlan, input.loader().snapshotUuid(), parent,
                            dynamic.original(), effects, preparation, candidate, active)
                    : mow != null ? PaimonPreparedCompactionCommit.fixedMow(stagedPlan, input.loader().snapshotUuid(),
                            parent, mow.original(), effects, preparation, candidate, active)
                    : fixed == null ? new PaimonPreparedCompactionCommit(stagedPlan,
                            input.loader().snapshotUuid(), parent, original,
                            effects.stream().map(PaimonCompactionStageMessage.Verified::effect).toList(),
                            preparation, candidate, active)
                    : PaimonPreparedCompactionCommit.fixedPrimaryKey(stagedPlan, input.loader().snapshotUuid(), parent,
                            fixed, effects, preparation, candidate, active);
            try (callback; var commit = FileStoreTableFactory.create(io,
                    new Path(publication.root().scope().tableRoot()),
                    schema, PaimonCatalogAppendSession.environmentWithCommit(input.loader(), () -> callback))
                    .copyWithoutTimeTravel(java.util.Map.of(
                            org.apache.paimon.CoreOptions.COMMIT_MAX_RETRIES.key(), "0"))
                    .newCommit(stagedPlan.fingerprint())) {
                commit.withOperation(Snapshot.Operation.WRITE);
                // The verified original SDK messages are already decoded. The callback
                // independently owns only the immutable before/after file effects.
                commit.commit(messages);
                return callback.result();
            }
        }
    }

    private record CompletedEffects(List<CommitMessage> messages,
            List<PaimonCompactionStageMessage.Verified> effects) {}

    private CompletedEffects reopenCompleted(CompactionPlan plan, PaimonCompactionAuthority.CompletedStages completed,
            PaimonSharedObjectFileIO io, FileStoreTable stagedTable, Runnable active) throws IOException {
        var messages = new ArrayList<CommitMessage>();
        var effects = new ArrayList<PaimonCompactionStageMessage.Verified>();
        long messageBytes = 0;
        var cursor = CompactionPlanPage.Cursor.start(plan);
        while (true) {
            active.run();
            var page = nextPage(cursor, active);
            var settled = completed.page(page);
            if (!page.equals(settled.page())) throw new IOException("Paimon completed page differs from SDK plan");
            for (int i = 0; i < settled.attempts().size(); i++) {
                var attempt = settled.attempts().get(i);
                var receipt = settled.receipts().get(i);
                for (var member : completed.outputs(attempt, receipt)) {
                    active.run();
                    io.admitVerified(member.reservation(), member.receipt());
                }
            }
            var pageEffects = lookup != null
                    ? lookup.verifyStagedPage(stagedTable, page, settled.attempts(), settled.receipts(), active)
                    : dynamic != null
                    ? dynamic.verifyStagedPage(stagedTable, page, settled.attempts(), settled.receipts(), active)
                    : mow == null ? maintenance.verifyStagedPage(stagedTable, page,
                            settled.attempts(), settled.receipts(), active)
                            : mow.verifyStagedPage(stagedTable, page, settled.attempts(), settled.receipts(), active);
            for (var message : pageEffects) {
                messageBytes = Math.addExact(messageBytes, message.wireBytes());
                if (messages.size() >= PaimonManifestClosure.Budget.MAX_OBJECTS
                        || messageBytes > PaimonManifestClosure.Budget.MAX_PATH_BYTES) {
                    throw new IOException("Paimon completed SDK effects exceed the retained preparation budget");
                }
                messages.add(message.message());
                effects.add(message);
            }
            if (page.next().isEmpty()) break;
            cursor = page.next().orElseThrow();
        }
        return new CompletedEffects(List.copyOf(messages), List.copyOf(effects));
    }

    private PaimonManifestClosure.Selection originalAppendSelection(FileStoreTable originalTable,
            org.apache.paimon.Snapshot parent, Runnable active) throws IOException {
        return switch (recorded.admission().source().kind()) {
            case COMPACT -> PaimonManifestClosure.inspectCompactionSelection(originalTable, parent, input.io(),
                    PaimonManifestClosure.Budget.maximum(), active);
            case APPEND -> input.loader().compactionHistory()
                    ? PaimonManifestClosure.inspectAppendCompactedBase(originalTable, parent, input.io(),
                            PaimonManifestClosure.Budget.maximum(), active)
                    : PaimonManifestClosure.inspectAppendSelection(originalTable, parent, input.io(),
                            PaimonManifestClosure.Budget.maximum(), active);
        };
    }

    private PaimonSharedObjectFileIO openCandidate(PaimonSharedObjectFileIO staging,
            CatalogObjectMembership.Scope scope) throws IOException {
        var inventory = staging.freezeStagedMembers();
        var owner = Objects.requireNonNull(stores.get());
        try {
            return PaimonSharedObjectFileIO.retained(scope.tableRoot(), location, owner, inventory);
        } catch (RuntimeException | Error failure) {
            try {
                owner.close();
            } catch (RuntimeException | Error close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    private PaimonSharedObjectFileIO openStage(PaimonStagedObject.Plan plan, PaimonRetainedObjects prior,
            PaimonObjectReservationAuthority reservations, java.nio.file.Path drafts,
            long fileBytes, long spoolBytes) throws IOException {
        var owner = Objects.requireNonNull(stores.get());
        try {
            return PaimonSharedObjectFileIO.staging(plan, input.loader(), Optional.of(prior), reservations,
                    location, owner, drafts, fileBytes, spoolBytes);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                owner.close();
            } catch (RuntimeException | Error close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    private static List<CatalogObjectMembership.ExactReceipt> exactOutputs(CatalogObjectMembership.Scope scope,
            PaimonRetainedObjects prior, java.util.Map<String, PaimonRetainedObjects.Member> inventory,
            PaimonAppendCompactionStage.Result executed, Runnable active) throws IOException {
        var seen = new HashSet<String>();
        var receipts = new ArrayList<CatalogObjectMembership.ExactReceipt>();
        long bytes = 0;
        var physical = executed.physicalOutputs();
        for (var object : physical) {
            active.run();
            var member = inventory.get(object.uri());
            if (prior.findMember(object.uri()).isPresent() || member == null || !seen.add(object.uri())) {
                throw new IOException("Retained Paimon stage output is not a fresh exact acknowledged object");
            }
            var receipt = new CatalogObjectMembership.ExactReceipt(object.uri(),
                    member.revision(), member.sha256());
            var row = receipt.toMembershipReceipt(scope);
            if (object.expectedBytes() >= 0 && object.expectedBytes() != row.bytes()) {
                throw new IOException("Retained Paimon stage output differs from the SDK physical size");
            }
            bytes = Math.addExact(bytes, row.bytes());
            receipts.add(receipt);
        }
        if (inventory.size() != receipts.size()
                || executed.output().physicalObjects() != receipts.size() || executed.output().bytes() != bytes) {
            throw new IOException("Retained Paimon stage has an unaccounted physical output");
        }
        return List.copyOf(receipts);
    }

    private void requireNotCancelled() {
        if (cancellationRequested) throw new CancellationException("Paimon retained stage cancellation requested");
    }

    private void requireActive(Runnable checkpoint) {
        requireNotCancelled();
        if (closed) throw new IllegalStateException("Paimon retained planning session is closed");
        checkpoint.run();
        source.requireActive();
    }

    static Iterator<CatalogObjectMembership.Receipt> originalMembers(long count,
            PaimonCompactionAuthority.OriginalSource source, Runnable checkpoint) {
        return originalMembers(count, source, checkpoint, () -> {});
    }

    static Iterator<CatalogObjectMembership.Receipt> originalMembers(long count,
            PaimonCompactionAuthority.OriginalSource source, Runnable pageCheckpoint, Runnable consumeCheckpoint) {
        return PaimonFrozenMemberPages.open(count, source::originalMembers, () -> {
            pageCheckpoint.run();
            source.requireActive();
        }, consumeCheckpoint);
    }

    @Override
    public synchronized void close() throws IOException {
        closed = true;
        if (maintenance != null) {
            maintenance.releaseOriginalGroups();
        } else if (mow != null) {
            mow.releasePlan();
        } else if (lookup != null) {
            lookup.releasePlan();
        } else {
            dynamic.releasePlan();
        }
        closePhysicalStage();
        input.close();
    }
}
