package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.enums.PaimonRetainedCompactionCohort;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.RecordedCompactionPlanningFactory;
import org.pangrova.protocol.maintenance.CompactionStageCodec;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Coordinator-only retained Paimon maintenance. Plans the original catalog snapshot, verifies
 * durable Worker settlements and invokes the SDK's atomic publication authority. The local
 * stage method cannot substitute for an independently issued Worker.
 */
@Internal
final class PaimonRetainedCompactionMaintenance implements RecordedCompactionPlanningFactory.Lease {
    /** Exact table and original run selected by the host; the catalog rechecks this admission. */
    record Target(SourceTableKey key, String principal, ConnectorMaintenanceRun run,
            PaimonServingCatalog.Selected selected) {
        Target {
            Objects.requireNonNull(key);
            Objects.requireNonNull(run);
            Objects.requireNonNull(selected);
            var root = selected.publication().root();
            if (principal == null || principal.isBlank() || !key.tenant().equals(root.tenant())
                    || !key.table().schema().equals(root.schema()) || !key.table().table().equals(root.table())
                    || !run.versionBefore().equals(PaimonCompactionAuthority.version(selected.publication()).token())) {
                throw new IllegalArgumentException("Paimon maintenance target differs from its exact original source");
            }
        }
    }

    /** Every plan session closes in its own operation. The host joins page cursors before releasing this lease. */
    @Override public synchronized void close() {
        recorded = null;
        originalPlan = null;
        proven = null;
    }

    private final Target target;
    private final PaimonRetainedCompactionCohort cohort;
    private final PaimonCompactionAuthority authority;
    private final ObjectLocation location;
    private final Path drafts;
    private final Function<StorageProfile, ObjectStoreAccessorProvider> providers;
    private final PaimonSdkCatalogFormat format = new PaimonSdkCatalogFormat();
    private PaimonCompactionAuthority.Recorded recorded;
    private CompactionPlan originalPlan;
    private SettlementProof proven;

    /** Creates a format-owned coordinator view; no provider or durable maintenance owner is opened here. */
    PaimonRetainedCompactionMaintenance(Target target, PaimonCompactionAuthority authority,
            Map<String, String> resolvedCatalog, Path drafts,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers) {
        this(target, authority, resolvedCatalog, drafts, providers, false);
    }

    PaimonRetainedCompactionMaintenance(Target target, PaimonCompactionAuthority authority,
            Map<String, String> resolvedCatalog, Path drafts,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers, boolean mow) {
        this(target, authority, resolvedCatalog, drafts, providers,
                mow ? PaimonRetainedCompactionCohort.FIXED_MOW : PaimonRetainedCompactionCohort.ORIGINAL);
    }

    PaimonRetainedCompactionMaintenance(Target target, PaimonCompactionAuthority authority,
            Map<String, String> resolvedCatalog, Path drafts,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers, PaimonRetainedCompactionCohort cohort) {
        this.cohort = Objects.requireNonNull(cohort);
        this.target = Objects.requireNonNull(target);
        this.authority = Objects.requireNonNull(authority);
        this.drafts = Objects.requireNonNull(drafts);
        this.providers = Objects.requireNonNull(providers);
        var scope = target.selected().publication().root().scope();
        location = PaimonObjectStoreCatalog.retainedRoute(resolvedCatalog, scope.tableRoot());
        PaimonCatalogAppendSession.requireRetainedRoute(scope, location);
    }

    @Override
    public synchronized CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity admittedTable,
            CompactionPlan.Budget budget, Runnable checkpoint) {
        if (!target.run().equals(run) || !tableIdentity().equals(admittedTable)) {
            throw new IllegalArgumentException("Paimon compaction differs from its original run or table");
        }
        requireBudget(budget);
        checkpoint.run();
        var owner = authority.admit(target.key(), target.principal(), run);
        requireOriginal(owner);
        try (var session = open(owner, budget, checkpoint)) {
            var plan = session.plan(budget, checkpoint);
            if (!admittedTable.equals(plan.table()) || (originalPlan != null && !originalPlan.equals(plan))) {
                throw new IllegalStateException("Paimon compaction plan differs from its original admission");
            }
            recorded = owner;
            originalPlan = plan;
            return plan;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot plan retained Paimon compaction", failure);
        }
    }

    @Override
    public synchronized CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable checkpoint) {
        requirePlan(cursor.plan());
        try (var session = open(original(), cursor.plan().budget(), checkpoint)) {
            return session.nextPage(cursor, checkpoint);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot reopen retained Paimon compaction page", failure);
        }
    }

    @Override
    public synchronized Optional<PlanPageSource> planPages(CompactionPlan plan, Runnable checkpoint) {
        requirePlan(plan);
        return Optional.of(visitor -> visitOriginalPlan(plan, visitor, checkpoint));
    }

    private synchronized void visitOriginalPlan(CompactionPlan plan, Consumer<CompactionPlanPage> visitor,
            Runnable checkpoint) {
        try (var cursor = openPlanCursor(plan, checkpoint).orElseThrow()) {
            while (true) {
                var page = cursor.next(checkpoint);
                visitor.accept(page);
                checkpoint.run();
                if (page.next().isEmpty()) return;
            }
        }
    }

    @Override
    public synchronized Optional<PlanPageCursor> openPlanCursor(CompactionPlan plan, Runnable checkpoint) {
        requirePlan(plan);
        try {
            return Optional.of(new OriginalPlanCursor(open(original(), plan.budget(), checkpoint), plan));
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot open retained Paimon metadata traversal", failure);
        }
    }

    private static final class OriginalPlanCursor implements PlanPageCursor {
        private PaimonRetainedCompactionSession session;
        private CompactionPlanPage.Cursor cursor;

        OriginalPlanCursor(PaimonRetainedCompactionSession session, CompactionPlan plan) {
            this.session = session;
            cursor = CompactionPlanPage.Cursor.start(plan);
        }

        @Override
        public CompactionPlanPage next(Runnable checkpoint) {
            if (session == null || cursor == null) {
                throw new IllegalStateException("Original Paimon metadata traversal is complete");
            }
            checkpoint.run();
            var page = session.nextPage(cursor, checkpoint);
            cursor = page.next().orElse(null);
            return page;
        }

        @Override
        public void close() {
            if (session == null) return;
            try {
                session.close();
                session = null;
                cursor = null;
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot close retained Paimon metadata traversal", failure);
            }
        }
    }

    @Override
    public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
        throw new UnsupportedOperationException("Retained Paimon compaction requires its independently issued Worker");
    }

    /** The retained admission's own authority settles the no-rewrite terminal with the empty page. */
    @Override
    public boolean settlesDurableNoRewrite() {
        return true;
    }

    @Override
    public synchronized void completeNoRewrite(CompactionPlan plan, CompactionPlanPage empty, Runnable checkpoint) {
        requirePlan(plan);
        if (!empty.cursor().equals(CompactionPlanPage.Cursor.start(plan)) || !empty.groups().isEmpty()
                || empty.next().isPresent()) {
            throw new IllegalArgumentException("Paimon no-rewrite requires its exact first empty terminal page");
        }
        checkpoint.run();
        if (authority.noRewriteCompleted(recorded, empty)) return;
        var current = original();
        try (var session = open(current, plan.budget(), checkpoint)) {
            // A durable empty page alone is not proof. Reconstruct the official
            // SDK plan from the same original snapshot before terminal settlement.
            if (!session.nextPage(empty.cursor(), checkpoint).equals(empty)) {
                throw new IllegalStateException("Paimon SDK plan contains physical compaction work");
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot verify the original Paimon no-rewrite plan", failure);
        }
        checkpoint.run();
        authority.completeNoRewrite(current, empty);
        if (!authority.noRewriteCompleted(current, empty)) {
            throw new IllegalStateException("Paimon no-rewrite terminal receipt is unavailable");
        }
    }

    /** Restore the existing admission without planning again or granting any stage dispatch. */
    synchronized Publication publishRecovered(CompactionPlan plan, SettlementSource settlements, Runnable checkpoint) {
        if (recorded != null || !target.run().equals(plan.run()) || !tableIdentity().equals(plan.table())) {
            throw new SecurityException("Recovered Paimon plan changed table or run");
        }
        requireBudget(plan.budget());
        checkpoint.run();
        recorded = original();
        originalPlan = plan;
        return publish(plan, settlements, checkpoint);
    }

    @Override
    public synchronized Publication publish(CompactionPlan plan, SettlementSource settlements, Runnable checkpoint) {
        requirePlan(plan);
        var owner = recorded;
        // A previous SDK invocation may have committed the exact pointer and terminal
        // maintenance outcome before its response or local cleanup completed.
        if (authority.published(owner).isPresent()) {
            var replay = SettlementProof.read(plan, settlements, null, checkpoint);
            if (proven == null || !proven.equals(replay)) {
                throw new IllegalStateException("Paimon replay differs from its originally verified settlements");
            }
            return replay.publication(true);
        }
        var current = original();
        var preparation = authority.prepare(current, format);
        var accepted = SettlementProof.read(plan, settlements, preparation.completed(), checkpoint);
        if (proven != null && !proven.equals(accepted)) {
            throw new IllegalStateException("Paimon settlement replay differs from its original verified chain");
        }
        proven = accepted;
        checkpoint.run();
        try (var session = open(current, plan.budget(), checkpoint);
             var local = PublicationDraft.open(drafts)) {
            var result = session.publish(plan, preparation, local.path(), PaimonSharedObjectFileIO.MAX_METADATA_BYTES,
                    PaimonWriteStage.MAX_SPOOL_BYTES, checkpoint);
            if (authority.published(current).filter(result::equals).isEmpty()) {
                throw new IllegalStateException("Paimon SDK result has no exact durable accepted publication");
            }
            return accepted.publication(false);
        } catch (RuntimeException | Error failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Retained Paimon publication did not return a complete decision", failure);
        }
    }

    private TableIdentity tableIdentity() {
        var root = target.selected().publication().root();
        return new TableIdentity("PAIMON", root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint());
    }

    private void requireOriginal(PaimonCompactionAuthority.Recorded owner) {
        var admitted = owner.admission();
        var selected = target.selected();
        if (!admitted.key().equals(target.key()) || !admitted.principal().equals(target.principal())
                || !admitted.run().equals(target.run()) || !admitted.publication().equals(selected.publication())
                || !admitted.seed().equals(selected.seed()) || !admitted.declaration().equals(selected.declaration())
                || (recorded != null && !owner.equals(recorded))) {
            throw new IllegalStateException("Paimon maintenance owner differs from the selected original source");
        }
    }

    private PaimonCompactionAuthority.Recorded original() {
        var owner = authority.reopenRecorded(target.key(), target.principal(), target.run());
        requireOriginal(owner);
        return owner;
    }

    private void requirePlan(CompactionPlan plan) {
        if (originalPlan == null || !originalPlan.equals(plan)) {
            throw new IllegalArgumentException("Expected the exact originally admitted Paimon compaction plan");
        }
    }

    private static void requireBudget(CompactionPlan.Budget budget) {
        if (budget.maxInputBytesPerGroup() == Long.MAX_VALUE
                || budget.maxWorkingSetBytesPerGroup() == Long.MAX_VALUE
                || budget.maxOutputBytesPerGroup() > PaimonWriteStage.MAX_SPOOL_BYTES) {
            throw new IllegalArgumentException("Retained Paimon requires finite admitted Worker resource bounds");
        }
    }

    private PaimonRetainedCompactionSession open(PaimonCompactionAuthority.Recorded owner,
            CompactionPlan.Budget budget, Runnable checkpoint) throws IOException {
        var physical = new PaimonRetainedCompactionSession.PhysicalBudget(
                PaimonManifestClosure.Budget.MAX_OBJECTS, budget.maxInputBytesPerGroup(),
                PaimonManifestClosure.Budget.MAX_OBJECTS, budget.maxOutputBytesPerGroup());
        if (cohort != PaimonRetainedCompactionCohort.ORIGINAL) {
            return PaimonRetainedCompactionPlanning.open(authority, owner, location,
                    () -> providers.apply(location.profile()), new PaimonCompactionGroupBudget(
                            physical.maxInputObjects(), physical.maxInputBytes(), physical.maxOutputObjects(),
                            physical.maxOutputBytes()), PaimonManifestClosure.Budget.maximum(), cohort, checkpoint);
        }
        return PaimonRetainedCompactionSession.open(authority, owner, location,
                () -> providers.apply(location.profile()), physical, checkpoint);
    }

    private record PublicationDraft(Path path) implements AutoCloseable {
        static PublicationDraft open(Path root) throws IOException {
            Files.createDirectories(root);
            return new PublicationDraft(Files.createTempDirectory(root, "paimon-compact-"));
        }

        @Override public void close() throws IOException { Files.deleteIfExists(path); }
    }

    /** Fixed-size proof of the entire ordered settlement replay, independent of SDK manifest preparation. */
    private record SettlementProof(long input, long output, String digest) {
        Publication publication(boolean replay) { return new Publication(input, output, replay); }

        static SettlementProof read(CompactionPlan plan, SettlementSource source,
                PaimonCompactionAuthority.CompletedStages completed, Runnable checkpoint) {
            var verifier = new SettlementVerifier(plan, completed, checkpoint);
            source.visit(verifier::accept);
            return verifier.finish();
        }
    }

    private static final class SettlementVerifier {
        private final MessageDigest digest = Sha256Digests.sha256();
        private final PaimonCompactionAuthority.CompletedStages completed;
        private final Runnable checkpoint;
        private Optional<CompactionPlanPage.Cursor> expected;
        private long input;
        private long output;

        SettlementVerifier(CompactionPlan plan, PaimonCompactionAuthority.CompletedStages completed,
                Runnable checkpoint) {
            this.completed = completed;
            this.checkpoint = checkpoint;
            expected = Optional.of(CompactionPlanPage.Cursor.start(plan));
            frame(plan.identity().admissionSha256());
        }

        void accept(Settlement settlement) {
            checkpoint.run();
            var page = settlement.page();
            if (!expected.equals(Optional.of(page.cursor())) || page.groups().isEmpty()) {
                throw new IllegalArgumentException("Expected the original nonempty Paimon settled page sequence");
            }
            if (completed != null && !completed.page(page).receipts().equals(settlement.receipts())) {
                throw new IllegalStateException("Paimon settlement differs from durable drained Worker output");
            }
            var attempts = new ArrayList<CompactionStage.Attempt>();
            if (page.groups().size() != settlement.receipts().size()) {
                throw new IllegalArgumentException("Paimon settled page has incomplete output");
            }
            for (int i = 0; i < page.groups().size(); i++) {
                var group = page.groups().get(i);
                var receipt = settlement.receipts().get(i);
                attempts.add(new CompactionStage.Attempt(page.cursor().plan(), group, receipt.identity().attemptId()));
            }
            if (!page.verifyStaged(attempts, settlement.receipts()).equals(settlement.receipts())) {
                throw new IllegalArgumentException("Paimon page receipts must follow the original group order");
            }
            frame(Long.toString(page.cursor().ordinal()));
            frame(page.cursor().token().orElse(null));
            frame(page.next().flatMap(CompactionPlanPage.Cursor::token).orElse(null));
            frame(Integer.toString(page.groups().size()));
            for (int i = 0; i < page.groups().size(); i++) {
                var group = page.groups().get(i);
                var receipt = settlement.receipts().get(i);
                input = Math.addExact(input, group.inputFiles());
                output = Math.addExact(output, receipt.outputFiles());
                frame(group.inputReference());
                frame(Long.toString(group.inputFiles()));
                frame(Long.toString(group.inputBytes()));
                frame(Long.toString(group.workingSetBytes()));
                frame(group.scope().layoutFingerprint());
                frame(group.scope().partitionFingerprint());
                frame(group.scope().bucket().isPresent() ? Integer.toString(group.scope().bucket().getAsInt()) : null);
                frame(Sha256Digests.sha256Hex(CompactionStageCodec.encodeReceipt(receipt).toByteArray()));
            }
            expected = page.next();
        }

        SettlementProof finish() {
            checkpoint.run();
            if (expected.isPresent() || input == 0 || output == 0) {
                throw new IllegalStateException("Paimon settlement replay is incomplete or has no physical rewrite");
            }
            return new SettlementProof(input, output, HexFormat.of().formatHex(digest.digest()));
        }

        private void frame(String value) { Sha256Digests.updateUtf8Frame(digest, value); }
    }
}
