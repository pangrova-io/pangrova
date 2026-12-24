package org.pangrova.persistence.ai.postgresql.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Action;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Command;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Target;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.persistence.ai.postgresql.feature.JdbcDatasetReadBatchLookupTest.FrozenCohort;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcDatasetReadBatchLookupTest.NOW;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcDatasetReadBatchLookupTest.deriveMediaRecipe;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcDatasetReadBatchLookupTest.enroll;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcDatasetReadBatchLookupTest.mediaApprovalAvailable;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcDatasetReadBatchLookupTest.publishMedia;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcDatasetReadBatchLookupTest.store;

/** Real PostgreSQL commit/lock-order proof; not deployed Native or cloud media verification. */
class JdbcDatasetAncestorApprovalFenceTest extends ContainerTestBase {
    @Test
    void multilevelPublicationAndPositiveReviewFenceAncestorWithdrawal() throws Exception {
        verifyMultiLevelPublicationAndReviewFence(MigratedPostgres.create());
    }

    static void verifyMultiLevelPublicationAndReviewFence(DataSource db) throws Exception {
        var lifecycle = store(db);
        var publication = enrollApprovalChain(lifecycle, "publication-race");
        var leafKey = publication.leaf().cohort().definition().key();
        installDeferredGate(db, "publication-race-leaf", false, 82401);
        raceCommitAndWithdrawal(db, lifecycle, publication, 82401,
                () -> publishMedia(store(db), publication.leaf(), publication.member()));
        var root = lifecycle.externalMedia(leafKey).orElseThrow();
        assertThat(mediaApprovalAvailable(lifecycle, publication.leaf())).isFalse();
        assertThat(lifecycle.find(leafKey).orElseThrow().state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        var denied = submitReview(lifecycle, publication.leaf(), root.sha256(), publication.member());
        assertThatThrownBy(() -> lifecycle.appendExternalMediaAnnotation(
                leafKey, approveReview(denied), "independent-reviewer", NOW))
                .hasMessageContaining("original retained media lineage");
        // Audit withdrawal remains observable without turning the lineage into a new data input.
        assertThat(lifecycle.externalMedia(leafKey)).contains(root);

        var review = enrollApprovalChain(lifecycle, "review-race");
        var reviewRoot = publishMedia(lifecycle, review.leaf(), review.member());
        var reviewKey = review.leaf().cohort().definition().key();
        var submitted = submitReview(lifecycle, review.leaf(), reviewRoot.sha256(), review.member());
        var approved = approveReview(submitted);
        installDeferredGate(db, "review-race-leaf", true, 82402);
        raceCommitAndWithdrawal(db, lifecycle, review, 82402, () ->
                store(db).appendExternalMediaAnnotation(reviewKey, approved, "independent-reviewer", NOW));
        // Exact replay returns the historical review receipt; it does not re-authorize this lineage.
        assertThat(lifecycle.appendExternalMediaAnnotation(reviewKey, approved, "independent-reviewer", NOW)
                .command()).isEqualTo(approved);
        assertThat(mediaApprovalAvailable(lifecycle, review.leaf())).isFalse();
        var newSubmission = submitReview(lifecycle, review.leaf(), reviewRoot.sha256(), review.member());
        assertThatThrownBy(() -> lifecycle.appendExternalMediaAnnotation(
                reviewKey, approveReview(newSubmission), "independent-reviewer", NOW))
                .hasMessageContaining("original retained media lineage");
        assertThat(lifecycle.appendExternalMediaAnnotation(reviewKey, new Command(UUID.randomUUID(),
                newSubmission.annotationId(), newSubmission.eventId(), Action.REJECT, newSubmission.target(),
                newSubmission.annotationSha256()), "independent-reviewer", NOW).command().action())
                .isEqualTo(Action.REJECT);

        // Reverse order: the ancestor writer holds its original source lock and
        // commits while the descendant waits. The next statement must see it.
        var latePublication = enrollApprovalChain(lifecycle, "late-publication");
        rejectAfterAncestorCommits(db, latePublication,
                () -> publishMedia(store(db), latePublication.leaf(), latePublication.member()));
        var lateKey = latePublication.leaf().cohort().definition().key();
        assertThat(lifecycle.externalMedia(lateKey)).isEmpty();
        assertThat(lifecycle.find(lateKey).orElseThrow().state()).isEqualTo(TrainingDatasetState.PUBLISHING);

        var lateReview = enrollApprovalChain(lifecycle, "late-review");
        var lateRoot = publishMedia(lifecycle, lateReview.leaf(), lateReview.member());
        var lateReviewKey = lateReview.leaf().cohort().definition().key();
        var lateApproval = approveReview(submitReview(
                lifecycle, lateReview.leaf(), lateRoot.sha256(), lateReview.member()));
        rejectAfterAncestorCommits(db, lateReview, () -> store(db).appendExternalMediaAnnotation(
                lateReviewKey, lateApproval, "independent-reviewer", NOW));
        // A failed new approval never became the journal head, so the original
        // submission can still be rejected by the authorized reviewer.
        assertThat(lifecycle.appendExternalMediaAnnotation(lateReviewKey, new Command(UUID.randomUUID(),
                lateApproval.annotationId(), lateApproval.predecessor(), Action.REJECT, lateApproval.target(),
                lateApproval.annotationSha256()), "independent-reviewer", NOW).command().action())
                .isEqualTo(Action.REJECT);
    }

    private record ApprovalChain(FrozenCohort source, FrozenCohort leaf,
            DatasetExternalMediaManifest.DeclaredMember member, Command approval) {}

    private static ApprovalChain enrollApprovalChain(JdbcTrainingDatasetLifecycleStore lifecycle, String prefix) {
        var revision = new ExactObjectRevision(StorageType.S3, "d".repeat(64),
                "stage/" + prefix + ".json", "exact-v1", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("labels", UUID.randomUUID(), NOW,
                "media", UUID.randomUUID(), 3, prefix + ".json", revision, "a".repeat(64), 64, 36);
        var declaration = Optional.of(new DatasetExternalMediaManifest.Declaration(List.of(member)));
        var source = enroll(lifecycle, "tenant-a", prefix + "-source", declaration);
        var root = publishMedia(lifecycle, source, member);
        var approve = approveReview(submitReview(lifecycle, source, root.sha256(), member));
        lifecycle.appendExternalMediaAnnotation(source.cohort().definition().key(), approve,
                "independent-reviewer", NOW);
        var recipe = deriveMediaRecipe(source, root.sha256(), prefix + "-middle");
        recipe.putArray("annotationApprovals").addObject().put("annotationId", approve.annotationId().toString())
                .put("eventId", approve.eventId().toString()).put("annotationSha256", approve.annotationSha256());
        var middle = enroll(lifecycle, "tenant-a", prefix + "-middle", 1, declaration, Optional.empty(),
                Optional.of(recipe));
        var middleRoot = publishMedia(lifecycle, middle, member);
        var leaf = enroll(lifecycle, "tenant-a", prefix + "-leaf", 1, declaration, Optional.empty(),
                Optional.of(deriveMediaRecipe(middle, middleRoot.sha256(), prefix + "-leaf")));
        return new ApprovalChain(source, leaf, member, approve);
    }

    private static Command submitReview(JdbcTrainingDatasetLifecycleStore lifecycle, FrozenCohort cohort,
            String root, DatasetExternalMediaManifest.DeclaredMember member) {
        var target = new Target(cohort.publication().manifestSha256(), root, member.memberId(),
                member.offset(), member.length(), "b".repeat(64));
        var submitted = new Command(UUID.randomUUID(), UUID.randomUUID(), null, Action.SUBMIT,
                target, "f".repeat(64));
        lifecycle.appendExternalMediaAnnotation(cohort.cohort().definition().key(), submitted, "annotator", NOW);
        return submitted;
    }

    private static Command approveReview(Command submitted) {
        return new Command(UUID.randomUUID(), submitted.annotationId(), submitted.eventId(), Action.APPROVE,
                submitted.target(), submitted.annotationSha256());
    }

    private static void installDeferredGate(DataSource db, String dataset, boolean review, long gate)
            throws Exception {
        var function = "test_ancestor_gate_" + gate;
        try (var connection = db.getConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE FUNCTION " + function + "() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                    + "PERFORM pg_advisory_xact_lock(" + gate + "::bigint); RETURN NEW; END $$");
            String table = review ? "training_dataset_external_media_annotation_events" : "training_dataset_lifecycle";
            String event = review ? "INSERT" : "UPDATE";
            String condition = review ? "NEW.action='APPROVE'" : "NEW.state='PUBLISHED' AND OLD.state<>'PUBLISHED'";
            sql.execute("CREATE CONSTRAINT TRIGGER " + function + " AFTER " + event + " ON " + table
                    + " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.dataset_name='" + dataset
                    + "' AND " + condition + ") EXECUTE FUNCTION " + function + "()");
        }
    }

    private static void raceCommitAndWithdrawal(DataSource db, JdbcTrainingDatasetLifecycleStore lifecycle,
            ApprovalChain chain, long gate, java.util.concurrent.Callable<?> commit) throws Exception {
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try (var barrier = db.getConnection(); var sql = barrier.createStatement()) {
            sql.execute("SELECT pg_advisory_lock(" + gate + "::bigint)");
            var pending = executor.submit(commit);
            var withdraw = new Command(UUID.randomUUID(), chain.approval().annotationId(),
                    chain.approval().eventId(), Action.WITHDRAW, chain.approval().target(),
                    chain.approval().annotationSha256());
            java.util.concurrent.Future<?> withdrawal;
            boolean committedBefore;
            try {
                waitForLock(db, "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory'"
                        + " AND NOT granted AND objid=" + gate + ")", pending);
                assertThat(pending.isDone()).as("final transaction is blocked after its approval check").isFalse();
                withdrawal = executor.submit(() -> lifecycle.appendExternalMediaAnnotation(
                        chain.source().cohort().definition().key(), withdraw, "independent-reviewer", NOW));
                waitForLock(db, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock'"
                        + " AND datname=current_database() AND query LIKE '%training_dataset_lifecycle%'"
                        + " AND query NOT LIKE '%pg_stat_activity%')", withdrawal);
                committedBefore = withdrawal.isDone();
            } finally {
                sql.execute("SELECT pg_advisory_unlock(" + gate + "::bigint)");
            }
            pending.get(15, java.util.concurrent.TimeUnit.SECONDS);
            withdrawal.get(15, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(committedBefore).as("ancestor withdrawal must not commit during a gated descendant commit")
                    .isFalse();
        } finally {
            executor.shutdownNow();
        }
    }

    private static void rejectAfterAncestorCommits(DataSource db, ApprovalChain chain,
            java.util.concurrent.Callable<?> descendant) throws Exception {
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var ancestor = db.getConnection()) {
            ancestor.setAutoCommit(false);
            var command = new Command(UUID.randomUUID(), chain.approval().annotationId(),
                    chain.approval().eventId(), Action.WITHDRAW, chain.approval().target(),
                    chain.approval().annotationSha256());
            JdbcDatasetExternalMediaAnnotationEvents.append(ancestor, chain.source().cohort().definition().key(),
                    command, "independent-reviewer", NOW);
            var pending = executor.submit(descendant);
            try {
                waitForLock(db, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock'"
                        + " AND datname=current_database() AND query LIKE '%training_dataset_lifecycle%'"
                        + " AND query NOT LIKE '%pg_stat_activity%')", pending);
                assertThat(pending.isDone()).as("descendant is waiting on its original ancestor").isFalse();
            } finally {
                ancestor.commit();
            }
            assertThatThrownBy(() -> pending.get(15, java.util.concurrent.TimeUnit.SECONDS))
                    .hasStackTraceContaining("retained media lineage");
        } finally {
            executor.shutdownNow();
        }
    }

    private static void waitForLock(DataSource db, String observation, java.util.concurrent.Future<?> task)
            throws Exception {
        try (var connection = db.getConnection(); var sql = connection.createStatement()) {
            org.awaitility.Awaitility.await().pollInSameThread().pollInterval(Duration.ofMillis(20))
                    .atMost(Duration.ofSeconds(15)).until(() -> {
                        if (task.isDone()) return true;
                        try (var result = sql.executeQuery(observation)) {
                            return result.next() && result.getBoolean(1);
                        }
                    });
        }
    }

}
