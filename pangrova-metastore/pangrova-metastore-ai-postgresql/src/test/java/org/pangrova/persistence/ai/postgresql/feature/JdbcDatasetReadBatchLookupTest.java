package org.pangrova.persistence.ai.postgresql.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Action;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Command;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation.Target;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.ai.control.feature.DatasetDefinitionJson;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadIdentity;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadLease;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual PostgreSQL read observations and execution owner retirement, not SDK/Native dispatch evidence. */
class JdbcDatasetReadBatchLookupTest extends ContainerTestBase {
    static final Instant NOW = Instant.parse("2026-09-19T00:00:00Z");

    @Test
    void boundedLookupObservesExactTenantReadKeysAndTheirCurrentLifecycleState() throws Exception {
        verify(MigratedPostgres.create());
    }

    @Test
    void definitiveRevocationClosesOnlyItsActivePublicLeaseWithoutDrainingIt() throws Exception {
        verifyActiveRevocation(MigratedPostgres.create());
    }

    static void verifyActiveRevocation(DataSource db) {
        var deniedTenants = new java.util.HashSet<String>();
        var lifecycle = store(db, deniedTenants);
        var anchors = new JdbcExecutionAnchorStore(db);
        var requests = new ArrayList<ReadRequest>();
        for (String tenant : List.of("tenant-a", "tenant-b")) {
            var cohort = publish(lifecycle, tenant);
            var anchor = anchors.tryAcquire(tenant + "-policy-read", "coordinator", "instance", Duration.ofMinutes(5))
                    .orElseThrow();
            var request = ReadRequest.snapshot(cohort.definition().key(), cohort.manifest(), "owner",
                    anchor.executionId(), cohort.definition().columns(), anchor.ownerId(), anchor.ownerIncarnation(),
                    anchor.fencingToken(), NOW.plusSeconds(30));
            lifecycle.prepareRead(request, cohort.intent(), NOW);
            assertThat(lifecycle.activateRead(request, NOW)).isTrue();
            requests.add(request);
        }
        var first = requests.get(0);
        var second = requests.get(1);
        assertThat(lifecycle.requestCloseIfAuthorizationRevoked(first, NOW)).isEmpty();
        deniedTenants.add("tenant-a");
        assertThat(lifecycle.requestCloseIfAuthorizationRevoked(first, NOW.plusSeconds(1)))
                .contains(new ReadLease(first, null, TrainingDatasetReadState.CLOSING));
        assertThat(lifecycle.requestCloseIfAuthorizationRevoked(second, NOW.plusSeconds(1))).isEmpty();
        var reopened = store(db, deniedTenants);
        assertThat(reopened.findReadByExecution(first.readId()).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.CLOSING);
        assertThat(reopened.findReadByExecution(second.readId()).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.ACTIVE);
        assertThat(reopened.reconcileSnapshotRead(first, NOW.plusSeconds(1))).isFalse();
        assertThat(reopened.requestCloseIfAuthorizationRevoked(first, NOW.plusSeconds(1))).isEmpty();
    }

    @Test
    void derivedPublicationSelectsOnlyExactlyApprovedCurrentAnnotations() throws Exception {
        verifyDerivedAnnotationEligibility(MigratedPostgres.create());
    }

    static void verifyDerivedAnnotationEligibility(DataSource db) {
        var lifecycle = store(db);
        var staged = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/labels.json", "exact-v1", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("labels", UUID.randomUUID(), NOW,
                "media", UUID.randomUUID(), 3, "labels.json", staged, "a".repeat(64), 64, 36);
        var declaration = new DatasetExternalMediaManifest.Declaration(List.of(member));
        var source = enroll(lifecycle, "tenant-a", "approved-source", Optional.of(declaration));
        var root = publishMedia(lifecycle, source, member);
        var sourceKey = source.cohort().definition().key();
        var target = new Target(source.publication().manifestSha256(), root.sha256(), member.memberId(), 64, 36,
                "b".repeat(64));
        var stream = UUID.randomUUID();
        var submit = new Command(UUID.randomUUID(), stream, null, Action.SUBMIT, target, "f".repeat(64));
        lifecycle.appendExternalMediaAnnotation(sourceKey, submit, "annotator", NOW);
        var approve = new Command(UUID.randomUUID(), stream, submit.eventId(), Action.APPROVE, target,
                submit.annotationSha256());
        var approvedRecipe = deriveMediaRecipe(source, root.sha256(), "approved-annotation");
        approvedRecipe.putArray("annotationApprovals").addObject().put("annotationId", stream.toString())
                .put("eventId", approve.eventId().toString()).put("annotationSha256", approve.annotationSha256());
        var allowed = enroll(lifecycle, "tenant-a", "allowed-annotation", 1, Optional.of(declaration),
                Optional.empty(), Optional.of(approvedRecipe));
        assertThatThrownBy(() -> publishMedia(lifecycle, allowed, member))
                .hasStackTraceContaining("no current exact original annotation approval");
        assertThat(lifecycle.externalMedia(allowed.cohort().definition().key())).isEmpty();
        lifecycle.appendExternalMediaAnnotation(sourceKey, approve, "independent-reviewer", NOW);
        var mismatchedRecipe = approvedRecipe.deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode) mismatchedRecipe.path("annotationApprovals").get(0))
                .put("annotationSha256", "9".repeat(64));
        var mismatched = enroll(lifecycle, "tenant-a", "different-annotation-content", 1, Optional.of(declaration),
                Optional.empty(), Optional.of(mismatchedRecipe));
        assertThatThrownBy(() -> publishMedia(lifecycle, mismatched, member))
                .hasStackTraceContaining("no current exact original annotation approval");
        assertThat(lifecycle.externalMedia(mismatched.cohort().definition().key())).isEmpty();
        var derived = publishMedia(lifecycle, allowed, member);
        var downstreamRecipe = deriveMediaRecipe(allowed, derived.sha256(), "downstream-annotation");
        var downstream = enroll(lifecycle, "tenant-a", "downstream-annotation", 1, Optional.of(declaration),
                Optional.empty(), Optional.of(downstreamRecipe));
        publishMedia(lifecycle, downstream, member);
        var next = new Command(UUID.randomUUID(), stream, approve.eventId(), Action.SUBMIT, target, "8".repeat(64));
        lifecycle.appendExternalMediaAnnotation(sourceKey, next, "annotator", NOW);
        var nextApproval = new Command(UUID.randomUUID(), stream, next.eventId(), Action.APPROVE, target,
                next.annotationSha256());
        lifecycle.appendExternalMediaAnnotation(sourceKey, nextApproval, "independent-reviewer", NOW);
        assertThat(mediaApprovalAvailable(lifecycle, allowed)).isTrue();
        assertThat(mediaApprovalAvailable(lifecycle, downstream)).isTrue();
        // Exact acknowledgement retries are valid while the original and ancestor receipts remain usable.
        assertThat(publishMedia(store(db), allowed, member)).isEqualTo(derived);
        assertThat(publishMedia(store(db), downstream, member).definitionSha256())
                .isEqualTo(downstream.logical().definitionSha256());

        var wrong = new Command(UUID.randomUUID(), stream, nextApproval.eventId(), Action.WITHDRAW, target,
                next.annotationSha256(), approve.eventId());
        assertThatThrownBy(() -> lifecycle.appendExternalMediaAnnotation(sourceKey, wrong, "independent-reviewer", NOW))
                .hasMessageContaining("exact historical approval");
        var withdrawal = new Command(UUID.randomUUID(), stream, nextApproval.eventId(), Action.WITHDRAW, target,
                approve.annotationSha256(), approve.eventId());
        var withdrawn = lifecycle.appendExternalMediaAnnotation(sourceKey, withdrawal, "independent-reviewer", NOW);
        assertThat(store(db).appendExternalMediaAnnotation(sourceKey, withdrawal, "independent-reviewer", NOW))
                .isEqualTo(withdrawn);
        var conflict = new Command(UUID.randomUUID(), stream, nextApproval.eventId(), Action.WITHDRAW, target,
                approve.annotationSha256(), approve.eventId());
        assertThatThrownBy(() -> lifecycle.appendExternalMediaAnnotation(sourceKey, conflict, "independent-reviewer", NOW))
                .hasMessageContaining("already withdrawn");
        assertThat(mediaApprovalAvailable(lifecycle, source)).isTrue();
        assertThat(mediaApprovalAvailable(lifecycle, allowed)).isFalse();
        assertThat(mediaApprovalAvailable(lifecycle, downstream)).isFalse();
        var afterWithdrawal = store(db);
        assertThatThrownBy(() -> publishMedia(afterWithdrawal, allowed, member))
                .hasMessageContaining("cannot satisfy its retained media lineage");
        assertThatThrownBy(() -> publishMedia(afterWithdrawal, downstream, member))
                .hasMessageContaining("cannot satisfy its retained media lineage");
        assertThat(afterWithdrawal.externalMedia(allowed.cohort().definition().key())).contains(derived);
        assertThat(publishMedia(afterWithdrawal, source, member)).isEqualTo(root);

        var correctedRecipe = approvedRecipe.deepCopy();
        correctedRecipe.set("supersedes", mediaInput(allowed, derived.sha256()));
        ((com.fasterxml.jackson.databind.node.ObjectNode) correctedRecipe.path("annotationApprovals").get(0))
                .put("eventId", nextApproval.eventId().toString())
                .put("annotationSha256", nextApproval.annotationSha256());
        var corrected = enroll(lifecycle, "tenant-a", "allowed-annotation", 2, Optional.of(declaration),
                Optional.empty(), Optional.of(correctedRecipe));
        publishMedia(lifecycle, corrected, member);
        assertThat(mediaApprovalAvailable(lifecycle, corrected)).isTrue();
        assertThat(publishMedia(store(db), corrected, member).definitionSha256())
                .isEqualTo(corrected.logical().definitionSha256());
        var withdrawNew = new Command(UUID.randomUUID(), stream, nextApproval.eventId(), Action.WITHDRAW, target,
                nextApproval.annotationSha256());
        lifecycle.appendExternalMediaAnnotation(sourceKey, withdrawNew, "independent-reviewer", NOW);
        assertThat(mediaApprovalAvailable(lifecycle, corrected)).isFalse();
        var blocked = enroll(lifecycle, "tenant-a", "blocked-annotation", 1, Optional.of(declaration),
                Optional.empty(), Optional.of(approvedRecipe));
        assertThatThrownBy(() -> publishMedia(lifecycle, blocked, member))
                .hasStackTraceContaining("no current exact original annotation approval");
        assertThat(lifecycle.externalMedia(blocked.cohort().definition().key())).isEmpty();
        var restarted = store(db);
        assertThat(restarted.externalMedia(allowed.cohort().definition().key())).contains(derived);
        assertThat(restarted.externalMedia(sourceKey)).contains(root);
    }

    static boolean mediaApprovalAvailable(JdbcTrainingDatasetLifecycleStore lifecycle, FrozenCohort version) {
        return lifecycle.externalMediaApprovalChainAvailable(
                version.cohort().definition().key(), version.publication().manifestSha256(), NOW);
    }

    @Test
    void derivedMediaRevisionsHaveOneOriginalRetainedPredecessorAndOneSuccessor() throws Exception {
        verifyDerivedMediaRevisionChain(MigratedPostgres.create());
    }

    static void verifyDerivedMediaRevisionChain(DataSource db) throws Exception {
        var lifecycle = store(db);
        var staged = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/labels.json", "exact-v1", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("labels", java.util.UUID.randomUUID(), NOW,
                "media", java.util.UUID.randomUUID(), 3, "labels.json", staged, "a".repeat(64), 64, 36);
        var declaration = new DatasetExternalMediaManifest.Declaration(List.of(member));
        var base = enroll(lifecycle, "tenant-a", "source-media", Optional.of(declaration));
        var baseRoot = publishMedia(lifecycle, base, member);
        var firstPolicy = deriveMediaRecipe(base, baseRoot.sha256(), "first");
        var first = enroll(lifecycle, "tenant-a", "annotation", 1, Optional.of(declaration),
                Optional.empty(), Optional.of(firstPolicy));
        var firstRoot = publishMedia(lifecycle, first, member);

        var wrongInput = deriveMediaRecipe(base, "c".repeat(64), "wrong-input");
        var broken = enroll(lifecycle, "tenant-a", "wrong-input", 1, Optional.of(declaration),
                Optional.empty(), Optional.of(wrongInput));
        assertThatThrownBy(() -> publishMedia(lifecycle, broken, member)).hasStackTraceContaining(
                "Derived Dataset lost its exact published retained input");
        assertThat(lifecycle.externalMedia(broken.cohort().definition().key())).isEmpty();

        var wrongManifest = deriveMediaRecipe(base, baseRoot.sha256(), "wrong-manifest");
        ((com.fasterxml.jackson.databind.node.ObjectNode) wrongManifest.required("original"))
                .put("manifestSha256", "9".repeat(64));
        var other = enroll(lifecycle, "tenant-a", "wrong-manifest", 1, Optional.of(declaration),
                Optional.empty(), Optional.of(wrongManifest));
        assertThatThrownBy(() -> publishMedia(lifecycle, other, member))
                .hasMessageContaining("lost its exact published retained input");
        assertThat(lifecycle.externalMedia(other.cohort().definition().key())).isEmpty();

        var secondPolicy = deriveMediaRecipe(base, baseRoot.sha256(), "second");
        secondPolicy.set("supersedes", mediaInput(first, firstRoot.sha256()));
        var second = enroll(lifecycle, "tenant-a", "annotation", 2, Optional.of(declaration),
                Optional.empty(), Optional.of(secondPolicy));
        var thirdPolicy = deriveMediaRecipe(base, baseRoot.sha256(), "competing");
        thirdPolicy.set("supersedes", mediaInput(first, firstRoot.sha256()));
        var third = enroll(lifecycle, "tenant-a", "annotation", 3, Optional.of(declaration),
                Optional.empty(), Optional.of(thirdPolicy));
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var accepted = pool.submit(() -> tryDerived(lifecycle, second, member));
            var competitor = pool.submit(() -> tryDerived(lifecycle, third, member));
            assertThat(List.of(accepted.get(), competitor.get())).containsExactlyInAnyOrder(true, false);
        } finally {
            pool.shutdownNow();
        }
        var restarted = store(db);
        var visible = List.of(second, third).stream()
                .filter(candidate -> restarted.externalMedia(candidate.cohort().definition().key()).isPresent())
                .toList();
        assertThat(visible).hasSize(1);
        try (var connection = db.getConnection()) {
            var receipt = JdbcDatasetExternalMediaRoots.derivation(connection,
                    visible.get(0).cohort().definition().key()).orElseThrow();
            assertThat(receipt.predecessor()).isEqualTo(1L);
        }
        assertThat(restarted.externalMedia(first.cohort().definition().key())).contains(firstRoot);
    }

    @Test
    void derivedPublicationRejectsAnUnreadableChainWithoutPublishingItsRoot() throws Exception {
        verifyDerivedDepthFence(MigratedPostgres.create());
    }

    static void verifyDerivedDepthFence(DataSource db) {
        var lifecycle = store(db);
        var revision = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/labels.json", "exact-v1", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("labels", UUID.randomUUID(), NOW,
                "media", UUID.randomUUID(), 3, "labels.json", revision, "a".repeat(64), 64, 36);
        var declaration = Optional.of(new DatasetExternalMediaManifest.Declaration(List.of(member)));
        var source = enroll(lifecycle, "tenant-a", "lineage-depth-0", declaration);
        var root = publishMedia(lifecycle, source, member);
        for (int depth = 1; depth <= 16; depth++) {
            var recipe = deriveMediaRecipe(source, root.sha256(), "depth-" + depth);
            source = enroll(lifecycle, "tenant-a", "lineage-depth-" + depth, 1, declaration,
                    Optional.empty(), Optional.of(recipe));
            root = publishMedia(lifecycle, source, member);
            assertThat(mediaApprovalAvailable(lifecycle, source)).isTrue();
        }
        var excessive = enroll(lifecycle, "tenant-a", "lineage-depth-17", 1, declaration, Optional.empty(),
                Optional.of(deriveMediaRecipe(source, root.sha256(), "depth-17")));
        assertThatThrownBy(() -> publishMedia(lifecycle, excessive, member))
                .hasMessageContaining("cannot satisfy its retained media lineage");
        var restarted = store(db);
        var rejected = excessive.cohort().definition().key();
        assertThat(restarted.find(rejected).orElseThrow().state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(restarted.externalMedia(rejected)).isEmpty();
        assertThat(restarted.externalMediaPage(rejected, 0)).isEmpty();
        assertThat(restarted.externalMedia(source.cohort().definition().key())).contains(root);
        assertThat(mediaApprovalAvailable(restarted, source)).isTrue();
    }

    private static boolean tryDerived(JdbcTrainingDatasetLifecycleStore store, FrozenCohort cohort,
            DatasetExternalMediaManifest.DeclaredMember member) {
        try {
            publishMedia(store, cohort, member);
            return true;
        } catch (RuntimeException failed) {
            org.assertj.core.api.Assertions.assertThat(failed).hasRootCauseInstanceOf(org.postgresql.util.PSQLException.class);
            assertThat(failed.getCause().getMessage()).contains("external_media_derivation_single_successor");
            return false;
        }
    }

    static DatasetExternalMediaManifest publishMedia(JdbcTrainingDatasetLifecycleStore store,
            FrozenCohort cohort, DatasetExternalMediaManifest.DeclaredMember member) {
        var definition = cohort.cohort().definition();
        var horizon = definition.retentionUntil();
        var root = new DatasetExternalMediaManifest(cohort.logical().definitionSha256(), horizon,
                List.of(member.prove(member.object(), member.objectSha256(), horizon)));
        store.beginInlineMediaPublication(definition.key(), cohort.publication(), cohort.cohort().intent())
                .publish(root, Optional.empty(), Optional.empty(), NOW);
        return root;
    }

    static com.fasterxml.jackson.databind.node.ObjectNode deriveMediaRecipe(FrozenCohort input,
            String root, String program) {
        var recipe = CanonicalJsonMapper.createObjectNode()
                .put("programVersion", program).put("programSha256", "1".repeat(64))
                .put("parametersSha256", "2".repeat(64)).putNull("modelSha256")
                .put("outputSchemaSha256", input.cohort().definition().outputSchemaSha256()).putNull("supersedes");
        recipe.set("original", mediaInput(input, root));
        recipe.putObject("outputMembers").put("labels", "a".repeat(64));
        return recipe;
    }

    private static com.fasterxml.jackson.databind.node.ObjectNode mediaInput(FrozenCohort cohort, String root) {
        var id = cohort.logical().id();
        return CanonicalJsonMapper.createObjectNode().put("catalog", id.catalogName()).put("schema", id.schemaName())
                .put("dataset", id.datasetName()).put("version", cohort.logical().version())
                .put("manifestSha256", cohort.publication().manifestSha256()).put("mediaRootSha256", root);
    }

    @Test
    void frozenMediaQualityDecisionIsAtomicAndCannotBeReplayedAgainstADifferentProof() throws Exception {
        verifyFrozenMediaQualityDecision(MigratedPostgres.create());
    }

    static void verifyFrozenMediaQualityDecision(DataSource db) throws Exception {
        var lifecycle = store(db);
        var staged = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/media.bin", "exact-v1", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("sample-1", java.util.UUID.randomUUID(), NOW,
                "media", java.util.UUID.randomUUID(), 3, "media.bin", staged, "a".repeat(64), 64, 36);
        var declaration = new DatasetExternalMediaManifest.Declaration(List.of(member));
        var policy = CanonicalJsonMapper.readValueUnchecked("""
                {"revision":"quality-1","allowedUses":["TRAINING"],"minimumCounts":{"TRAIN":1},
                 "assignments":[{"memberId":"sample-1","groupId":"episode-a","split":"TRAIN"}]}
                """, com.fasterxml.jackson.databind.JsonNode.class);
        var frozen = enroll(lifecycle, "tenant-a", "quality-batch", Optional.of(declaration), Optional.of(policy));
        var key = frozen.cohort().definition().key();
        var intent = frozen.cohort().intent();
        var horizon = frozen.cohort().definition().retentionUntil();
        var root = new DatasetExternalMediaManifest(frozen.logical().definitionSha256(), horizon,
                List.of(member.prove(staged, member.objectSha256(), horizon)));
        assertThatThrownBy(() -> lifecycle.beginInlineMediaPublication(key, frozen.publication(), intent)
                .publish(root, Optional.empty(), Optional.empty(), NOW)).hasMessageContaining("passing");
        assertThat(lifecycle.externalMedia(key)).isEmpty();
        assertRootRejectedByDatabase(db, key, root, Optional.empty(), "passing decision");
        var historical = new DatasetExternalMediaQualityDecision(DatasetExternalMediaQualityDecision.EXACT_MEDIA_V1,
                frozen.logical().definitionSha256(), root.sha256(), DatasetDefinitionJson.fragmentSha256(policy),
                List.of("TRAINING"), Map.of("TRAIN", 1));
        assertThat(DatasetExternalMediaQualityDecision.readStored(
                CanonicalJsonMapper.writeValueAsStringUnchecked(historical))).isEqualTo(historical);
        assertRootRejectedByDatabase(db, key, root, Optional.of(historical), "original exact slice digest roster");
        var decision = historical.withSliceDigests("1".repeat(64));
        var forged = new DatasetExternalMediaQualityDecision(decision.algorithm(), decision.definitionSha256(),
                decision.proofRootSha256(), "0".repeat(64), decision.allowedUses(), decision.splitCounts()).withSliceDigests(decision.sliceDigestsSha256());
        assertThatThrownBy(() -> lifecycle.beginInlineMediaPublication(key, frozen.publication(), intent)
                .publish(root, Optional.of(forged), Optional.empty(), NOW)).hasMessageContaining("candidate");
        assertThat(lifecycle.externalMediaQuality(key)).isEmpty();

        lifecycle.beginInlineMediaPublication(key, frozen.publication(), intent)
                .publish(root, Optional.of(decision), Optional.empty(), NOW);
        var restarted = store(db);
        assertThat(restarted.externalMediaQuality(key)).contains(decision);
        assertThat(restarted.externalMedia(key)).contains(root);
        assertThat(restarted.beginInlineMediaPublication(key, frozen.publication(), intent)
                .publish(root, Optional.of(decision), Optional.empty(), NOW).snapshot())
                .contains(frozen.publication());
        var changedUse = new DatasetExternalMediaQualityDecision(decision.algorithm(), decision.definitionSha256(),
                decision.proofRootSha256(), decision.policySha256(), List.of("EVALUATION"), decision.splitCounts())
                .withSliceDigests(decision.sliceDigestsSha256());
        assertThatThrownBy(() -> restarted.beginInlineMediaPublication(key, frozen.publication(), intent)
                .publish(root, Optional.of(changedUse), Optional.empty(), NOW))
                .hasMessageContaining("does not match its immutable policy");
        assertThat(restarted.externalMediaQuality(key)).contains(decision);
        var changedSlice = new DatasetExternalMediaQualityDecision(decision.algorithm(), decision.definitionSha256(),
                decision.proofRootSha256(), decision.policySha256(), decision.allowedUses(), decision.splitCounts(),
                decision.similarityEvidence(), "2".repeat(64));
        assertThatThrownBy(() -> restarted.beginInlineMediaPublication(key, frozen.publication(), intent)
                .publish(root, Optional.of(changedSlice), Optional.empty(), NOW))
                .hasMessageContaining("quality");
        assertThat(restarted.externalMediaQuality(key)).contains(decision);
    }

    private static void assertRootRejectedByDatabase(DataSource db, Key key, DatasetExternalMediaManifest root,
            Optional<DatasetExternalMediaQualityDecision> quality, String message) throws Exception {
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            try {
                assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.insert(
                        connection, key, root, quality, Optional.empty(), NOW)).hasMessageContaining(message);
            } finally {
                connection.rollback();
            }
        }
    }

    @Test
    void databaseRejectsAClaimedPassingDecisionForAReviewedCohortSplitAcrossDistinctBytes() throws Exception {
        verifyReviewedCohortPublication(MigratedPostgres.create());
    }

    static void verifyReviewedCohortPublication(DataSource db) throws Exception {
        var lifecycle = store(db);
        var originals = List.of("first", "second").stream().map(name -> {
            var path = name + ".bin";
            var object = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/" + path, "version", 100);
            return new DatasetExternalMediaManifest.DeclaredMember(name, UUID.randomUUID(), NOW, "media",
                    UUID.randomUUID(), 3, path, object, org.pangrova.common.crypto.Sha256Digests.sha256Hex(name), 0, 20);
        }).toList();
        var declaration = new DatasetExternalMediaManifest.Declaration(originals);
        verifyCohortDecision(db, lifecycle, declaration, "cohort-blocked", "TEST");
        verifyCohortDecision(db, lifecycle, declaration, "cohort-admitted", "TRAIN");
    }

    private static void verifyCohortDecision(DataSource db, JdbcTrainingDatasetLifecycleStore lifecycle,
            DatasetExternalMediaManifest.Declaration declaration, String name, String secondSplit) throws Exception {
        var policy = CanonicalJsonMapper.readValueUnchecked("""
                {"revision":"review-v1","allowedUses":["TRAINING"],"minimumCounts":{"TRAIN":1},
                 "assignments":[{"memberId":"first","groupId":"one","split":"TRAIN"},
                                {"memberId":"second","groupId":"two","split":"%s"}],
                 "cohorts":[{"id":"reviewed","kind":"REVIEWED_NEAR_DUPLICATE","evidenceSha256":"%s",
                             "members":["first","second"]}],
                 "similarityEvidence":{"modelSha256":"%s","reportSha256":"%s","indexGeneration":"frozen-1",
                                       "metric":"COSINE_DISTANCE_PPM","threshold":250000,"modalities":["AUDIO","TEXT"]}}
                """.formatted(secondSplit, "e".repeat(64), "c".repeat(64), "d".repeat(64)), com.fasterxml.jackson.databind.JsonNode.class);
        var frozen = enroll(lifecycle, "tenant-a", name, Optional.of(declaration), Optional.of(policy));
        var key = frozen.cohort().definition().key();
        var horizon = frozen.cohort().definition().retentionUntil();
        var root = new DatasetExternalMediaManifest(frozen.logical().definitionSha256(), horizon,
                declaration.members().stream().map(member ->
                        member.prove(member.object(), member.objectSha256(), horizon)).toList());
        var decision = new DatasetExternalMediaQualityDecision(DatasetExternalMediaQualityDecision.EXACT_MEDIA_V1,
                frozen.logical().definitionSha256(), root.sha256(), DatasetDefinitionJson.fragmentSha256(policy),
                List.of("TRAINING"), "TRAIN".equals(secondSplit) ? Map.of("TRAIN", 2) : Map.of("TRAIN", 1, "TEST", 1),
                org.pangrova.ai.control.feature.DatasetSimilarityReviewEvidence.read(policy.get("similarityEvidence")))
                .withSliceDigests("1".repeat(64));
        if ("TRAIN".equals(secondSplit)) {
            var changed = new DatasetExternalMediaQualityDecision(decision.algorithm(), decision.definitionSha256(),
                    decision.proofRootSha256(), decision.policySha256(), decision.allowedUses(), decision.splitCounts(),
                    new org.pangrova.ai.control.feature.DatasetSimilarityReviewEvidence(
                            "f".repeat(64), "d".repeat(64), "frozen-1", "COSINE_DISTANCE_PPM", 250000,
                            List.of("AUDIO", "TEXT"))).withSliceDigests(decision.sliceDigestsSha256());
            assertThatThrownBy(() -> lifecycle.beginInlineMediaPublication(
                    key, frozen.publication(), frozen.cohort().intent())
                    .publish(root, Optional.of(changed), Optional.empty(), NOW))
                    .hasMessageContaining("does not match its immutable policy");
            assertRootRejectedByDatabase(db, key, root, Optional.of(changed),
                    "Similarity review evidence differs from its original Dataset policy");
            assertThat(lifecycle.externalMedia(key)).isEmpty();
            lifecycle.beginInlineMediaPublication(key, frozen.publication(), frozen.cohort().intent())
                    .publish(root, Optional.of(decision), Optional.empty(), NOW);
            assertThat(lifecycle.externalMediaQuality(key)).contains(decision);
        } else {
            assertThatThrownBy(() -> lifecycle.beginInlineMediaPublication(
                    key, frozen.publication(), frozen.cohort().intent())
                    .publish(root, Optional.of(decision), Optional.empty(), NOW))
                    .hasStackTraceContaining("Frozen media cohort crosses splits");
            assertThat(lifecycle.externalMedia(key)).isEmpty();
            assertThat(lifecycle.find(key).orElseThrow().state()).isNotEqualTo(TrainingDatasetState.PUBLISHED);
        }
    }

    @Test
    void originalExternalMediaProofAndSnapshotPublicationShareTheSameTransaction() throws Exception {
        verifyExternalMediaPublication(MigratedPostgres.create());
    }

    static void verifyExternalMediaPublication(DataSource db) {
        var store = store(db);
        var staged = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/media.bin", "exact-v1", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("sample-1", java.util.UUID.randomUUID(), NOW,
                "media", java.util.UUID.randomUUID(), 3, "media.bin", staged, "a".repeat(64), 64, 36);
        var declaration = new DatasetExternalMediaManifest.Declaration(List.of(member));
        var frozen = enroll(store, "tenant-a", Optional.of(declaration));
        var key = frozen.cohort().definition().key();
        var definition = frozen.cohort().definition();
        var intent = frozen.cohort().intent();
        var publish = frozen.publication();
        assertThatThrownBy(() -> store.markSnapshotPublished(key, publish, intent, NOW))
                .hasMessageContaining("external-media proof root");
        assertThat(store.externalMedia(key)).isEmpty();
        var rejected = new DatasetExternalMediaManifest(
                frozen.logical().definitionSha256(), definition.retentionUntil(),
                List.of(new DatasetExternalMediaManifest.Member(
                        member.memberId(), member.stageId(), member.stageRevision(),
                        member.profileIncarnation(), member.profileRevision(), member.path(), staged,
                        member.objectSha256(), 0, 100, definition.retentionUntil())));
        assertThatThrownBy(() -> store.beginInlineMediaPublication(key, publish, intent)
                .publish(rejected, Optional.empty(), Optional.empty(), NOW))
                .hasMessageContaining("changed a declared Stage member");
        assertThat(store.externalMedia(key)).isEmpty();
        var root = new DatasetExternalMediaManifest(frozen.logical().definitionSha256(), definition.retentionUntil(),
                List.of(member.prove(staged, member.objectSha256(), definition.retentionUntil())));
        var roles = new JdbcRoleStore(db);
        var role = Role.of("media_reader");
        var assignment = UserRoleAssignment.of(intent.principal(), role.name());
        assertThat(roles.createRole(role)).isTrue();
        assertThat(roles.grantRoleToUser(assignment)).isTrue();
        var pending = store.beginInlineMediaPublication(key, publish, intent);
        // Exercise the full revocation and regrant interval before the terminal transaction.
        assertThat(roles.revokeRoleFromUser(intent.principal(), role.name())).isTrue();
        assertThat(roles.grantRoleToUser(assignment)).isTrue();
        assertThatThrownBy(() -> pending.publish(root, Optional.empty(), Optional.empty(), NOW))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Stage authorization changed");
        assertThat(store(db).find(key).orElseThrow().snapshot()).isEmpty();
        assertThat(store(db).externalMedia(key)).isEmpty();
        store.beginInlineMediaPublication(key, publish, intent)
                .publish(root, Optional.empty(), Optional.empty(), NOW);
        var restarted = store(db);
        assertThat(restarted.externalMedia(key)).contains(root);
        assertThat(restarted.find(key).orElseThrow().snapshot()).contains(publish);
        assertThat(restarted.beginInlineMediaPublication(key, publish, intent)
                .publish(root, Optional.empty(), Optional.empty(), NOW)
                .readManifestSha256()).contains(publish.manifestSha256());

        var other = enroll(restarted, "tenant-a", "independent", Optional.of(declaration));
        var otherKey = other.cohort().definition().key();
        var otherRoot = new DatasetExternalMediaManifest(other.logical().definitionSha256(),
                other.cohort().definition().retentionUntil(), root.members());
        restarted.beginInlineMediaPublication(otherKey, other.publication(), other.cohort().intent())
                .publish(otherRoot, Optional.empty(), Optional.empty(), NOW);
        var expired = definition.retentionUntil().plusMillis(1);
        restarted.retire(key, expired);
        var release = restarted.claimSourceReleases(key, expired);
        assertThat(release).hasSize(1);
        restarted.acknowledgeSourceRelease(release.get(0), expired);
        assertThat(restarted.externalMedia(key)).contains(root);
        assertThat(restarted.externalMedia(otherKey)).contains(otherRoot);
        assertThat(restarted.find(otherKey).orElseThrow().snapshot()).contains(other.publication());
    }

    @Test
    void recordsOnlyIndependentExactAnnotationTransitionsAndPreservesTheOriginalRelease() throws Exception {
        verifyExternalMediaAnnotationReview(MigratedPostgres.create());
    }

    static void verifyExternalMediaAnnotationReview(DataSource db) throws Exception {
        var store = store(db);
        var staged = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/media.bin", "exact-v1", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("sample-1", UUID.randomUUID(), NOW,
                "media", UUID.randomUUID(), 3, "media.bin", staged, "a".repeat(64), 64, 36);
        var frozen = enroll(store, "tenant-a", "annotation-workflow",
                Optional.of(new DatasetExternalMediaManifest.Declaration(List.of(member))));
        var key = frozen.cohort().definition().key();
        var horizon = frozen.cohort().definition().retentionUntil();
        var root = new DatasetExternalMediaManifest(frozen.logical().definitionSha256(), horizon,
                List.of(member.prove(staged, member.objectSha256(), horizon)));
        store.beginInlineMediaPublication(key, frozen.publication(), frozen.cohort().intent())
                .publish(root, Optional.empty(), Optional.empty(), NOW);

        var target = new Target(frozen.publication().manifestSha256(), root.sha256(), member.memberId(),
                64, 36, "b".repeat(64));
        var stream = UUID.randomUUID();
        var submitted = new Command(UUID.randomUUID(), stream, null, Action.SUBMIT, target, "e".repeat(64));
        var first = store.appendExternalMediaAnnotation(key, submitted, "annotator", NOW);
        var restarted = store(db);
        assertThat(restarted.appendExternalMediaAnnotation(key, submitted, "annotator", NOW.plusMillis(1)))
                .isEqualTo(first);
        assertThatThrownBy(() -> restarted.appendExternalMediaAnnotation(key, submitted, "other-actor", NOW))
                .hasMessageContaining("original authenticated action");
        var wrongRoot = new Target(target.manifestSha256(), "d".repeat(64), target.memberId(), 64, 36,
                target.taxonomySha256());
        var bad = new Command(UUID.randomUUID(), stream, null, Action.SUBMIT, wrongRoot, submitted.annotationSha256());
        assertThatThrownBy(() -> restarted.appendExternalMediaAnnotation(key, bad, "annotator", NOW))
                .hasMessageContaining("differs from the original release");
        var outOfBounds = new Target(target.manifestSha256(), target.mediaRootSha256(), target.memberId(), 63, 36,
                target.taxonomySha256());
        var wrongExtent = new Command(UUID.randomUUID(), UUID.randomUUID(), null, Action.SUBMIT, outOfBounds,
                submitted.annotationSha256());
        assertThatThrownBy(() -> restarted.appendExternalMediaAnnotation(key, wrongExtent, "annotator", NOW))
                .hasMessageContaining("outside the exact published sample");

        var approved = new Command(UUID.randomUUID(), stream, submitted.eventId(), Action.APPROVE, target,
                submitted.annotationSha256());
        assertThatThrownBy(() -> restarted.appendExternalMediaAnnotation(key, approved, "annotator", NOW))
                .hasMessageContaining("non-independent");
        var rejection = new Command(UUID.randomUUID(), stream, submitted.eventId(), Action.REJECT, target,
                submitted.annotationSha256());
        assertThat(restarted.appendExternalMediaAnnotation(key, approved, "reviewer", NOW).actor())
                .isEqualTo("reviewer");
        assertThatThrownBy(() -> restarted.appendExternalMediaAnnotation(key, rejection, "other-reviewer", NOW))
                .hasMessageContaining("original review target");
        assertConcurrentAnnotationDecision(db, key, target);

        var withdrawal = new Command(UUID.randomUUID(), stream, approved.eventId(), Action.WITHDRAW, target,
                submitted.annotationSha256());
        assertThat(restarted.appendExternalMediaAnnotation(key, withdrawal, "reviewer", NOW).command())
                .isEqualTo(withdrawal);
        assertThat(restarted.appendExternalMediaAnnotation(key, submitted, "annotator", NOW)).isEqualTo(first);
        assertThat(restarted.find(key).orElseThrow().readManifestSha256()).contains(target.manifestSha256());
        assertThat(restarted.externalMedia(key)).contains(root);
        assertThatThrownBy(() -> restarted.appendExternalMediaAnnotation(key, withdrawal, "reviewer", horizon))
                .hasMessageContaining("expired");
    }

    private static void assertConcurrentAnnotationDecision(DataSource db, Key key, Target target) throws Exception {
        var stream = UUID.randomUUID();
        var submitted = new Command(UUID.randomUUID(), stream, null, Action.SUBMIT, target, "f".repeat(64));
        store(db).appendExternalMediaAnnotation(key, submitted, "annotator", NOW);
        var start = new java.util.concurrent.CyclicBarrier(2);
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var decisions = new ArrayList<java.util.concurrent.Future<Boolean>>();
            for (Action action : List.of(Action.APPROVE, Action.REJECT)) {
                decisions.add(pool.submit(() -> {
                    start.await(10, java.util.concurrent.TimeUnit.SECONDS);
                    var candidate = new Command(UUID.randomUUID(), stream, submitted.eventId(), action, target,
                            submitted.annotationSha256());
                    try {
                        store(db).appendExternalMediaAnnotation(key, candidate, "reviewer-" + action, NOW);
                        return true;
                    } catch (IllegalArgumentException conflict) {
                        assertThat(conflict).hasMessageContaining("original review target");
                        return false;
                    }
                }));
            }
            assertThat(decisions.get(0).get(15, java.util.concurrent.TimeUnit.SECONDS))
                    .isNotEqualTo(decisions.get(1).get(15, java.util.concurrent.TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void reopensOriginalMediaProofAcrossFullAndTerminalPages() throws Exception {
        verifyPagedExternalMediaPublication(MigratedPostgres.create());
    }

    static void verifyPagedExternalMediaPublication(DataSource db) throws Exception {
        var store = store(db);
        var staged = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/media.bin", "exact-v1", 512);
        var stageId = java.util.UUID.randomUUID();
        var profile = java.util.UUID.randomUUID();
        var originals = java.util.stream.IntStream.range(0, 129)
                .mapToObj(i -> new DatasetExternalMediaManifest.DeclaredMember("sample-%03d".formatted(128 - i),
                        stageId, NOW, "media", profile, 3, "media.bin", staged, "a".repeat(64), i, 1))
                .toList();
        var declaration = new DatasetExternalMediaManifest.Declaration(originals);
        var duplicate = new java.util.ArrayList<>(originals);
        duplicate.add(originals.get(0));
        assertThatThrownBy(() -> new DatasetExternalMediaManifest.Declaration(duplicate))
                .hasMessageContaining("Duplicate external Dataset member ID");
        var policy = CanonicalJsonMapper.readValueUnchecked("""
                {"revision":"quality-paged","allowedUses":["TRAINING"],"minimumCounts":{"TRAIN":129},"assignments":[]}
                """, com.fasterxml.jackson.databind.node.ObjectNode.class);
        var assignments = policy.withArray("assignments");
        declaration.members().forEach(member -> assignments.addObject().put("memberId", member.memberId())
                .put("groupId", "same-episode").put("split", "TRAIN"));
        var frozen = enroll(store, "tenant-a", "paged", Optional.of(declaration), Optional.of(policy));
        var cohort = frozen.cohort();
        var key = cohort.definition().key();
        assertThat(store(db).externalMediaPage(key, 0)).isEmpty();
        try (var c = db.getConnection(); var statement = c.createStatement()) {
            try (var rows = statement.executeQuery("""
                    SELECT count(*),count(members),count(declaration_sha256)
                    FROM training_dataset_external_media_pages WHERE dataset_name='paged'
                    """)) {
                rows.next();
                assertThat(rows.getInt(1)).isEqualTo(17);
                assertThat(rows.getInt(2)).isZero();
                assertThat(rows.getInt(3)).isEqualTo(17);
            }
            assertThatThrownBy(() -> statement.executeUpdate("""
                    UPDATE training_dataset_external_media_pages SET declaration='{}'::jsonb
                    WHERE dataset_name='paged' AND ordinal=0
                    """)).hasMessageContaining("page is immutable");
        }
        var root = new DatasetExternalMediaManifest(frozen.logical().definitionSha256(),
                cohort.definition().retentionUntil(), originals.stream()
                        .map(m -> m.prove(staged, m.objectSha256(), cohort.definition().retentionUntil())).toList());
        var quality = new DatasetExternalMediaQualityDecision(DatasetExternalMediaQualityDecision.EXACT_MEDIA_V1,
                frozen.logical().definitionSha256(), root.sha256(), DatasetDefinitionJson.fragmentSha256(policy),
                List.of("TRAINING"), Map.of("TRAIN", 129)).withSliceDigests("1".repeat(64));
        store.beginInlineMediaPublication(key, frozen.publication(), cohort.intent())
                .publish(root, Optional.of(quality), Optional.empty(), NOW);
        assertThat(store(db).externalMediaQuality(key)).contains(quality);
        assertThat(store(db).externalMedia(key)).contains(root);
        var one = store(db).externalMediaPage(key, 1).orElseThrow();
        assertThat(one.rootSha256()).isEqualTo(root.sha256());
        assertThat(one.members()).isEqualTo(root.members().subList(8, 16));
        assertThat(one.nextPage()).isEqualTo(2);
        var last = store(db).externalMediaPage(key, 16).orElseThrow();
        assertThat(last.members()).containsExactly(root.members().get(128));
        assertThat(last.nextPage()).isNull();
        assertThat(store(db).externalMediaPage(key, 17)).isEmpty();
        verifyIndependentMediaPageRead(db, key, last);
        assertThat(root.members().get(0).memberId()).isEqualTo("sample-000");
        assertThat(root.members().get(128).memberId()).isEqualTo("sample-128");
        try (var c = db.getConnection(); var statement = c.createStatement()) {
            try (var result = statement.executeQuery("""
                    SELECT ordinal, jsonb_array_length(members)
                    FROM training_dataset_external_media_pages WHERE dataset_name='paged' ORDER BY ordinal
                    """)) {
                for (int index = 0; index < 17; index++) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(1)).isEqualTo(index);
                    assertThat(result.getInt(2)).isEqualTo(index == 16 ? 1 : 8);
                }
                assertThat(result.next()).isFalse();
            }
            assertThatThrownBy(() -> statement.executeUpdate(
                    "DELETE FROM training_dataset_external_media_pages WHERE dataset_name='paged' AND ordinal=1"))
                    .hasMessageContaining("page is immutable");
        }
        assertThat(store(db).beginInlineMediaPublication(key, frozen.publication(), cohort.intent())
                .publish(root, Optional.of(quality), Optional.empty(), NOW).readManifestSha256())
                .contains(frozen.publication().manifestSha256());
    }

    private static void verifyIndependentMediaPageRead(DataSource db, Key key,
            DatasetExternalMediaManifest.Page last) throws Exception {
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.createStatement()) {
                // Simulate corruption in a different page, not an ordinary application mutation.
                statement.execute("ALTER TABLE training_dataset_external_media_pages "
                        + "DISABLE TRIGGER guard_dataset_external_media_page");
                statement.executeUpdate("""
                        WITH corrupted AS (
                            SELECT ordinal,jsonb_set(members,'{0,offset}','99') AS payload
                            FROM training_dataset_external_media_pages WHERE dataset_name='paged' AND ordinal=0
                        )
                        UPDATE training_dataset_external_media_pages p
                        SET members=corrupted.payload,page_sha256=encode(sha256(convert_to(
                            corrupted.payload::text,'UTF8')),'hex')
                        FROM corrupted WHERE p.dataset_name='paged' AND p.ordinal=corrupted.ordinal
                        """);
                assertThat(JdbcDatasetExternalMediaRoots.findPage(connection, key, 16)).contains(last);
                assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.findPage(connection, key, 0))
                        .hasMessageContaining("cannot be reopened exactly");
                assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.find(connection, key))
                        .hasMessageContaining("cannot be reopened exactly");
            } finally {
                connection.rollback();
            }
        }
    }

    @Test
    void managedCopyClaimsCannotUseUnqualifiedOrMissingSourceEvidence() throws Exception {
        verifyManagedMediaAuthority(MigratedPostgres.create());
    }

    static void verifyManagedMediaAuthority(DataSource db) throws Exception {
        var staged = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/media.bin", "exact-v1", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("sample-1", java.util.UUID.randomUUID(), NOW,
                "media", java.util.UUID.randomUUID(), 3, "media.bin", staged, "a".repeat(64), 0, 100);
        var claimedPublication = java.util.UUID.randomUUID();
        assertThatThrownBy(() -> new DatasetExternalMediaManifest.Declaration(
                List.of(member), Map.of("other", claimedPublication))).hasMessageContaining("declared media member");
        var declaration = new DatasetExternalMediaManifest.Declaration(
                List.of(member), Map.of(member.memberId(), claimedPublication));
        var store = store(db);
        var cohort = enroll(store, "tenant-a", "managed-proof", Optional.of(declaration));
        var key = cohort.cohort().definition().key();
        var captured = cohort.cohort().definition().source();
        var root = new DatasetExternalMediaManifest(cohort.logical().definitionSha256(),
                cohort.cohort().definition().retentionUntil(),
                List.of(member.prove(staged, member.objectSha256(), cohort.cohort().definition().retentionUntil())));
        assertThatThrownBy(() -> store.requireManagedExternalMediaPublication(
                key, cohort.cohort().intent(), "0".repeat(64), NOW))
                .hasMessageContaining("differs from the frozen definition");
        assertThatThrownBy(() -> store.requireManagedExternalMediaPublication(
                key, cohort.cohort().intent(), cohort.logical().definitionSha256(), NOW))
                .hasMessageContaining("lacks an original accepted FILE snapshot");
        assertThatThrownBy(() -> store.beginInlineMediaPublication(
                key, cohort.publication(), cohort.cohort().intent())
                .publish(root, Optional.empty(), Optional.empty(), NOW))
                .hasMessageContaining("lacks an original accepted FILE snapshot");
        assertThat(store.externalMedia(key)).isEmpty();

        // Use the real V352 relation and active pin join: a syntactically plausible private publication
        // plus the same coordinates cannot stand in for an original accepted Stage FILE winner.
        var lance = new TrainingDatasetLifecycleStore.Source(captured.id(), captured.snapshot(), "LANCE",
                captured.uuid(), "s3://warehouse/accepted", captured.schemaFingerprint());
        var owner = SnapshotPinOwner.forTrainingDataset("f".repeat(64)).id();
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                    connection, key, lance, owner, declaration))
                    .hasMessageContaining("not retained by the original accepted FILE snapshot");
            verifyManagedCopyPinJoin(db, connection, key, lance, owner, claimedPublication, declaration);
        }
    }

    /** Isolated metadata fixture for the positive SQL predicate, not a synthetic production custody grant. */
    private static void verifyManagedCopyPinJoin(DataSource db, java.sql.Connection connection, Key key,
            TrainingDatasetLifecycleStore.Source lance, String ownerId, java.util.UUID publication,
            DatasetExternalMediaManifest.Declaration declaration) throws Exception {
        try (var statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA custody_fixture");
            statement.execute("CREATE TABLE custody_fixture.stage_published_exact_file_references AS "
                    + "SELECT * FROM stage_published_exact_file_references WITH NO DATA");
            statement.execute("CREATE TABLE custody_fixture.managed_source_publications AS "
                    + "SELECT * FROM managed_source_publications WITH NO DATA");
            statement.execute("CREATE TABLE custody_fixture.managed_file_snapshot_blob_roots AS "
                    + "SELECT * FROM managed_file_snapshot_blob_roots WITH NO DATA");
            statement.execute("CREATE TABLE custody_fixture.managed_file_complete_snapshots AS "
                    + "SELECT * FROM managed_file_complete_snapshots WITH NO DATA");
            statement.execute("CREATE TABLE custody_fixture.managed_file_snapshot_coverage AS "
                    + "SELECT * FROM managed_file_snapshot_coverage WITH NO DATA");
            statement.execute("CREATE TABLE custody_fixture.managed_source_retained_snapshot_pins AS "
                    + "SELECT * FROM managed_source_retained_snapshot_pins WITH NO DATA");
        }
        connection.setSchema("custody_fixture");
        var member = declaration.members().get(0);
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_published_exact_file_references(tenant_id,fingerprint,publication_id,provider,
                    scope_sha256,object_key,version_id,content_bytes,content_sha256,table_id,snapshot_version)
                VALUES(?,'fixture',?,'S3',?,?,?,?,?,?,?)
                """)) {
            insert.setString(1, key.id().tenantId());
            insert.setObject(2, publication);
            insert.setString(3, member.object().scopeSha256());
            insert.setString(4, member.object().objectKey());
            insert.setString(5, member.object().versionId());
            insert.setLong(6, member.object().sizeBytes());
            insert.setString(7, member.objectSha256());
            insert.setString(8, lance.uuid());
            insert.setLong(9, Long.parseLong(lance.snapshot()));
            insert.executeUpdate();
        }
        try (var insert = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,tenant_id,catalog_name,catalog_incarnation,
                    schema_name,table_name,table_id,published_version,dataset_uri,state)
                VALUES('fixture',?,'lake','current','raw','source',?,?,?,'ACCEPTED')
                """)) {
            insert.setString(1, key.id().tenantId());
            insert.setString(2, lance.uuid());
            insert.setLong(3, Long.parseLong(lance.snapshot()));
            insert.setString(4, lance.location());
            insert.executeUpdate();
        }
        var owner = SnapshotPinOwner.fromId(ownerId);
        try (var insert = connection.prepareStatement("""
                INSERT INTO managed_source_retained_snapshot_pins(catalog_name,catalog_incarnation,tenant_id,
                    table_id,published_version,fingerprint,owner_namespace,owner_generation,owner_attempt)
                VALUES('lake','current',?,?,?,'fixture',?,?,?)
                """)) {
            insert.setString(1, key.id().tenantId());
            insert.setString(2, lance.uuid());
            insert.setLong(3, Long.parseLong(lance.snapshot()));
            insert.setString(4, owner.indexId());
            insert.setInt(5, owner.generation());
            insert.setString(6, owner.attemptId());
            insert.executeUpdate();
        }
        var otherOwner = SnapshotPinOwner.forTrainingDataset("e".repeat(64));
        try (var insert = connection.prepareStatement("""
                INSERT INTO managed_source_retained_snapshot_pins(catalog_name,catalog_incarnation,tenant_id,
                    table_id,published_version,fingerprint,owner_namespace,owner_generation,owner_attempt)
                SELECT catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint,?,?,?
                FROM managed_source_retained_snapshot_pins
                """)) {
            insert.setString(1, otherOwner.indexId());
            insert.setInt(2, otherOwner.generation());
            insert.setString(3, otherOwner.attemptId());
            insert.executeUpdate();
        }
        connection.commit();
        verifyManagedCopyRefreshesEvidenceAfterOwnerWait(db, connection, key, lance, ownerId, declaration);
        verifyInheritedManagedCopy(connection, key, lance, ownerId, declaration);
        var selected = java.util.Set.of(member.memberId());
        var review = new Target("1".repeat(64), "2".repeat(64), member.memberId(),
                member.offset(), member.length(), "3".repeat(64));
        JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, key, lance, ownerId, declaration);
        JdbcDatasetExternalMediaAnnotationEvents.requireApprovalCustody(
                connection, key, lance, ownerId, declaration, review);
        JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                connection, key, lance, otherOwner.id(), declaration, selected);
        try (var statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE stage_published_exact_file_references SET version_id='different'");
            assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                    connection, key, lance, ownerId, declaration)).hasMessageContaining("not retained");
            statement.executeUpdate("UPDATE stage_published_exact_file_references SET version_id='exact-v1'");
            statement.executeUpdate("UPDATE stage_published_exact_file_references "
                    + "SET snapshot_version=snapshot_version+1");
            assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                    connection, key, lance, ownerId, declaration)).hasMessageContaining("not retained");
            statement.executeUpdate("UPDATE stage_published_exact_file_references "
                    + "SET snapshot_version=snapshot_version-1");
        }
        try (var release = connection.prepareStatement(
                "UPDATE managed_source_retained_snapshot_pins SET released_at=clock_timestamp() WHERE owner_namespace=?")) {
            release.setString(1, owner.indexId());
            release.executeUpdate();
        }
        assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                connection, key, lance, ownerId, declaration, selected)).hasMessageContaining("not retained");
        assertThatThrownBy(() -> JdbcDatasetExternalMediaAnnotationEvents.requireApprovalCustody(
                connection, key, lance, ownerId, declaration, review)).hasMessageContaining("not retained");
        JdbcDatasetExternalMediaAnnotationEvents.requireApprovalCustody(
                connection, key, lance, otherOwner.id(), declaration, review);
        JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                connection, key, lance, otherOwner.id(), declaration, selected);
        try (var release = connection.prepareStatement(
                "UPDATE managed_source_retained_snapshot_pins SET released_at=clock_timestamp() WHERE owner_namespace=?")) {
            release.setString(1, otherOwner.indexId());
            release.executeUpdate();
        }
        assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                connection, key, lance, otherOwner.id(), declaration, selected)).hasMessageContaining("not retained");
    }

    private static void verifyInheritedManagedCopy(java.sql.Connection connection, Key key,
            TrainingDatasetLifecycleStore.Source lance, String ownerId,
            DatasetExternalMediaManifest.Declaration declaration) throws Exception {
        String version = Long.toString(Long.parseLong(lance.snapshot()) + 1);
        var descendant = new TrainingDatasetLifecycleStore.Source(lance.id(), version, lance.format(),
                lance.uuid(), lance.location(), lance.schemaFingerprint());
        var restore = connection.setSavepoint();
        try (var statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE managed_source_publications SET generation=1,"
                    + "exact_revision_scope_sha256=repeat('a',64)");
            statement.executeUpdate("""
                    INSERT INTO managed_source_publications(fingerprint,tenant_id,catalog_name,catalog_incarnation,
                        schema_name,table_name,table_id,published_version,base_version,dataset_uri,state,generation,
                        exact_revision_scope_sha256,inherited_membership)
                    SELECT 'append',tenant_id,catalog_name,catalog_incarnation,schema_name,table_name,table_id,
                        published_version+1,published_version,dataset_uri,state,generation,
                        exact_revision_scope_sha256,fingerprint FROM managed_source_publications
                    """);
            assertMissingManagedCopy(connection, key, descendant, ownerId, declaration);
            statement.executeUpdate("""
                    INSERT INTO managed_source_retained_snapshot_pins(catalog_name,catalog_incarnation,tenant_id,
                        table_id,published_version,fingerprint,owner_namespace,owner_generation,owner_attempt)
                    SELECT catalog_name,catalog_incarnation,tenant_id,table_id,published_version+1,
                        'append',owner_namespace,owner_generation,owner_attempt
                    FROM managed_source_retained_snapshot_pins
                    """);
            // UPDATE / MERGE carry inherited_membership too; the separate committed INSERT proof is mandatory.
            assertMissingManagedCopy(connection, key, descendant, ownerId, declaration);
            statement.executeUpdate("INSERT INTO managed_file_complete_snapshots(fingerprint,parent_fingerprint)"
                    + " VALUES ('append','fixture')");
            statement.executeUpdate("INSERT INTO managed_file_snapshot_coverage VALUES ('append','UNKNOWN')");
            assertMissingManagedCopy(connection, key, descendant, ownerId, declaration);
            statement.executeUpdate("UPDATE managed_file_snapshot_coverage SET coverage='COMPLETE'");
            assertMissingManagedCopy(connection, key, descendant, ownerId, declaration);
            statement.executeUpdate("""
                    INSERT INTO managed_file_snapshot_blob_roots
                        (fingerprint,blob_tenant_scope,content_sha256,content_bytes)
                    SELECT 'append',encode(sha256(convert_to(tenant_id,'UTF8')),'hex'),content_sha256,content_bytes
                    FROM stage_published_exact_file_references
                    """);
            JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(connection, key, descendant, ownerId,
                    declaration);
            statement.executeUpdate("UPDATE managed_source_publications SET generation=2 WHERE fingerprint='fixture'");
            assertMissingManagedCopy(connection, key, descendant, ownerId, declaration);
            statement.executeUpdate("UPDATE managed_source_publications SET generation=1 WHERE fingerprint='fixture'");
            statement.executeUpdate("UPDATE stage_published_exact_file_references SET version_id='wrong-version'");
            assertMissingManagedCopy(connection, key, descendant, ownerId, declaration);
        } finally {
            connection.rollback(restore);
        }
    }

    private static void assertMissingManagedCopy(java.sql.Connection connection, Key key,
            TrainingDatasetLifecycleStore.Source lance, String ownerId,
            DatasetExternalMediaManifest.Declaration declaration) {
        assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                connection, key, lance, ownerId, declaration)).hasMessageContaining("not retained");
    }

    private static void verifyManagedCopyRefreshesEvidenceAfterOwnerWait(DataSource db, java.sql.Connection writer,
            Key key, TrainingDatasetLifecycleStore.Source lance, String ownerId,
            DatasetExternalMediaManifest.Declaration declaration) throws Exception {
        var pool = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var reader = db.getConnection(); var update = writer.createStatement()) {
            reader.setSchema("custody_fixture");
            reader.setAutoCommit(false);
            int backend;
            try (var query = reader.createStatement(); var rows = query.executeQuery("SELECT pg_backend_pid()")) {
                assertThat(rows.next()).isTrue();
                backend = rows.getInt(1);
            }
            // A pure fence wait does not alter the locked row. Only the independently joined exact
            // evidence changes; a stale statement snapshot would still see the previous object version.
            try (var locked = update.executeQuery("SELECT 1 FROM managed_source_publications FOR UPDATE")) {
                assertThat(locked.next()).isTrue();
            }
            update.executeUpdate("UPDATE stage_published_exact_file_references SET version_id='new-after-lock'");
            var result = pool.submit(() -> {
                assertThatThrownBy(() -> JdbcDatasetExternalMediaRoots.requireOriginalManagedCopies(
                        reader, key, lance, ownerId, declaration)).hasMessageContaining("not retained");
                return null;
            });
            try (var probe = writer.prepareStatement("SELECT cardinality(pg_blocking_pids(?)) > 0")) {
                probe.setInt(1, backend);
                org.awaitility.Awaitility.await("consumer reaches the original publication fence")
                        .pollInSameThread().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(5))
                        .until(() -> {
                            try (var rows = probe.executeQuery()) {
                                return rows.next() && rows.getBoolean(1);
                            }
                        });
            } finally {
                writer.commit();
            }
            result.get(5, java.util.concurrent.TimeUnit.SECONDS);
            reader.rollback();
            update.executeUpdate("UPDATE stage_published_exact_file_references SET version_id='exact-v1'");
            writer.commit();
        } finally {
            pool.shutdownNow();
        }
    }

    static void verify(DataSource db) {
        var store = store(db);
        var anchors = new JdbcExecutionAnchorStore(db);
        var expected = new HashMap<ReadIdentity, ReadLease>();
        ReadRequest retired = null;
        for (String tenant : List.of("tenant-a", "tenant-b")) {
            var cohort = publish(store, tenant);
            for (int i = 0; i < TrainingDatasetLifecycleStore.MAX_READ_LOOKUPS / 2; i++) {
                String id = tenant + "-read-" + i;
                var anchor = anchors.tryAcquire(id, "coordinator", "instance", Duration.ofMinutes(5))
                        .orElseThrow();
                var request = ReadRequest.snapshot(cohort.definition().key(), cohort.manifest(), "owner", id,
                        cohort.definition().columns(), anchor.ownerId(), anchor.ownerIncarnation(),
                        anchor.fencingToken(), NOW.plusSeconds(30));
                var lease = store.prepareRead(request, cohort.intent(), NOW);
                switch (i % 3) {
                    case 1 -> {
                        assertThat(store.activateRead(request, NOW)).isTrue();
                        lease = new ReadLease(request, null, TrainingDatasetReadState.ACTIVE);
                    }
                    case 2 -> {
                        lease = store.requestClose(tenant, id, "owner", NOW).orElseThrow();
                    }
                    default -> { }
                }
                expected.put(ReadIdentity.of(request), lease);
                if (i == 1 && retired == null) {
                    assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
                    retired = request;
                }
            }
        }
        var keys = new ArrayList<>(expected.keySet());
        assertThat(keys).hasSize(256);
        assertThat(store.findReads(keys)).containsExactlyInAnyOrderEntriesOf(expected);
        assertThat(store.findReads(List.of())).isEmpty();
        var first = java.util.Objects.requireNonNull(retired);
        var identity = ReadIdentity.of(first);
        var missing = new ReadIdentity("tenant-a", "no-read");
        var anotherTenant = new ReadIdentity("tenant-b", first.readId());
        assertThat(store.findReads(List.of(identity, missing, anotherTenant)))
                .containsExactlyInAnyOrderEntriesOf(Map.of(identity, expected.get(identity)));
        assertThatThrownBy(() -> store.findReads(List.of(identity, identity)))
                .hasMessageContaining("Invalid bounded Dataset read lookup");
        keys.add(missing);
        assertThatThrownBy(() -> store.findReads(keys)).hasMessageContaining("Invalid bounded Dataset read lookup");
        // Only the actual ordinary query retirement predicate changes the durable lease.
        assertThat(store.reconcileSnapshotRead(first, NOW)).isTrue();
        assertThat(store.findReads(List.of(identity))).containsEntry(identity,
                new ReadLease(first, null, TrainingDatasetReadState.DRAINED));
        // Actual durable expiry after a store reopen. No local reader map is involved.
        var restarted = store(db);
        var due = expected.values().stream().filter(read ->
                read.state() == TrainingDatasetReadState.PREPARING || read.state() == TrainingDatasetReadState.ACTIVE)
                .map(read -> ReadIdentity.of(read.request())).filter(key -> !key.equals(identity))
                .sorted(java.util.Comparator.comparing(ReadIdentity::readId)).toList();
        assertThat(restarted.requestExpiredDataReads(32, NOW.plusSeconds(29))).isEmpty();
        var closed = new ArrayList<ReadIdentity>();
        for (int offset = 0; offset < due.size(); offset += 32) {
            var page = restarted.requestExpiredDataReads(32, NOW.plusSeconds(30));
            assertThat(page).containsExactlyElementsOf(due.subList(offset, Math.min(due.size(), offset + 32)));
            closed.addAll(page);
        }
        assertThat(closed).containsExactlyElementsOf(due);
        assertThat(restarted.requestExpiredDataReads(32, NOW.plusSeconds(60))).isEmpty();
        assertThat(restarted.findReads(closed).values()).allSatisfy(read ->
                assertThat(read.state()).isEqualTo(TrainingDatasetReadState.CLOSING));
        assertThat(restarted.findReadByExecution(first.readId()).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.DRAINED);
        verifyClosingReplay(db, anchors, restarted, expected, identity);
    }

    /** Actual bounded keyset reads after commit/restart; close observation itself never drains a lease. */
    private static void verifyClosingReplay(DataSource db, JdbcExecutionAnchorStore anchors,
            JdbcTrainingDatasetLifecycleStore restarted, Map<ReadIdentity, ReadLease> expected, ReadIdentity drained) {
        var closing = expected.keySet().stream().filter(key -> !key.equals(drained))
                .sorted(java.util.Comparator.comparing(ReadIdentity::tenantId).thenComparing(ReadIdentity::readId))
                .toList();
        var replayed = new ArrayList<ReadIdentity>();
        Optional<TrainingDatasetLifecycleStore.ClosingReadCursor> cursor = Optional.empty();
        ReadIdentity later;
        var first = restarted.closingDataReads(cursor, 32);
        assertThat(first.identities()).containsExactlyElementsOf(closing.subList(0, 32));
        replayed.addAll(first.identities());
        cursor = first.next();

        // Freeze the upper key for this sweep. A new ordinary reader closes after the first page.
        var prior = expected.values().stream()
                .filter(read -> read.request().key().id().tenantId().equals("tenant-b")).findFirst()
                .orElseThrow().request();
        String laterId = "tenant-b-zzz-later";
        var anchor = anchors.tryAcquire(laterId, "coordinator", "instance", Duration.ofMinutes(5)).orElseThrow();
        var request = ReadRequest.snapshot(prior.key(), prior.manifestSha256(), prior.principal(), laterId,
                prior.columns(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                NOW.plusSeconds(60));
        var intent = restarted.find(prior.key()).orElseThrow().intent().orElseThrow();
        assertThat(restarted.prepareRead(request, intent, NOW).state()).isEqualTo(TrainingDatasetReadState.PREPARING);
        later = ReadIdentity.of(request);
        assertThat(restarted.requestClose(later.tenantId(), later.readId(), request.principal(), NOW)
                .orElseThrow().state()).isEqualTo(TrainingDatasetReadState.CLOSING);

        while (cursor.isPresent()) {
            // A new JDBC store instance must continue the same finite logical sweep.
            var page = store(db).closingDataReads(cursor, 32);
            assertThat(page.identities()).hasSizeLessThanOrEqualTo(32);
            replayed.addAll(page.identities());
            cursor = page.next();
        }
        assertThat(replayed).containsExactlyElementsOf(closing).doesNotContain(later, drained);
        var nextSweep = store(db).closingDataReads(Optional.empty(), 256);
        var all = new ArrayList<>(closing);
        all.add(later);
        assertThat(nextSweep.identities()).containsExactlyElementsOf(all);
        assertThat(nextSweep.next()).isEmpty();
        assertThat(restarted.findReads(all).values()).allSatisfy(read ->
                assertThat(read.state()).isEqualTo(TrainingDatasetReadState.CLOSING));
    }

    record Cohort(Definition definition, Intent intent, String manifest) { }

    record FrozenCohort(Cohort cohort, TrainingDatasetVersion logical, SnapshotPublication publication) {}

    private static Cohort publish(JdbcTrainingDatasetLifecycleStore store, String tenant) {
        var frozen = enroll(store, tenant, Optional.empty());
        var cohort = frozen.cohort();
        store.markSnapshotPublished(cohort.definition().key(), frozen.publication(), cohort.intent(), NOW);
        return cohort;
    }

    private static FrozenCohort enroll(JdbcTrainingDatasetLifecycleStore store, String tenant,
            Optional<DatasetExternalMediaManifest.Declaration> media) {
        return enroll(store, tenant, "batch", media);
    }

    static FrozenCohort enroll(JdbcTrainingDatasetLifecycleStore store, String tenant, String dataset,
            Optional<DatasetExternalMediaManifest.Declaration> media) {
        return enroll(store, tenant, dataset, media, Optional.empty());
    }

    private static FrozenCohort enroll(JdbcTrainingDatasetLifecycleStore store, String tenant, String dataset,
            Optional<DatasetExternalMediaManifest.Declaration> media,
            Optional<com.fasterxml.jackson.databind.JsonNode> quality) {
        return enroll(store, tenant, dataset, 1, media, quality, Optional.empty());
    }

    static FrozenCohort enroll(JdbcTrainingDatasetLifecycleStore store, String tenant, String dataset,
            long version, Optional<DatasetExternalMediaManifest.Declaration> media,
            Optional<com.fasterxml.jackson.databind.JsonNode> quality,
            Optional<com.fasterxml.jackson.databind.JsonNode> derivation) {
        var key = new Key(new TrainingDatasetId(tenant, "lake", "ml", dataset), version);
        var source = JdbcTrainingDatasetLifecycleStoreTest.definition(key);
        var definition = new Definition(key, source.source(), source.columns(), source.outputSchemaBase64(),
                source.outputSchemaSha256(), source.retentionUntil(),
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(tenant + "-" + dataset
                        + (version == 1 ? "" : "-" + version))).id(),
                TrainingDatasetReadStrategy.SNAPSHOT, source.sourceCatalogSha256());
        var hold = new DatasetSourceHold(definition.source(), definition.sourceCatalogSha256(),
                "batch-selection", definition.pinOwner());
        var original = JdbcTrainingDatasetLifecycleStoreTest.catalogVersion(key.id(), key.version());
        var logical = media.map(declaration -> {
            var originalDefinition = (com.fasterxml.jackson.databind.node.ObjectNode) CanonicalJsonMapper
                    .readValueUnchecked(original.definitionJson(), com.fasterxml.jackson.databind.JsonNode.class);
            originalDefinition.put("read_strategy", "SNAPSHOT");
            var mediaDefinition = CanonicalJsonMapper.writeValueAsStringUnchecked(declaration);
            originalDefinition.set("external_media", CanonicalJsonMapper.readValueUnchecked(
                    mediaDefinition, com.fasterxml.jackson.databind.JsonNode.class));
            quality.ifPresent(value -> originalDefinition.set("external_media_quality", value));
            derivation.ifPresent(value -> originalDefinition.set("external_media_derivation", value));
            String json = CanonicalJsonMapper.writeValueAsStringUnchecked(originalDefinition);
            return new TrainingDatasetVersion(original.id(), original.version(), original.ownerPrincipal(),
                    original.sourceSnapshots(), original.featureVersions(), original.labelColumn(),
                    original.normalizedPlan(), original.normalizedPlanSha256(), original.splitKind(),
                    original.splitSeed(), original.splitSpecJson(), original.schemaJson(), original.lineageJson(),
                    json, Sha256Digests.sha256Hex(json), original.createdAt());
        }).orElse(original);
        var scope = new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("label", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", dataset), Set.of(), Privilege.ALTER,
                    AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
        var intent = new Intent("owner", scope);
        store.createWithSources(logical, definition, List.of(hold), false, NOW);
        store.reservePublication(key, intent, NOW);
        store.confirmSourceHold(key, intent, hold, ignored -> {}, NOW);
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(scope), hold.readIdentity());
        return new FrozenCohort(new Cohort(definition, intent, manifest), logical,
                new SnapshotPublication(manifest, hold.readIdentity(), NOW));
    }

    static JdbcTrainingDatasetLifecycleStore store(DataSource db) {
        return store(db, Set.of());
    }

    private static JdbcTrainingDatasetLifecycleStore store(DataSource db, Set<String> deniedTenants) {
        var authority = new GenerationTransactionAuthority() {
            @Override public AuthorizedDispatch authorize(java.sql.Connection c, String tenant, String job) {
                throw new AssertionError("No export job");
            }

            @Override public void requireCurrent(java.sql.Connection c,
                    org.pangrova.generation.api.job.GenerationDispatchSpec spec) {
                throw new AssertionError("No export dispatch");
            }

            @Override public void requireCurrent(java.sql.Connection c, String tenant, String principal,
                    DeferredAuthorizationScope scope) {
                assertThat(tenant).isIn("tenant-a", "tenant-b");
                assertThat(principal).isEqualTo("owner");
                if (deniedTenants.contains(tenant)) {
                    throw new org.pangrova.security.api.exception.AuthorizationDeniedException("Test policy revoked");
                }
            }
        };
        return new JdbcTrainingDatasetLifecycleStore(db, (c, job, dispatch, pages) -> {
            throw new AssertionError("No export");
        }, authority, new JdbcExecutionTransactionFence());
    }


    @Test
    void producerAttestedValidatorPolicyDigestSurvivesRestartAndRejectsChangedReport() throws Exception {
        // Persistence verifies the immutable qualified policy identity, never the external decoder output.
        verifyProducerValidatorPolicyBinding(MigratedPostgres.create(), """
                {
                  "members": [
                    {
                      "category": "cat-b",
                      "clockDeviationNanos": 4,
                      "expectedSensors": 2,
                      "labelConsistent": true,
                      "mediaValid": true,
                      "memberId": "sample-b",
                      "missingSensors": 0,
                      "presentFields": 10,
                      "region": "region-b",
                      "requiredFields": 10,
                      "scene": "scene-b",
                      "sliceSha256": "2222222222222222222222222222222222222222222222222222222222222222",
                      "source": "src-b",
                      "sourceAllowed": true
                    },
                    {
                      "category": "cat-a",
                      "clockDeviationNanos": 5,
                      "expectedSensors": 2,
                      "labelConsistent": true,
                      "mediaValid": true,
                      "memberId": "样本一",
                      "missingSensors": 1,
                      "presentFields": 8,
                      "region": "region-a",
                      "requiredFields": 10,
                      "scene": "scene-a",
                      "sliceSha256": "1111111111111111111111111111111111111111111111111111111111111111",
                      "source": "src-a",
                      "sourceAllowed": true
                    }
                  ],
                  "producerIdentitySha256": "32058826c415ae42b91c1b95fa75ee7e257053834eed944a053da80cffe25f17",
                  "reportSha256": "c9e8784c4c65e4ff4e4262eb216c9deeb247a5075a1ec1d65b901400ddd97f75",
                  "thresholds": {
                    "maximumClockDeviationNanos": 5,
                    "maximumMemberMissingSensorPpm": 500000,
                    "maximumMissingSensorPpm": 250000,
                    "minimumCategories": 2,
                    "minimumMemberRequiredPpm": 800000,
                    "minimumRegions": 2,
                    "minimumRequiredPpm": 900000,
                    "minimumScenes": 2,
                    "minimumSources": 2
                  },
                  "validatorArtifactSha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                }
                """);
    }

    static void verifyProducerValidatorPolicyBinding(javax.sql.DataSource db, String reportJson) throws Exception {
        var lifecycle = store(db);
        var evidence = CanonicalJsonMapper.readTree(reportJson);
        var objects = new java.util.ArrayList<DatasetExternalMediaManifest.DeclaredMember>();
        var policy = org.pangrova.common.json.CanonicalJsonMapper.createObjectNode().put("revision", "producer-validator");
        policy.putArray("allowedUses").add("TRAINING");
        policy.putObject("minimumCounts").put("TRAIN", 2);
        var assignments = policy.putArray("assignments");
        for (var observation : evidence.path("members")) {
            String id = observation.path("memberId").textValue();
            String safePath = "sample-" + objects.size() + ".bin";
            var exact = new ExactObjectRevision(StorageType.S3, "d".repeat(64), "stage/" + safePath, "fixture-v1", 100);
            objects.add(new DatasetExternalMediaManifest.DeclaredMember(id, UUID.randomUUID(), NOW, "media",
                    UUID.randomUUID(), 3, safePath, exact, observation.path("sliceSha256").textValue(), 0, 100));
            assignments.addObject().put("memberId", id).put("groupId", safePath).put("split", "TRAIN");
        }
        policy.set("validatorEvidence", evidence);
        var declaration = new DatasetExternalMediaManifest.Declaration(objects);
        var enrolled = enroll(lifecycle, "tenant-a", "producer-report", Optional.of(declaration), Optional.of(policy));
        var key = enrolled.cohort().definition().key();
        var horizon = enrolled.cohort().definition().retentionUntil();
        var root = new DatasetExternalMediaManifest(enrolled.logical().definitionSha256(), horizon,
                objects.stream().map(item -> item.prove(item.object(), item.objectSha256(), horizon)).toList());
        var passing = new DatasetExternalMediaQualityDecision(DatasetExternalMediaQualityDecision.EXACT_MEDIA_V1,
                enrolled.logical().definitionSha256(), root.sha256(), DatasetDefinitionJson.fragmentSha256(policy),
                List.of("TRAINING"), Map.of("TRAIN", 2)).withSliceDigests("1".repeat(64));
        lifecycle.beginInlineMediaPublication(key, enrolled.publication(), enrolled.cohort().intent())
                .publish(root, Optional.of(passing), Optional.empty(), NOW);
        var restarted = store(db);
        assertThat(restarted.externalMediaQuality(key)).contains(passing);
        assertThat(restarted.externalMedia(key)).contains(root);
        var changed = policy.deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode) changed.path("validatorEvidence")).put("reportSha256",
                "f".repeat(64));
        var forged = new DatasetExternalMediaQualityDecision(passing.algorithm(), passing.definitionSha256(),
                passing.proofRootSha256(), DatasetDefinitionJson.fragmentSha256(changed), passing.allowedUses(),
                passing.splitCounts()).withSliceDigests(passing.sliceDigestsSha256());
        assertThatThrownBy(() -> restarted.beginInlineMediaPublication(
                key, enrolled.publication(), enrolled.cohort().intent())
                .publish(root, Optional.of(forged), Optional.empty(), NOW))
                .hasMessageContaining("candidate");
        assertThat(restarted.externalMediaQuality(key)).contains(passing);
    }
}
