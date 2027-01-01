package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.SecurityContext;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceOrdinaryPlanResultTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String SCOPE = "a".repeat(64);
    private static final String SCHEMA = "b".repeat(64);
    private static final String MEMBERSHIP = "c".repeat(64);
    private static final String MANIFEST = "641cc814774f66e591b91638c0b6373b85a0bd31eaf6115264d88032ac20c671";
    private static final String PLAN = "0c21f67873ba7258cc0e16a2f35c1eb05ae40bca1d53e6810ba8e90ab1220ccf";
    private static final long MIB = 1024L * 1024;

    @Test
    void physicalStageReferenceHasOneWireOrderAcrossWorkerAndCoordinator() {
        var result = exact("data/stage.rewrite", 64, MANIFEST);
        assertThat(MaintenanceStageObjectAuthority.resultReference(result))
                .isEqualTo("{\"sha256\":\"" + MANIFEST + "\",\"uri\":\"" + ROOT
                        + "/data/stage.rewrite\",\"version\":\"version\"}");
    }

    @Test
    void originalOrdinarySdkGroupFactsFreezeRepeatedV300PagesAndV249InputReferences() {
        var fixture = sourceFixture();
        var profile = profile();
        // The two ordinary groups captured from the independent official SDK15 normal local plan.
        // The catalog receipt values below are a codec fixture, not live provider or Native proof.
        var actual = new LanceOrdinaryPlanResult(PLAN, List.of(
                new LanceOrdinaryPlanResult.GroupFact(0,
                        "f852eb936f327a29e9dfce5775501963d527e502175cad6d3f9ba60b64e11710",
                        "2d543af52a86bd59aa615b61740f9a4c47a4b181d9610f1f523023ce994b11b3", 3, 1707, 6),
                new LanceOrdinaryPlanResult.GroupFact(1,
                        "1536db733b3b786487a8d7a2ac0e47bca09715876151d55aabfe4c5aaac7eb85",
                        "6e6537a1c3730f09cbc68c25d55b21feea0b9d5d9b5c6029506d26882b2b8fb5", 2, 1138, 4)));
        var pages = actual.pages(fixture.request(), fixture.source(), profile);
        assertThat(pages).hasSize(2).isEqualTo(actual.pages(fixture.request(), fixture.source(), profile));
        assertThat(pages.get(0).next()).contains(pages.get(1).cursor());
        assertThat(pages.get(1).next()).isEmpty();
        for (int index = 0; index < pages.size(); index++) {
            var page = pages.get(index);
            var group = page.groups().get(0);
            var attempt = new CompactionStage.Attempt(page.cursor().plan(), group, UUID.randomUUID());
            var frozen = LanceOrdinaryRewriteGroup.fromAttempt(attempt);
            var observed = actual.groups().get(index);
            assertThat(frozen.sdkTaskSha256()).isEqualTo(observed.taskSha256());
            assertThat(frozen.inventorySha256()).isEqualTo(observed.inventorySha256());
            assertThat(frozen.profile()).isEqualTo(profile);
            assertThat(frozen.physicalRows()).isEqualTo(observed.physicalRows());
        }
    }

    @Test
    void genuineZeroGroupShapeRetainsItsPlanIdentityInOneTerminalPage() {
        var fixture = sourceFixture();
        var result = new LanceOrdinaryPlanResult(PLAN, new LanceOrdinaryPlanResult.GroupFact[0]);
        var pages = result.pages(fixture.request(), fixture.source(), profile());
        assertThat(pages).hasSize(1);
        assertThat(pages.get(0).groups()).isEmpty();
        assertThat(pages.get(0).next()).isEmpty();
        assertThat(pages.get(0).cursor().plan().fingerprint()).isEqualTo(PLAN);
    }

    @Test
    void emptyOutcomeCannotBeBorrowedFromAnotherPlanOrFromAnExistingRewrite() {
        var original = sourceFixture();
        var empty = new LanceOrdinaryPlanResult(PLAN, List.<LanceOrdinaryPlanResult.GroupFact>of())
                .prepare(original.request(), original.source(), profile());
        empty.requireOriginal(original.request(), original.source());
        empty.requireNoRewrite(empty.plan(), empty.pages().get(0));

        var anotherRun = sourceFixture();
        assertThatThrownBy(() -> empty.requireOriginal(anotherRun.request(), original.source()))
                .hasMessageContaining("Original planning source changed");
        var different = new LanceOrdinaryPlanResult("4".repeat(64), List.<LanceOrdinaryPlanResult.GroupFact>of())
                .prepare(original.request(), original.source(), profile());
        assertThatThrownBy(() -> empty.requireNoRewrite(different.plan(), different.pages().get(0)))
                .hasMessageContaining("original Native plan");

        var actual = new LanceOrdinaryPlanResult(PLAN, List.of(new LanceOrdinaryPlanResult.GroupFact(
                0, "5".repeat(64), "6".repeat(64), 1, 569, 1)))
                .prepare(original.request(), original.source(), profile());
        var noWorkPage = new CompactionPlanPage(CompactionPlanPage.Cursor.start(actual.plan()),
                List.of(), Optional.empty());
        assertThatThrownBy(() -> actual.requireNoRewrite(actual.plan(), noWorkPage))
                .hasMessageContaining("original Native plan");
    }

    @Test
    void finalObservationReconcilesRetainedAndGeneratedExactOriginalReceipts() throws java.io.IOException {
        var original = sourceFixture();
        var request = original.request();
        var reference = SourceSnapshotCodec.decode(original.source().accepted(), request.catalog());
        var state = new SourceTableState(request.key(), reference.tableId(), ROOT, 1, 5, 4, 21,
                reference.schemaSha256(), new byte[]{1});
        var pages = new LanceOrdinaryPlanResult(PLAN, List.of(new LanceOrdinaryPlanResult.GroupFact(
                0, "5".repeat(64), "6".repeat(64), 1, 569, 1))).pages(request, original.source(), profile());
        var plan = pages.get(0).cursor().plan();
        var admitted = new LanceCompactionAuthority.Admission(request.principal(), plan,
                new SourceSnapshot(state, reference));
        var intent = "7".repeat(64);
        var reservation = new SourcePublicationReservation(state, request.run().runId().toString(), intent,
                "_pangrova/prepared/" + intent + ".manifest", Optional.of(reference), SCOPE);
        var manifest = exact(reservation.manifestRelativePath(), 512, "8".repeat(64));
        var transaction = exact(LanceCompactionAuthority.transactionRelativePath(reservation), 64, "9".repeat(64));
        var time = Instant.ofEpochSecond(1_700_000_000);
        var metadata = LanceCompactionFinalPublicationTest.publication(reservation, time, new AtomicInteger(),
                List.of(manifest, transaction)).verifyMetadata(manifest, transaction);
        var readPlan = LanceFinalizationReadPlan.from(admitted);
        var reads = new AtomicInteger();
        var readOnly = LanceCompactionAuthority.reopenObservedMetadata(request.key(), readPlan,
                metadata.identity(), () -> {}, () -> {
                    reads.incrementAndGet();
                    return List.of(transaction, manifest);
                });
        readOnly.requireOriginal(admitted, original.source().accepted());
        assertThat(readOnly.observationReceipts()).isEqualTo(metadata.observationReceipts());
        assertThat(reads).hasValue(1);
        var originalId = metadata.identity();
        var wrongParent = new LanceCompactionAuthority.FinalIdentity(originalId.transactionId(),
                originalId.intentSha256(), originalId.timestampEpochNanos(), ROOT, SCOPE,
                originalId.manifestUri(), ROOT + "/_transactions/other-parent.txn");
        assertThatThrownBy(() -> LanceCompactionAuthority.reopenObservedMetadata(request.key(), readPlan, wrongParent,
                () -> {}, () -> { throw new AssertionError("Cannot read before target validation"); }))
                .hasMessageContaining("metadata targets differ");
        var attempt = new CompactionStage.Attempt(plan, pages.get(0).groups().get(0), UUID.randomUUID());
        var result = exact("_pangrova/maintenance/" + attempt.attemptId() + ".rewrite", 64, MANIFEST);
        var newData = exact("data/z.lance", 64, "a".repeat(64));
        var receipt = new CompactionStage.Receipt(attempt.identity(), MEMBERSHIP,
                MaintenanceStageObjectAuthority.resultReference(result), 2, 128);
        var settled = List.of(new MaintenanceStageObjectAuthority.Settled(receipt, result, List.of(newData)));
        var encoded = LanceCompactionAuthority.stageReadbackReceipts(admitted, attempt, settled.get(0));
        assertThat(LanceCompactionAuthority.stageReadbackReceipts(
                LanceFinalizationReadPlan.from(admitted), attempt, settled.get(0))).isEqualTo(encoded);
        assertThatThrownBy(() -> new LanceFinalizationReadPlan(plan, reference, state.revision() + 1))
                .hasMessageContaining("exact accepted source");
        var locator = new LanceCompactionFinalCommand(1, LanceFinalizationRole.PRODUCER,
                plan.run().runId(), intent, "1".repeat(32), MANIFEST);
        var call = new LanceFinalizationSettlementExchange.Call(locator, 0, 0);
        var response = new LanceFinalizationSettlementExchange.Reply(call, 1,
                LanceFinalizationSettlementExchange.Stage.from(admitted, attempt.group(), settled.get(0)));
        var decoded = CompactionStageFrames.encode(response, LanceFinalizationSettlementExchange.MAX_FRAME_BYTES)
                .read(LanceFinalizationSettlementExchange.Reply.class);
        decoded.requireOriginal(call);
        assertThat(decoded.stage().reopen(plan))
                .isEqualTo(new LanceFinalizationSettlementExchange.Opened(attempt, settled.get(0)));
        assertThatThrownBy(() -> decoded.requireOriginal(new LanceFinalizationSettlementExchange.Call(locator,
                1, 0))).isInstanceOf(java.io.IOException.class);
        var other = new CompactionPlan(plan.run(), plan.table(), plan.source(), "0".repeat(64), plan.budget());
        assertThatThrownBy(() -> decoded.stage().reopen(other)).isInstanceOf(java.io.IOException.class);

        assertThat(encoded).extracting(org.pangrova.protocol.v2.LanceReadObjectReceipt::getRelativePath)
                .containsExactly("_pangrova/maintenance/" + attempt.attemptId() + ".rewrite", "data/z.lance");
        assertThat(metadata.observationReceipts()).extracting(
                org.pangrova.protocol.v2.LanceReadObjectReceipt::getRelativePath)
                .containsExactly(reservation.manifestRelativePath(),
                        LanceCompactionAuthority.transactionRelativePath(reservation));
        var unrelated = new CompactionStage.Attempt(plan, pages.get(0).groups().get(0), UUID.randomUUID());
        assertThatThrownBy(() -> LanceCompactionAuthority.stageReadbackReceipts(admitted, unrelated, settled.get(0)))
                .hasMessageContaining("original Lance settled stage");

        var retained = new CatalogObjectMembership.Required(ROOT + "/data/b.lance", 569);
        var generated = new CatalogObjectMembership.Required(newData.uri(), newData.revision().sizeBytes());
        var proof = new LanceCompactionVerifiedClosure.Observed(5, 21, 1, MANIFEST, SCHEMA,
                manifest.sha256(), transaction.sha256(), List.of(retained), List.of(generated));
        var resolved = LanceCompactionVerifiedClosure.reconcile(admitted, metadata, original.source(), settled, proof);
        assertThat(resolved.members()).containsExactly(exact("data/b.lance", 569, "e".repeat(64)), newData);
        // The original closure contains five data files; only b.lance is retained in the joined publication.
        assertThat(resolved.publicationMetrics().inputFilesReplaced()).isEqualTo(4);
        assertThat(resolved.publicationMetrics().outputFilesPublished()).isEqualTo(1);
        var stale = new SourceTableState(request.key(), reference.tableId(), ROOT, 1, 4, 4, 21,
                reference.schemaSha256(), new byte[]{1});
        var oldReservation = new SourcePublicationReservation(stale, request.run().runId().toString(), intent,
                reservation.manifestRelativePath(), Optional.of(reference), SCOPE);
        var staleMetadata = LanceCompactionFinalPublicationTest.publication(oldReservation, time, new AtomicInteger(),
                List.of(manifest, transaction)).verifyMetadata(manifest, transaction);
        assertThatThrownBy(() -> LanceCompactionVerifiedClosure.reconcile(
                admitted, staleMetadata, original.source(), settled, proof))
                .hasMessageContaining("another original maintenance run");
        assertThatThrownBy(() -> LanceCompactionVerifiedClosure.reconcile(
                admitted, metadata, original.source(), List.of(), proof)).hasMessageContaining("all original");
        var wrongDomain = new LanceCompactionVerifiedClosure.Observed(5, 21, 1, MANIFEST, SCHEMA,
                manifest.sha256(), transaction.sha256(), List.of(generated), List.of(retained));
        assertThatThrownBy(() -> LanceCompactionVerifiedClosure.reconcile(
                admitted, metadata, original.source(), settled, wrongDomain))
                .hasMessageContaining("exact original receipt");
    }

    @Test
    void stageWireKeepsTheOriginalLocatorAndCorroboratesTheFullManifestInventory() throws Exception {
        var original = sourceFixture();
        var request = original.request();
        var locator = new CompactionStageLocator(request.run().tableId(), request.run().runId(),
                request.run().epoch(), 0, 0, UUID.randomUUID(), "1".repeat(64));
        var source = LanceCompactionStageExchange.Source.from(locator, original.source());
        var serialized = CompactionStageFrames.write(source, CompactionStageFrames.MAX_REPLY_BYTES);
        var restored = CompactionStageFrames.read(new java.io.ByteArrayInputStream(serialized),
                CompactionStageFrames.MAX_REPLY_BYTES, LanceCompactionStageExchange.Source.class);
        var decoded = restored.decode(locator, request.catalog(), request.key(), request.table());
        var rebuilt = LanceCompactionAuthority.StageSource.complete(decoded.reference(), request, decoded.closure(),
                decoded.members());
        assertThat(rebuilt.accepted()).isEqualTo(original.source().accepted());
        assertThat(rebuilt.orderedReceipts()).isEqualTo(original.source().orderedReceipts());
        assertThat(decoded.closure().dataMembershipSha256()).isEqualTo(original.source().completeMembershipSha256());

        for (var other : List.of(
                new CompactionStageLocator(locator.tableId(), locator.run(), locator.epoch(), 0, 0,
                        UUID.randomUUID(), locator.requestSha256()),
                new CompactionStageLocator(UUID.randomUUID(), locator.run(), locator.epoch(), 0, 0,
                        locator.attempt(), locator.requestSha256()),
                new CompactionStageLocator(locator.tableId(), locator.run(), locator.epoch() + 1, 0, 0,
                        locator.attempt(), locator.requestSha256()))) {
            assertThatThrownBy(() -> restored.decode(other, request.catalog(), request.key(), request.table()))
                    .hasMessageContaining("issued attempt");
        }
        var differentSeal = new LanceCompactionStageExchange.Source(locator, restored.accepted(), restored.receipts(),
                "e".repeat(64)).decode(locator, request.catalog(), request.key(), request.table());
        assertThatThrownBy(() -> LanceCompactionAuthority.StageSource.complete(differentSeal.reference(), request,
                differentSeal.closure(), differentSeal.members())).hasMessageContaining("original seal");
    }

    @Test
    void boundedPlanningObservationReopensOnlyItsOriginalRecordedRequest() throws IOException {
        var fixture = sourceFixture();
        var original = new LanceOrdinaryPlanResult(PLAN, List.of());
        var profile = profile();
        var evidence = original.prepare(fixture.request(), fixture.source(), profile);
        var bytes = new ByteArrayOutputStream();
        CompactionStageFrames.encode(evidence.observation(), CompactionStageFrames.MAX_COMMAND_BYTES).writeTo(bytes);
        var decoded = LanceRecordedPlanObservation.decode(new ByteArrayInputStream(bytes.toByteArray()));
        assertThat(decoded.requireOriginal(fixture.request(), fixture.source(), profile).pages())
                .isEqualTo(evidence.pages());
        var request = fixture.request();
        var changed = new CompactionPlanningRequest(request.run(), request.key(), request.table(), request.budget(),
                request.catalog(), request.security(), request.deadlineEpochMs() + 1);
        assertThatThrownBy(() -> decoded.requireOriginal(changed, fixture.source(), profile))
                .hasMessageContaining("original recorded source and grant");
    }

    @Test
    void boundedPlanningLocatorCarriesOnlyTheOriginalRunAndScope() throws IOException {
        var fixture = sourceFixture();
        var request = fixture.request();
        var profile = profile();
        var command = LanceRecordedPlanningCommand.from(request, fixture.source(), profile);
        var bytes = new ByteArrayOutputStream();
        bytes.write(CompactionStageFrames.write(command, LanceRecordedPlanningCommand.MAX_BYTES));
        var decoded = LanceRecordedPlanningCommand.decode(new ByteArrayInputStream(bytes.toByteArray()));
        assertThat(decoded).isEqualTo(command);
        assertThat(CompactionStageFrames.value(command).properties()).extracting(java.util.Map.Entry::getKey)
                .containsExactlyInAnyOrder("version", "run", "originalScopeSha256");
        decoded.requireOriginal(request, fixture.source(), profile);
        var changed = new CompactionPlanningRequest(request.run(), request.key(), request.table(), request.budget(),
                request.catalog(), request.security(), request.deadlineEpochMs() + 1);
        assertThatThrownBy(() -> decoded.requireOriginal(changed, fixture.source(), profile))
                .hasMessageContaining("original authorized run");
        assertThatThrownBy(() -> LanceRecordedPlanningCommand.decode(
                new ByteArrayInputStream(new byte[LanceRecordedPlanningCommand.MAX_BYTES + 1])))
                .isInstanceOf(IOException.class).hasMessageContaining("exceeds its bound");
    }

    @Test
    void sharedOriginalSourceInventoryPreservesExactVersionsAndRefusesChangedMembership() throws IOException {
        var original = sourceFixture();
        var inventory = LanceOriginalSourceInventory.from(original.source());
        var response = CompactionStageFrames.encode(inventory, LanceFinalizationSourceExchange.MAX_FRAME_BYTES)
                .read(LanceOriginalSourceInventory.class);
        var reopened = response.reopen(original.request());
        assertThat(reopened.accepted()).isEqualTo(original.source().accepted());
        assertThat(reopened.orderedReceipts()).isEqualTo(original.source().orderedReceipts());
        var members = response.receipts();
        var incomplete = new LanceOriginalSourceInventory(response.accepted(),
                members.subList(0, members.size() - 1), response.membershipSha256(), null);
        assertThatThrownBy(() -> incomplete.reopen(original.request()))
                .hasMessageContaining("complete original seal");
        var corrupted = new LanceOriginalSourceInventory(response.accepted(), members, "0".repeat(64), null);
        assertThatThrownBy(() -> corrupted.reopen(original.request()))
                .hasMessageContaining("complete original seal");
    }

    @Test
    void planningJournalSealBindsTheExactWorkerAndOnlyTheOriginalReadCommand() throws IOException {
        assertOriginalPlanningJournal(sourceFixture());
    }

    @Test
    void zeroAndSingleBtreeRosterSealTheSameOriginalMembershipAndRejectUnadmittedCounts() {
        var entry = new LanceCompactionAuthority.StageSource.BTreeContributor(new UUID(0, 7), 17, "b".repeat(64));
        var empty = new LanceCompactionAuthority.StageSource.IndexRoster(List.of());
        var original = new LanceCompactionAuthority.StageSource.IndexRoster(List.of(entry));
        var membership = "a".repeat(64);
        assertThat(empty.digest(membership))
                .isEqualTo("08c5a10b08416274bd626233f8ee19f0010b9d4cafddf26044b490a722a17a3c");
        assertThat(original.digest(membership))
                .isEqualTo("7e203a97262ca48784a6a7a60d6d63e17d778c6b4d5b9fbc7eced0e8bcdc3015");
        assertThat(original.entries()).containsExactly(
                LanceCompactionAuthority.StageSource.BTreeContributor.reopenNative(entry.nativeEvidence()));
        assertThat(original.digest("c".repeat(64))).isNotEqualTo(original.digest(membership));
        var changed = new LanceCompactionAuthority.StageSource.BTreeContributor(new UUID(0, 7), 18, "b".repeat(64));
        assertThat(new LanceCompactionAuthority.StageSource.IndexRoster(List.of(changed)).digest(membership))
                .isNotEqualTo(original.digest(membership));
        assertThatThrownBy(() -> new LanceCompactionAuthority.StageSource.IndexRoster(List.of(entry, changed)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at most one");
    }

    @Test
    void nativeRosterAcceptsExplicitEmptyOrOneAndNeverTheLegacyEncoding() {
        var entry = new LanceCompactionAuthority.StageSource.BTreeContributor(new UUID(0, 7), 17, "b".repeat(64));
        var empty = LanceCompactionAuthority.StageSource.encodeNativeIndexRoster(Optional.empty());
        var one = LanceCompactionAuthority.StageSource.encodeNativeIndexRoster(Optional.of(entry));
        assertThat(LanceCompactionAuthority.StageSource.reopenNativeIndexRoster(empty)).isEmpty();
        assertThat(LanceCompactionAuthority.StageSource.reopenNativeIndexRoster(one)).contains(entry);
        assertThatThrownBy(() -> LanceCompactionAuthority.StageSource.reopenNativeIndexRoster(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceCompactionAuthority.StageSource.reopenNativeIndexRoster(entry.nativeEvidence()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void recordedIndexedPlanningSurvivesAuthenticatedWireReopenWithoutReusingTheOrdinaryCommand() throws IOException {
        var contributor = UUID.randomUUID();
        verifyIndexedPlanning(List.of(exact("_indices/" + contributor + "/pages.lance", 40, MANIFEST)),
                contributor);
    }

    @Test
    void threeSegmentBTreeUsesOneUnsignedAnchorAndReconcilesOnlyTheNewIndex() throws IOException {
        var anchor = new UUID(0, 5);
        var second = new UUID(Long.MIN_VALUE, 10);
        var last = new UUID(-1, 12);
        var members = List.of(exact("_indices/" + anchor + "/pages.lance", 40, MANIFEST),
                exact("_indices/" + second + "/lookup.lance", 15, MANIFEST),
                exact("_indices/" + second + "/pages.lance", 22, SCHEMA),
                exact("_indices/" + last + "/pages.lance", 40, MANIFEST));
        verifyIndexedPlanning(members, anchor);

        var source = sourceFixture(members).source();
        var digest = indexDigest(members);
        assertThatThrownBy(() -> source.reopenOriginalBTree(
                new LanceCompactionAuthority.StageSource.BTreeContributor(second, 17, digest)))
                .hasMessageContaining("sealed original");
        assertThatThrownBy(() -> source.reopenOriginalBTree(
                new LanceCompactionAuthority.StageSource.BTreeContributor(
                        anchor, 17, indexDigest(members.subList(0, 3)))))
                .hasMessageContaining("sealed original");
        var pair = members.subList(0, 3);
        assertThatThrownBy(() -> sourceFixture(pair).source().reopenOriginalBTree(
                new LanceCompactionAuthority.StageSource.BTreeContributor(anchor, 17, indexDigest(pair))))
                .hasMessageContaining("one or three");
        for (var name : List.of(last.toString().toUpperCase(java.util.Locale.ROOT), "0-0-0-0-5",
                anchor + "/nested", new UUID(0, 0).toString())) {
            var invalid = List.of(exact("_indices/" + name + "/pages.lance", 40, MANIFEST));
            assertThatThrownBy(() -> sourceFixture(invalid).source().reopenOriginalBTree(
                    new LanceCompactionAuthority.StageSource.BTreeContributor(anchor, 17, indexDigest(invalid))))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void remappedSingleFileCanSettleOnlyItsOwnEmptyPlan() {
        var id = UUID.randomUUID();
        var receipt = exact("_indices/" + id + "/page.lance", 40, MANIFEST);
        var members = List.of(receipt);
        var digest = indexDigest(members);
        var fixture = sourceFixture(members, 1);
        var snapshot = SourceSnapshotCodec.decode(fixture.source().accepted(), fixture.request().catalog());
        var roster = new LanceCompactionFinalJoin.RemappedIndex(id, 17, List.of(
                new MaintenanceStageObjectAuthority.Output(receipt.uri(), 40, MANIFEST)));
        var coverage = LanceScalarIndexEvidence.acceptedRemappedCoverage(snapshot, roster, members, digest);
        var indexed = LanceScalarIndexEvidence.bindOriginalBTree(fixture.source(), coverage);
        var result = new LanceOrdinaryPlanResult(PLAN, List.of(), indexed.btreeContributor().orElseThrow());
        var prepared = result.prepare(fixture.request(), indexed, profile());
        assertThat(prepared.indexed()).isTrue();
        assertThat(prepared.pages()).hasSize(1);
        prepared.requireNoRewrite(prepared.plan(), prepared.pages().get(0));
        prepared.requireOriginal(fixture.request(), indexed);
        assertThatThrownBy(() -> prepared.requireOriginal(fixture.request(), fixture.source()))
                .hasMessageContaining("source changed");
        var larger = sourceFixture(members);
        assertThatThrownBy(() -> result.prepare(larger.request(),
                LanceScalarIndexEvidence.bindOriginalBTree(larger.source(), coverage), profile()))
                .hasMessageContaining("one bounded rewrite group");
        assertThatThrownBy(() -> LanceScalarIndexEvidence.acceptedRemappedCoverage(snapshot, roster, members,
                "0".repeat(64))).hasMessageContaining("observed successor revisions");
        var other = new LanceCompactionFinalJoin.RemappedIndex(UUID.randomUUID(), 17, roster.members());
        assertThatThrownBy(() -> LanceScalarIndexEvidence.acceptedRemappedCoverage(snapshot, other, members, digest))
                .hasMessageContaining("successor directory");
    }

    private static String indexDigest(List<CatalogObjectMembership.ExactReceipt> members) {
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var required = members.stream().map(m ->
                new CatalogObjectMembership.Required(m.uri(), m.revision().sizeBytes()));
        return CatalogObjectMembership.verifyExact(scope, required.iterator(), members.iterator()).digest(scope);
    }

    private static void verifyIndexedPlanning(List<CatalogObjectMembership.ExactReceipt> members, UUID contributor)
            throws IOException {
        var fixture = sourceFixture(members);
        var digest = indexDigest(members);
        var evidence = new LanceCompactionAuthority.StageSource.BTreeContributor(contributor, 17, digest);
        var indexed = fixture.source().reopenOriginalBTree(evidence);
        assertThat(indexed.btreeContributor()).contains(evidence);
        var inventory = LanceOriginalSourceInventory.from(indexed);
        assertThat(inventory.reopen(fixture.request()).btreeContributor()).contains(evidence);
        var ordinary = LanceRecordedPlanningCommand.from(fixture.request(), fixture.source(), profile());
        var command = LanceRecordedPlanningCommand.from(fixture.request(), indexed, profile());
        assertThat(command.originalScopeSha256()).isNotEqualTo(ordinary.originalScopeSha256());
        assertThatThrownBy(() -> ordinary.requireOriginal(fixture.request(), indexed, profile()))
                .hasMessageContaining("original authorized run");
        var changedField = fixture.source().reopenOriginalBTree(
                new LanceCompactionAuthority.StageSource.BTreeContributor(contributor, 18, digest));
        assertThatThrownBy(() -> command.requireOriginal(fixture.request(), changedField, profile()))
                .hasMessageContaining("original authorized run");
        assertThatThrownBy(() -> fixture.source().reopenOriginalBTree(
                new LanceCompactionAuthority.StageSource.BTreeContributor(contributor, 17, "a".repeat(64))))
                .hasMessageContaining("sealed original");
        assertThatThrownBy(() -> new LanceOrdinaryPlanResult(PLAN, List.of()).prepare(
                fixture.request(), indexed, profile())).hasMessageContaining("original BTree source");
        var groups = new LanceOrdinaryPlanResult.GroupFact[] {
            new LanceOrdinaryPlanResult.GroupFact(0, "5".repeat(64), "6".repeat(64), 1, 569, 1)
        };
        var result = LanceOrdinaryPlanResult.nativeResult(PLAN, groups,
                LanceCompactionAuthority.StageSource.encodeNativeIndexRoster(Optional.of(evidence)));
        var prepared = result.prepare(fixture.request(), indexed, profile());
        var frame = CompactionStageFrames.encode(prepared.observation(), CompactionStageFrames.MAX_COMMAND_BYTES);
        var reopened = frame.read(LanceRecordedPlanObservation.class)
                .requireOriginal(fixture.request(), indexed, profile());
        var group = reopened.pages().get(0).groups().get(0);
        var attempt = new CompactionStage.Attempt(reopened.plan(), group, UUID.randomUUID());
        var frozen = LanceOrdinaryRewriteGroup.fromRecordedAttempt(attempt);
        assertThat(frozen.btreeContributor()).isEqualTo(evidence);
        assertThat(frozen.inputReference()).startsWith("lance-roster-sdk15-v2:");
        assertThatThrownBy(() -> LanceOrdinaryRewriteGroup.fromAttempt(attempt))
                .hasMessageContaining("reference is not supported");
        assertThatThrownBy(() -> result.prepare(fixture.request(), changedField, profile()))
                .hasMessageContaining("original BTree source");
        assertOriginalPlanningJournal(new Fixture(fixture.request(), indexed));
        assertOriginalFinalizationDigestBindsBTree(fixture, attempt, indexed, changedField);
    }

    private static void assertOriginalFinalizationDigestBindsBTree(Fixture fixture, CompactionStage.Attempt attempt,
            LanceCompactionAuthority.StageSource indexed, LanceCompactionAuthority.StageSource changed)
            throws IOException {
        var request = fixture.request();
        var reference = SourceSnapshotCodec.decode(indexed.accepted(), request.catalog());
        var base = new SourceTableState(request.key(), reference.tableId(), ROOT, 1, 5, 4, 21,
                reference.schemaSha256(), new byte[]{1});
        var source = new SourceSnapshot(base, reference);
        var admission = new LanceCompactionAuthority.Admission(request.principal(), attempt.plan(), source);
        var intent = "7".repeat(64);
        var reservation = new SourcePublicationReservation(base, request.run().runId().toString(), intent,
                "_pangrova/prepared/" + intent + ".manifest", Optional.of(reference), SCOPE);
        var identity = LanceCompactionAuthority.FinalIdentity.from(reservation, Instant.ofEpochSecond(1_700_000_000));
        var owner = new ExecutionAnchor(identity.transactionId().toString(), "coordinator", "incarnation", 5,
                Instant.EPOCH, Instant.ofEpochMilli(10));
        var contributor = indexed.btreeContributor().orElseThrow();
        var builder = finalWorker("builder");
        var observer = finalWorker("observer");
        var lease = new LanceCompactionFinalWorkerLease(owner, 3, 1, builder, observer,
                LanceFinalizationRole.PRODUCER, 16 * MIB, 32 * MIB, contributor, MIB);
        var fingerprint = lease.digest(request, admission, identity, indexed, profile());
        var withoutSpill = new LanceCompactionFinalWorkerLease(owner, 3, 1, builder, observer,
                LanceFinalizationRole.PRODUCER, 16 * MIB, 32 * MIB, contributor);
        assertThat(withoutSpill.digest(request, admission, identity, indexed, profile())).isNotEqualTo(fingerprint);
        assertThatThrownBy(() -> withoutSpill.requireIndexedSpill(1)).hasMessageContaining("spill grant");
        assertThatThrownBy(() -> lease.requireIndexedSpill(MIB + 1)).hasMessageContaining("spill grant");
        var overBudget = new LanceCompactionFinalWorkerLease(owner, 3, 1, builder, observer,
                LanceFinalizationRole.PRODUCER, 16 * MIB, 32 * MIB, contributor, 9 * MIB);
        assertThatThrownBy(() -> overBudget.digest(request, admission, identity, indexed, profile()))
                .hasMessageContaining("original invocation");
        assertThatThrownBy(() -> new LanceCompactionFinalWorkerLease(owner, 3, 1, builder, observer,
                LanceFinalizationRole.OBSERVER, 16 * MIB, 32 * MIB, contributor, MIB))
                .hasMessageContaining("assigned BTree producer");
        assertThatThrownBy(() -> lease.digest(request, admission, identity, changed, profile()))
                .hasMessageContaining("original invocation");
        assertThatThrownBy(() -> lease.digest(request, admission, identity, fixture.source(), profile()))
                .hasMessageContaining("original invocation");
        assertRewrittenIndexReceipts(indexed, identity);
        assertIndexedProducerEvidence(indexed, admission, request, reservation, identity, lease, fingerprint, attempt);
    }

    private static void assertIndexedProducerEvidence(LanceCompactionAuthority.StageSource source,
            LanceCompactionAuthority.Admission admission, CompactionPlanningRequest request,
            SourcePublicationReservation reservation, LanceCompactionAuthority.FinalIdentity identity,
            LanceCompactionFinalWorkerLease lease, String fingerprint, CompactionStage.Attempt attempt) throws IOException {
        var invocation = new SourcePrepareInvocation(identity.transactionId().toString(), identity.intentSha256(),
                "b".repeat(32), 0, "", "https://producer.example.invalid:8443/internal",
                HexFormat.of().parseHex(fingerprint));
        var context = new LanceFinalizationPlanContext.Expected(request, profile(),
                LanceFinalizationReadPlan.from(admission), identity, reservation.receiptProtocol(),
                new LanceFinalizationCatalogExchange.RoleInput(lease, invocation), null);
        var successor = UUID.randomUUID();
        var index = new LanceCompactionFinalJoin.RemappedIndex(successor, 17, List.of(
                new MaintenanceStageObjectAuthority.Output(ROOT + "/_indices/" + successor + "/pages.lance", 75,
                        MANIFEST)));
        var frozen = new LanceCompactionFinalJoin.Frozen(
                new LanceCompactionFinalJoin.Metadata(identity.manifestUri(), 256, MANIFEST),
                new LanceCompactionFinalJoin.Metadata(identity.transactionUri(), 64, SCHEMA), index);
        var producer = lease.producer();
        var joined = new LanceCompactionFinalJoin(invocation.invocationId(), fingerprint, producer,
                new LanceCompactionFinalJoin.PhysicalReads(32, 32, 1, 0, 0), frozen);
        var frame = LanceCompactionFinalReply.encode(joined);
        var actual = LanceCompactionFinalReply.decode(frame, LanceFinalizationRole.PRODUCER);
        assertThatThrownBy(() -> actual.verifyOriginal(invocation, lease, identity, producer)).hasMessageContaining("Ordinary finalization cannot accept");
        var proof = LanceIndexedCompactionProof.verifyProducer(
                actual, context, source, producer);
        var oversized = new LanceCompactionFinalJoin(invocation.invocationId(), fingerprint, producer,
                joined.reads(), new LanceCompactionFinalJoin.Frozen(frozen.manifest(), frozen.transaction(),
                        new LanceCompactionFinalJoin.RemappedIndex(successor, 17, List.of(
                                new MaintenanceStageObjectAuthority.Output(
                                        ROOT + "/_indices/" + successor + "/pages.lance", 2 * MIB, MANIFEST)))));
        assertThatThrownBy(() -> LanceIndexedCompactionProof.verifyProducer(
                oversized, context, source, producer))
                .hasMessageContaining("original producer spill grant");

        assertThat(proof.inventory().index().successor()).isEqualTo(successor);
        assertThat(proof.inventory().outputs()).hasSize(3);
        var initial = new LanceFinalizationObjectExchange.IndexedReserve(
                frozen.manifest(), frozen.transaction(), index);
        var initialWire = CompactionStageFrames.encode(initial, LanceFinalizationObjectExchange.MAX_REPLY_BYTES);
        var initialRoster = initialWire.read(LanceFinalizationObjectExchange.IndexedReserve.class);
        assertThat(initialRoster.freeze(source, identity).outputs())
                .containsExactlyElementsOf(proof.inventory().outputs());
        var originalManifest = frozen.manifest();
        var manifestSlot = new MaintenanceStageObjectAuthority.Output(
                originalManifest.uri(), originalManifest.bytes(), originalManifest.sha256());
        var recorded = new java.util.ArrayList<>(proof.inventory().outputs());
        java.util.Collections.reverse(recorded);
        var reopen = LanceCompactionIndexCandidate.reopen(source, identity, recorded);
        assertThat(reopen.outputs()).containsExactlyElementsOf(proof.inventory().outputs());
        assertThatThrownBy(() -> LanceCompactionIndexCandidate.reopen(source, identity, List.of(
                manifestSlot,
                index.members().get(0), index.members().get(0)))).hasMessageContaining("repeats an original output");
        assertThatThrownBy(() -> LanceCompactionIndexCandidate.reopen(source, identity, List.of(
                manifestSlot,
                index.members().get(0), new MaintenanceStageObjectAuthority.Output(
                        ROOT + "/_indices/" + successor + "/aux.lance", 32, SCHEMA))))
                .hasMessageContaining("lacks the original metadata pair");
        var secondIndex = new MaintenanceStageObjectAuthority.Output(
                ROOT + "/_indices/" + proof.inventory().index().original().segment() + "/other.lance", 32, SCHEMA);
        recorded.add(secondIndex);
        assertThatThrownBy(() -> LanceCompactionIndexCandidate.reopen(source, identity, recorded))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(proof.responseSha256()).hasSize(32);
        var data = exact("_indices/" + successor + "/pages.lance", 75, MANIFEST);
        var manifest = exact(identity.manifestUri().substring(ROOT.length() + 1), 256, MANIFEST);
        var transaction = exact(identity.transactionUri().substring(ROOT.length() + 1), 64, SCHEMA);
        var settled = List.of(manifest, data, transaction);
        assertThat(proof.inventory().verifyJoined(settled, List.of(data, transaction, manifest))).hasSize(64);
        assertThatThrownBy(() -> proof.inventory().verifyJoined(settled, List.of(data, manifest)))
                .hasMessageContaining("ledger and observer receipts");
        var catalogPublication = LanceCompactionFinalPublicationTest.publication(reservation,
                Instant.ofEpochSecond(1_700_000_000), new AtomicInteger(), settled);
        var owned = catalogPublication.verifyIndexedMetadata(proof.inventory(), List.of(data, transaction, manifest));
        var lostSlot = new LanceCompactionAuthority.FinalPublication(reservation, catalogPublication.startedAt(),
                catalogPublication.objects(), () -> catalogPublication.reopenOriginalOutputs().subList(0, 2));
        assertThatThrownBy(() -> lostSlot.verifyIndexedMetadata(proof.inventory(), settled))
                .hasMessageContaining("lacks its original slot roster");
        var early = catalogPublication.reopenOriginalOutputs().get(0);
        var wrongState = new MaintenanceStageObjectAuthority.Recorded(early.slot(),
                org.pangrova.protocol.catalog.enums.CatalogWriteObjectState.ACKNOWLEDGED, early.revision());
        var notVerified = new LanceCompactionAuthority.FinalPublication(reservation, catalogPublication.startedAt(),
                catalogPublication.objects(), () -> List.of(wrongState, catalogPublication.reopenOriginalOutputs().get(1),
                        catalogPublication.reopenOriginalOutputs().get(2)));
        assertThatThrownBy(() -> notVerified.verifyIndexedMetadata(proof.inventory(), settled))
                .hasMessageContaining("differs from its original verified slots");
        var recovered = catalogPublication.reopenVerifiedIndexedMetadata(source, List.of(transaction, data, manifest));
        assertThat(recovered.inventorySha256()).isEqualTo(owned.inventorySha256());
        assertThat(recovered.metadata().manifest()).isEqualTo(manifest);
        assertThatThrownBy(() -> lostSlot.reopenVerifiedIndexedMetadata(source, settled))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> notVerified.reopenVerifiedIndexedMetadata(source, settled))
                .hasMessageContaining("differs from its original verified slots");
        assertThat(owned.metadata().manifest()).isEqualTo(manifest);
        assertThat(owned.indexMembers()).containsExactly(data);
        assertThat(owned.inventorySha256()).isEqualTo(proof.inventory().verifyJoined(settled, settled));
        assertIndexedObserverEvidence(context, source, catalogPublication, recovered, settled);
        assertIndexedCatalogClosure(admission, source, recovered, data, attempt);
        assertThatThrownBy(() -> catalogPublication.reopenVerifiedMetadata())
                .hasMessageContaining("two original verified objects");
        assertThatThrownBy(() -> LanceIndexedCompactionProof.verifyProducer(
                actual, context, source, lease.observer()))
                .hasMessageContaining("incarnation");
    }

    private static void assertIndexedCatalogClosure(LanceCompactionAuthority.Admission admission,
            LanceCompactionAuthority.StageSource source, LanceCompactionAuthority.IndexedFinalReceipts recovered,
            CatalogObjectMembership.ExactReceipt data, CompactionStage.Attempt attempt) {
        var stagedResult = exact("_pangrova/maintenance/" + attempt.attemptId() + ".rewrite", 64, MANIFEST);
        var generated = exact("data/new-indexed.lance", 64, SCHEMA);
        var stagedReceipt = new CompactionStage.Receipt(attempt.identity(), MEMBERSHIP,
                MaintenanceStageObjectAuthority.resultReference(stagedResult), 2, 128);
        var originalStage = new MaintenanceStageObjectAuthority.Settled(stagedReceipt, stagedResult, List.of(generated));
        var observed = new LanceCompactionVerifiedClosure.Observed(5, 21, 1, MANIFEST, SCHEMA, MANIFEST, SCHEMA,
                List.of(), List.of(new CatalogObjectMembership.Required(generated.uri(), 64)));
        var indexed = LanceCompactionVerifiedClosure.reconcileIndexed(
                admission, recovered, source, List.of(originalStage), observed);
        assertThat(indexed.members()).containsExactly(data, generated);
        assertThat(indexed.indexed()).containsSame(recovered);
        assertThat(indexed.publicationMetrics().outputFilesPublished()).isEqualTo(1);
        assertThatThrownBy(() -> LanceCompactionVerifiedClosure.reconcile(
                admission, recovered.metadata(), source, List.of(originalStage), observed))
                .hasMessageContaining("invalid original rewrite data receipt");
    }

    private static void assertIndexedObserverEvidence(LanceFinalizationPlanContext.Expected producer,
            LanceCompactionAuthority.StageSource source, LanceCompactionAuthority.FinalPublication publication,
            LanceCompactionAuthority.IndexedFinalReceipts recovered,
            List<CatalogObjectMembership.ExactReceipt> receipts) throws IOException {
        var assignment = producer.role().assignment();
        var lease = new LanceCompactionFinalWorkerLease(assignment.owner(), assignment.controlEpoch(),
                assignment.deadlineEpochMs(), assignment.producer(), assignment.observer(),
                LanceFinalizationRole.OBSERVER, assignment.readBytes(), assignment.memoryBytes(),
                assignment.indexedContributor());
        var requestHash = lease.digest(producer.request(), producer.readPlan(), producer.identity(), source, profile());
        var pair = new LanceCompactionFinalAssignment(assignment,
                java.net.URI.create("https://producer.invalid:8721" + LanceCompactionFinalCommand.PATH), lease,
                java.net.URI.create("https://observer.invalid:8127" + LanceCompactionFinalCommand.PATH));
        var pairWire = CompactionStageFrames.encode(pair, LanceCompactionFinalCommand.MAX_BYTES);
        assertThat(pairWire.read(LanceCompactionFinalAssignment.class)).isEqualTo(pair);
        var withoutContributor = new LanceCompactionFinalWorkerLease(lease.owner(), lease.controlEpoch(),
                lease.deadlineEpochMs(), lease.producer(), lease.observer(), lease.role(),
                lease.readBytes(), lease.memoryBytes());
        assertThatThrownBy(() -> LanceCompactionAuthority.requireOriginalWorkerPair(
                withoutContributor, Optional.of(assignment))).hasMessageContaining("original Worker pair");
        var original = producer.role().invocation();
        var invocation = new SourcePrepareInvocation(original.executionId(), original.fingerprint(), "c".repeat(32),
                LanceCompactionFinalCommand.pageIndex(LanceFinalizationRole.OBSERVER),
                LanceCompactionFinalCommand.afterPath(LanceFinalizationRole.OBSERVER),
                "https://observer.example.invalid:8443/internal", HexFormat.of().parseHex(requestHash));
        var expected = new LanceFinalizationPlanContext.Expected(producer.request(), producer.profile(),
                producer.readPlan(), producer.identity(), producer.receiptProtocol(),
                new LanceFinalizationCatalogExchange.RoleInput(lease, invocation), assignment);
        var checkpoints = new AtomicInteger();
        var readInput = LanceIndexedCompactionProof.reopenObserverInput(
                expected, source, checkpoints::incrementAndGet, () -> receipts);
        assertThat(readInput.successor()).isEqualTo(recovered.successor());
        assertThat(readInput.fieldId()).isEqualTo(recovered.fieldId());
        assertThat(readInput.metadata().manifest()).isEqualTo(recovered.metadata().manifest());
        assertThat(readInput.members()).containsExactlyElementsOf(recovered.indexMembers());
        assertThat(readInput.observationReceipts()).hasSize(receipts.size());
        assertThat(readInput.observationReceipts().subList(0, 2))
                .containsExactlyElementsOf(readInput.metadata().observationReceipts());
        assertThat(readInput.joinedIndex().objects()).containsExactlyInAnyOrderElementsOf(receipts);

        assertThat(checkpoints.get()).isGreaterThan(1);
        assertThatThrownBy(() -> LanceIndexedCompactionProof.reopenObserverInput(
                expected, source, () -> {}, () -> receipts.subList(0, 2)))
                .hasMessageContaining("original output count");
        var observed = new LanceCompactionVerifiedClosure.Observed(5, 21, 1, MANIFEST, SCHEMA, MANIFEST, SCHEMA,
                List.of(), List.of(new CatalogObjectMembership.Required(ROOT + "/data/next.lance", 17)));
        var ordered = receipts.stream().sorted(java.util.Comparator.comparing(
                CatalogObjectMembership.ExactReceipt::uri)).toList();
        var observer = lease.target();
        var reads = new LanceCompactionFinalJoin.PhysicalReads(32, 32, 1, 0, 0);
        var index = new LanceCompactionFinalJoin.ObservedIndex(recovered.successor(), recovered.fieldId(), ordered);
        var joined = new LanceCompactionFinalJoin(invocation.invocationId(), requestHash, observer, reads,
                new LanceCompactionFinalJoin.Observation(observed, index));
        var wire = LanceCompactionFinalReply.encode(joined);
        var reopened = LanceCompactionFinalReply.decode(wire, LanceFinalizationRole.OBSERVER);
        assertThat(LanceIndexedCompactionProof.verifyObserver(
                reopened, expected, source, publication, observer).inventorySha256())
                .isEqualTo(recovered.inventorySha256());
        assertThatThrownBy(() -> reopened.verifyOriginal(invocation, lease, producer.identity(),
                observer)).hasMessageContaining("Ordinary finalization");
        var originalMembers = List.of(new CatalogObjectMembership.Required(ROOT + "/data/previous.lance", 11));
        var facts = new LanceCompactionObservationProof.ObservationFacts(
                5, 21, 1, MANIFEST, SCHEMA, MANIFEST, SCHEMA, observed.generated());
        var witness = LanceCompactionObservationProof.freezeIndexed(
                reopened, expected, source, publication, observer, originalMembers);
        var witnessBytes = new ByteArrayOutputStream();
        witness.encode().writeTo(witnessBytes);
        var saved = LanceCompactionObservationProof.decode(new ByteArrayInputStream(witnessBytes.toByteArray()));
        assertThat(saved.reopenIndexed(expected, source, publication, originalMembers, facts)).isEqualTo(reopened);
        var changedWitness = new LanceCompactionObservationProof(saved.retainedBitmap(), saved.reads(),
                "f".repeat(64));
        assertThatThrownBy(() -> changedWitness.reopenIndexed(expected, source, publication, originalMembers, facts))
                .hasMessageContaining("originally joined response");
        var wrongIndex = new LanceCompactionFinalJoin.ObservedIndex(recovered.successor(),
                recovered.fieldId() + 1, ordered);
        var wrong = new LanceCompactionFinalJoin(invocation.invocationId(), requestHash, observer, reads,
                new LanceCompactionFinalJoin.Observation(observed, wrongIndex));
        assertThatThrownBy(() -> LanceIndexedCompactionProof.verifyObserver(
                wrong, expected, source, publication, observer))
                .hasMessageContaining("independently reopened successor");
    }

    private static void assertRewrittenIndexReceipts(LanceCompactionAuthority.StageSource source,
            LanceCompactionAuthority.FinalIdentity identity) {
        var successor = UUID.randomUUID();
        var receipt = exact("_indices/" + successor + "/pages.lance", 75, MANIFEST);
        var metadata = new MaintenanceStageObjectAuthority.Output(receipt.uri(), 75, receipt.sha256());
        var frozen = LanceCompactionIndexCandidate.freeze(source, identity, successor, 17, List.of(metadata));
        for (var member : source.orderedReceipts()) {
            if (!member.getRelativePath().startsWith("_indices/")) continue;
            var old = UUID.fromString(member.getRelativePath().split("/")[1]);
            var forged = new MaintenanceStageObjectAuthority.Output(
                    ROOT + "/_indices/" + old + "/different.lance", 75, MANIFEST);
            assertThatThrownBy(() -> LanceCompactionIndexCandidate.freeze(source, identity, old, 17, List.of(forged)))
                    .hasMessageContaining("original publication and BTree field");
        }
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var sole = new CatalogObjectMembership.Required(receipt.uri(), 75);
        var expected = CatalogObjectMembership.verifyExact(scope, List.of(sole).iterator(),
                List.of(receipt).iterator()).digest(scope);
        assertThat(frozen.verifyJoinedMembers(List.of(receipt), List.of(receipt))).isEqualTo(expected);
        var revision = receipt.revision();
        var newer = new CatalogObjectMembership.ExactReceipt(receipt.uri(),
                new ExactObjectRevision(revision.provider(), revision.scopeSha256(), revision.objectKey(),
                        "newer-version", revision.sizeBytes()), receipt.sha256());
        assertThatThrownBy(() -> frozen.verifyJoinedMembers(List.of(receipt), List.of(newer)))
                .hasMessageContaining("original object versions");
        assertThatThrownBy(() -> frozen.verifyJoinedMembers(List.of(receipt), List.of()))
                .hasMessageContaining("ledger and observer receipts");
        assertThatThrownBy(() -> LanceCompactionIndexCandidate.freeze(source, identity, successor, 18, List.of(metadata)))
                .hasMessageContaining("original publication and BTree field");
        assertThatThrownBy(() -> LanceCompactionIndexCandidate.freeze(source, identity, UUID.randomUUID(), 17,
                List.of(metadata))).hasMessageContaining("exact successor directory");
    }

    private static void assertOriginalPlanningJournal(Fixture original) throws IOException {
        var command = LanceRecordedPlanningCommand.from(original.request(), original.source(), profile());
        var owner = org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                .setOwnerIncarnation("original-incarnation").setFencingToken(9).build();
        var worker = finalWorker("original");
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId(command.run().toString())
                .setTaskId(command.taskId()).setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(owner).setWorkerExecutionIdentity(worker.identity().toProto())
                .build();
        long deadline = original.request().deadlineEpochMs();
        var seal = command.seal(attempt, deadline);
        command.requireSeal(seal, deadline);
        var anchor = new ExecutionAnchor(command.run().toString(), owner.getOwnerId(), owner.getOwnerIncarnation(),
                owner.getFencingToken(), Instant.ofEpochMilli(deadline - 1), Instant.ofEpochMilli(deadline));
        var journaled = LanceCompactionAuthority.AssignedPlanningSource.fromJournal(original.source(),
                seal.toByteArray(), command, anchor, worker, deadline);
        assertThat(journaled.seal().toByteArray()).containsExactly(seal.toByteArray());
        var opened = LanceRecordedPlanningExchange.Opened.from(original.request(), profile(), journaled);
        var encoded = CompactionStageFrames.encode(opened, CompactionStageFrames.MAX_REPLY_BYTES);
        var resolved = encoded.read(LanceRecordedPlanningExchange.Opened.class).reopen(command);
        assertThat(resolved.request()).isEqualTo(original.request());
        assertThat(resolved.seal()).isEqualTo(seal);
        assertThat(resolved.source().orderedReceipts()).isEqualTo(original.source().orderedReceipts());
        assertThat(resolved.source().btreeContributor()).isEqualTo(original.source().btreeContributor());
        var otherRun = new LanceRecordedPlanningCommand(1, UUID.randomUUID(), command.originalScopeSha256());
        assertThatThrownBy(() -> opened.reopen(otherRun)).hasMessageContaining("original authorized run");
        assertThatThrownBy(() -> command.requireSeal(seal, deadline + 1))
                .hasMessageContaining("original task admission seal");
        var changedWorker = attempt.toBuilder()
                .setWorkerExecutionIdentity(finalWorker("restarted").identity().toProto()).build();
        assertThatThrownBy(() -> command.requireSeal(seal.toBuilder().setAttempt(changedWorker).build(), deadline))
                .hasMessageContaining("original task admission seal");
        assertThatThrownBy(() -> command.seal(attempt.toBuilder().setTaskId("compact-rewrite").build(), deadline))
                .hasMessageContaining("exact control authority");
    }

    private static LanceOrdinaryRewriteGroup.Profile profile() {
        return new LanceOrdinaryRewriteGroup.Profile(64, 8 * MIB, 8 * MIB, 4, 2, MIB, 0, 2, MIB, MIB,
                64, 64, 8 * MIB, Float.floatToRawIntBits(0.1F));
    }

    private record Fixture(CompactionPlanningRequest request, LanceCompactionAuthority.StageSource source) {}

    @Test
    void finalizationLeaseBindsBothIndependentlyRegisteredIncarnationsAndTheOriginalGrant() {
        var fixture = sourceFixture();
        var request = fixture.request();
        var reference = SourceSnapshotCodec.decode(fixture.source().accepted(), request.catalog());
        var state = new SourceTableState(request.key(), reference.tableId(), ROOT, 1, 5, 4, 21,
                reference.schemaSha256(), new byte[]{1});
        var plan = new LanceOrdinaryPlanResult(PLAN, List.of()).admission(request);
        var admitted = new LanceCompactionAuthority.Admission(request.principal(), plan,
                new SourceSnapshot(state, reference));
        var intent = "7".repeat(64);
        var reservation = new SourcePublicationReservation(state, request.run().runId().toString(), intent,
                "_pangrova/prepared/" + intent + ".manifest", Optional.of(reference), SCOPE);
        var identity = LanceCompactionAuthority.FinalIdentity.from(reservation, Instant.ofEpochSecond(1_700_000_000));
        var owner = new ExecutionAnchor(identity.transactionId().toString(), "coordinator", "incarnation", 5,
                Instant.EPOCH, Instant.ofEpochMilli(10));
        var builder = finalWorker("builder");
        var observer = finalWorker("observer");
        var lease = new LanceCompactionFinalWorkerLease(owner, 3, 1, builder, observer,
                LanceFinalizationRole.OBSERVER, 16 * MIB, 32 * MIB);
        lease.requireLocal(observer.workerId(), observer.identity());
        assertThatThrownBy(() -> lease.requireLocal(observer.workerId(), builder.identity()))
                .hasMessageContaining("Worker incarnation");
        assertThatThrownBy(() -> new LanceCompactionFinalWorkerLease(owner, 3, 1, builder,
                new LanceCompactionFinalWorkerLease.Target("alias", builder.identity()),
                LanceFinalizationRole.OBSERVER, 16 * MIB, 32 * MIB))
                .hasMessageContaining("distinct Workers");
        var changed = new LanceCompactionFinalWorkerLease(owner, 3, 1, builder, observer,
                LanceFinalizationRole.OBSERVER, 17 * MIB, 32 * MIB);
        assertThat(lease.digest(request, admitted, identity, fixture.source(), profile()))
                .isNotEqualTo(changed.digest(request, admitted, identity, fixture.source(), profile()));
        assertThat(lease.digest(request, LanceFinalizationReadPlan.from(admitted), identity, fixture.source(), profile()))
                .isEqualTo(lease.digest(request, admitted, identity, fixture.source(), profile()));
    }

    private static LanceCompactionFinalWorkerLease.Target finalWorker(String name) {
        return new LanceCompactionFinalWorkerLease.Target(name,
                new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString()));
    }

    private static Fixture sourceFixture() {
        return sourceFixture(List.of());
    }

    private static Fixture sourceFixture(List<CatalogObjectMembership.ExactReceipt> index) {
        return sourceFixture(index, 5);
    }

    private static Fixture sourceFixture(List<CatalogObjectMembership.ExactReceipt> index, int files) {
        var deployment = new SourceCatalogDeployment("source", "instance", 1);
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider("lance").setConfigurationFingerprint(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(SCOPE)))).build();
        var version = LanceCompactionAuthority.version("table-id", 4, 5);
        var request = new CompactionPlanningRequest(new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(),
                "owner", 1, version.token()), new SourceTableKey("tenant", new SchemaTableName("schema", "table")),
                new TableIdentity("LANCE", "table-id", ROOT, SCHEMA),
                new CompactionPlan.Budget(1, 4096, 64, 8 * MIB, 32 * MIB, 8, 8 * MIB), binding,
                SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader").build(), 1);
        var source = new AcceptedSourceSnapshot(deployment, "tenant", "table-id", 1, ROOT, 4,
                "_pangrova/prepared/" + MEMBERSHIP + ".manifest", HexFormat.of().parseHex(MANIFEST),
                HexFormat.of().parseHex(SCHEMA), 256, "V2", MEMBERSHIP, 1, SCOPE);
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var manifest = exact(source.manifestRelativePath(), 256, MANIFEST);
        var data = new java.util.ArrayList<CatalogObjectMembership.ExactReceipt>();
        data.addAll(index);
        data.addAll(List.of(exact("data/a.lance", 569, "d".repeat(64)),
                exact("data/b.lance", 569, "e".repeat(64)), exact("data/c.lance", 569, "f".repeat(64)),
                exact("data/d.lance", 569, "a".repeat(64)), exact("data/e.lance", 569, "b".repeat(64))).subList(0, files));
        var seal = CatalogObjectMembership.verifyExact(scope, data.stream()
                .map(v -> new CatalogObjectMembership.Required(v.uri(), v.revision().sizeBytes())).iterator(),
                data.iterator());
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(source), manifest,
                data.size(), seal.digest(scope));
        return new Fixture(request, LanceCompactionAuthority.StageSource.complete(source, request, closure, data));
    }

    private static CatalogObjectMembership.ExactReceipt exact(String relative, long bytes, String digest) {
        return new CatalogObjectMembership.ExactReceipt(ROOT + "/" + relative,
                new ExactObjectRevision(StorageType.S3, SCOPE, "warehouse/table.lance/" + relative,
                        "version", bytes), digest);
    }
}
