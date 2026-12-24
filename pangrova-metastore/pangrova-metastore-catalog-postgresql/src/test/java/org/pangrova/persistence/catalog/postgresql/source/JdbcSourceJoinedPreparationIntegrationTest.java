package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.protocol.catalog.LanceBlobStageMemberCodec;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobExtentSuccessorWitness;
import org.pangrova.protocol.v2.LanceBlobExtentPriorNeed;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.persistence.catalog.postgresql.source.JdbcLanceBlobExtentSelectedMembersIntegrationTest.Fact;
import org.pangrova.persistence.catalog.postgresql.source.JdbcLanceBlobExtentSelectedMembersIntegrationTest.SparseOracle;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.catalog.OriginalArrowInputReceiptCodec;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
import org.pangrova.protocol.catalog.LanceBlobMemberProofVerifier.MemberProof;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.protocol.v2.PreparedSourceObject;
import org.pangrova.protocol.v2.PreparedSourceObjectPage;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WritePreparationOutcome;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Real catalog/journal/owner transaction regression. The bounded protocol response values are
 * ordinary isolated fixtures, not a qualified Native producer, physical write, or cloud ACK.
 */
class JdbcSourceJoinedPreparationIntegrationTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String TENANT = "tenant";
    private static final String PRINCIPAL = "fixture-operator";
    private static final String EXECUTION = "fixture-execution";
    private static final SourceCatalogDeployment DEPLOYMENT =
            new SourceCatalogDeployment("source-scope", "instance", 1);
    private static final SourceTableKey KEY = new SourceTableKey(TENANT, new SchemaTableName("db", "records"));
    private static final String SCHEMA = "ab".repeat(32);
    private static final byte[] SCHEMA_BYTES = HexFormat.of().parseHex(SCHEMA);

    @Test
    void exactJoinedResponseRegistersThroughOriginalOwnerAndCatalogTransaction() throws Exception {
        var fixture = fixture();
        var reservation = fixture.reservation();
        var authority = fixture.authority();
        var invocation = authority.issuePreparation(reservation, 0, "", "https://worker.invalid", SCHEMA_BYTES);
        var publication = publication(fixture);
        var page = page(reservation);
        var original = response(fixture, publication, page, invocation);
        byte[] response = original.toByteArray();

        assertThatThrownBy(() -> authority.registerJoinedObjects(reservation, publication, page, invocation, response))
                .hasMessageContaining("original joined producer acknowledgment");
        authority.acknowledgePreparation(reservation, invocation,
                ProtocolChecksums.sha256(response).getDigest().toByteArray());

        // A distinct valid canonical body is not the ACK already held by this invocation.
        var other = original.toBuilder().setObjectPage(original.getObjectPage().toBuilder().setIsLast(false)).build();
        var incomplete = new SourceObjectPage(page.index(), page.afterPath(), page.objects(), page.sha256(), false);
        assertThatThrownBy(() -> authority.registerJoinedObjects(reservation, publication, incomplete, invocation,
                other.toByteArray())).hasMessageContaining("original joined producer acknowledgment");
        assertThat(count(fixture.source(), "managed_source_objects")).isZero();
        authority.registerJoinedObjects(reservation, publication, page, invocation, response);
        authority.registerJoinedObjects(reservation, publication, page, invocation, response);
        assertThat(count(fixture.source(), "managed_source_objects")).isEqualTo(2);
        assertThat(count(fixture.source(), "managed_source_exact_closure_intents")).isZero();
        assertThat(authority.acceptedExactClosure(publication.candidate())).isEmpty();
        assertThat(fixture.authority().load(KEY).orElseThrow().version()).isZero();

        // The fixture uses the existing execution fence, not an independently owned ledger.
        try (var connection = fixture.source().getConnection(); var update = connection.createStatement()) {
            update.executeUpdate("UPDATE execution_anchor SET expires_at=clock_timestamp() "
                    + "WHERE execution_id='fixture-execution'");
        }
        assertThatThrownBy(() -> authority.registerJoinedObjects(reservation, publication, page, invocation, response))
                .isInstanceOf(RuntimeException.class);
        assertThat(count(fixture.source(), "managed_source_objects")).isEqualTo(2);
    }

    @Test
    void enrolledExactClosureCannotDispatchTheCurrentLegacyProducer() throws Exception {
        var fixture = fixture();
        var authority = fixture.authority();
        authority.enrollExactClosure(fixture.reservation());
        authority.enrollExactClosure(fixture.reservation());
        assertThat(count(fixture.source(), "managed_source_exact_closure_intents")).isOne();
        assertThatThrownBy(() -> authority.issuePreparation(fixture.reservation(), 0, "",
                "https://worker.invalid", SCHEMA_BYTES)).hasMessageContaining("qualified Native producer");
        assertThat(count(fixture.source(), "managed_source_prepare_invocations")).isZero();
        assertThat(count(fixture.source(), "managed_source_exact_closure_seals")).isZero();
        assertThat(authority.load(KEY).orElseThrow().version()).isZero();
    }

    @Test
    void originalManagedBlobStageUsesTheExistingOwnerAndCatalogTransaction() throws Exception {
        exerciseOriginalManagedBlob(false);
    }

    @Test
    void originalManagedBlobCandidateReopensAndPublishesWithItsExactJournal() throws Exception {
        exerciseOriginalManagedBlob(true);
    }

    @Test
    void originalInitialOssManagedBlobUsesSeparateAcceptedSealAndOriginalCas() throws Exception {
        var fixture = exerciseOriginalManagedBlob(true, true);
        assertThat(fixture.reservation().base().datasetUri()).startsWith("oss://");
        assertThat(fixture.reservation().exactRevisionScopeSha256()).hasSize(64);
    }

    @Test
    void originalOssBlobAppendInheritsOnlyAcceptedExactMembersAndPublishesSecondGeneration() throws Exception {
        exerciseOriginalOssAppend(false);
    }

    @Test
    void originalOssRetainedMediaKeepsItsRawReadHoldThroughIndependentCandidateAndCas() throws Exception {
        exerciseOriginalOssAppend(true);
    }

    @Test
    void historicalOriginalS3ClosureSurvivesSegmentMetadataMigration() throws Exception {
        verifyHistoricalSegmentUpgrade(org.pangrova.testing.testkit.postgres.SharedPostgres.isolatedDataSource());
    }

    static void verifyHistoricalSegmentUpgrade(DataSource source) throws Exception {
        var migrations = org.flywaydb.core.Flyway.configure().dataSource(source).locations("classpath:db/migration");
        migrations.target("426").load().migrate();
        var prior = exerciseOriginalManagedBlob(true, false, source);
        var accepted = prior.authority().snapshot(prior.authority().load(KEY).orElseThrow()).reference();
        var before = prior.authority().acceptedExactClosure(accepted).orElseThrow();
        var members = new java.util.ArrayList<CatalogObjectMembership.ExactReceipt>();
        prior.authority().visitAcceptedExactMembers(accepted, members::add);
        org.flywaydb.core.Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        assertThat(prior.authority().acceptedExactClosure(accepted)).contains(before);
        var reopened = new java.util.ArrayList<CatalogObjectMembership.ExactReceipt>();
        prior.authority().visitAcceptedExactMembers(accepted, reopened::add);
        assertThat(reopened).containsExactlyElementsOf(members);
        assertThat(prior.authority().verifiedBlobStage(prior.reservation()).segmentManifest()).isEmpty();
    }

    private static byte[] testSegmentEntry(long rows) {
        if (rows <= 0 || rows > 256) {
            throw new IllegalArgumentException("Test fixture uses one segment");
        }
        var hash = Sha256Digests.sha256();
        hash.update("pangrova.lance.managed-blob.segment.v2\0".getBytes(StandardCharsets.UTF_8));
        hash.update(ByteBuffer.allocate(16).putInt(0).putLong(0).putInt((int) rows).array());
        hash.update(new byte[(int) rows]);
        return ByteBuffer.allocate(44).putLong(0).putInt((int) rows).put(hash.digest()).array();
    }

    private static org.pangrova.protocol.v2.LanceBlobRowSegmentSeal testSegmentSeal(long rows) {
        var hash = Sha256Digests.sha256();
        hash.update("pangrova.lance.managed-blob.segment-root.v2\0".getBytes(StandardCharsets.UTF_8));
        hash.update(ByteBuffer.allocate(16).putInt(0).putLong(rows).putInt(1).array());
        hash.update(testSegmentEntry(rows));
        return org.pangrova.protocol.v2.LanceBlobRowSegmentSeal.newBuilder()
                .setFormatVersion(2).setSegmentCount(1).setRootSha256(ByteString.copyFrom(hash.digest())).build();
    }

    // Structural original PG fixture, not native payload observation: one
    // explicit null leaf in the same original bounded stable row domain.
    private static org.pangrova.protocol.v2.LanceBlobRowTreeSeal testTreeSeal(long rows) {
        if (rows <= 0 || rows > 256) {
            throw new IllegalArgumentException("Test fixture uses one tree leaf");
        }
        var leaf = Sha256Digests.sha256();
        leaf.update("pangrova.lance.managed-blob.segment.v3\0".getBytes(StandardCharsets.UTF_8));
        leaf.update(ByteBuffer.allocate(16).putInt(0).putLong(0).putInt((int) rows).array());
        leaf.update(new byte[(int) rows]);
        var root = Sha256Digests.sha256();
        root.update("pangrova.lance.managed-blob.tree-root.v3\0".getBytes(StandardCharsets.UTF_8));
        root.update(ByteBuffer.allocate(32).putInt(0).putLong(rows).putInt(1).putLong(0).putLong(rows).array());
        root.update(leaf.digest());
        return org.pangrova.protocol.v2.LanceBlobRowTreeSeal.newBuilder()
                .setFormatVersion(3).setPeakCount(1).setRootSha256(ByteString.copyFrom(root.digest())).build();
    }

    private static byte[] testSegmentManifest(long rows) {
        var domain = "pangrova.lance.managed-blob.segment-manifest.v2\0".getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(domain.length + 48 + 44).put(domain)
                .putInt(0).putLong(rows).putInt(1).put(testSegmentSeal(rows).getRootSha256().toByteArray())
                .put(testSegmentEntry(rows)).array();
    }

    private static void exerciseOriginalOssAppend(boolean heldMedia) throws Exception {
        exerciseOriginalOssAppend(heldMedia, MigratedPostgres.create());
    }

    static void exerciseOriginalOssAppend(boolean heldMedia, DataSource source) throws Exception {
        var prior = exerciseOriginalManagedBlob(true, true, source);
        var name = new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table());
        String execution = heldMedia ? "fixture-original-oss-held-append" : "fixture-original-oss-append";
        var owner = new JdbcExecutionAnchorStore(prior.source()).tryAcquire(execution, "coordinator", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var declaration = new WriteDeclarationSnapshot(name, SCHEMA, SCHEMA, false);
        var permissions = new java.util.ArrayList<DeferredAuthorizationScope.TablePermission>();
        permissions.add(new DeferredAuthorizationScope.TablePermission(name, Set.of(), Privilege.INSERT,
                AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty()));
        if (heldMedia) {
            permissions.add(new DeferredAuthorizationScope.TablePermission(name, Set.of("payload"),
                    Privilege.SELECT, AuthorizedReadMode.RAW_READ, DeferredAuthorizationScope.PolicySnapshot.empty()));
        }
        var authorization = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                permissions, Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var authority = new JdbcManagedSourceCatalog(prior.source(), DEPLOYMENT, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) { return List.of(); }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) { assertThat(expected).isEmpty(); }
                }, (connection, principal, scope) -> {
                    assertThat(principal).isEqualTo(PRINCIPAL);
                    assertThat(scope.definitionSnapshot().orElseThrow().declaration()).isEqualTo(declaration);
                    return Set.of("fixture-writer");
                });
        var scope = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(execution, TENANT, name);
        var parent = authority.loadOriginalOssBlobAppendDefinition(scope).orElseThrow();
        assertThat(parent.reference().version()).isOne();
        var inherited = new java.util.ArrayList<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>();
        authority.visitAcceptedExactMembers(parent.reference(), inherited::add);
        assertThat(inherited).hasSize(2);
        var pin = org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia(execution);
        var identity = org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(parent.reference());
        var window = org.pangrova.connector.api.index.SnapshotPinOwner.forBlobRead(execution);
        var field = authority.pinOriginalOssBlobWindow(scope, identity);
        assertThat(field.id()).isZero();
        assertThat(field.rows()).isEqualTo(parent.table().rows());
        assertThat(authority.validateOriginalOssBlobMedia(scope, identity, window).reference().membershipId())
                .isEqualTo(parent.reference().membershipId());
        assertThatThrownBy(() -> authority.validateOriginalOssBlobMedia(scope, identity, pin))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("no active pin");
        var foreign = org.pangrova.connector.api.index.SnapshotPinOwner.forBlobRead("other");
        assertThatThrownBy(() -> authority.validateOriginalOssBlobMedia(scope, identity, foreign))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("current query owner");
        authority.unpinRetainedSnapshot(KEY, identity, window);
        assertThatThrownBy(() -> authority.validateOriginalOssBlobMedia(scope, identity, window))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("no active pin");
        var media = heldMedia ? Optional.of(heldOriginalOssMedia(authority, parent.reference(), prior.catalog(),
                execution, pin, inherited)) : Optional.<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput>empty();
        var input = originalFixture(prior.source(), owner, prior.catalog(), parent.table().datasetUri(), execution,
                Optional.of(parent.reference()), media);
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                execution, TENANT, DEPLOYMENT.catalog(), KEY.table().toString(), "INSERT", 1, input.allocation(),
                PRINCIPAL, authorization, null), input.fragments());
        var entry = new WriteCommitEntry(execution, DEPLOYMENT.catalog(), KEY.table().toString(),
                WriteCommitState.PENDING, System.currentTimeMillis(), input.fragments(), "INSERT", fingerprint,
                TENANT, PRINCIPAL, authorization, 1, input.allocation(), fingerprint, owner.ownerId(),
                owner.ownerIncarnation(), owner.fencingToken(), null, null, null);
        var journal = new JdbcWriteCommitJournal(prior.source());
        journal.recordIntent(entry);
        var reservation = authority.reserve(parent.table(), input.fragments(), entry.commitContext());
        var fixture = new Fixture(prior.source(), authority, reservation, prior.catalog(), owner);
        var grant = new LanceBlobStageEvidence.Expected(UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f002"),
                100L, 65536, 65536);
        var original = authority.originalBlobInputRequest(reservation, grant);
        var base = original.appendParent().orElseThrow();
        assertThat(base.snapshot().membershipId()).isEqualTo(parent.reference().membershipId());
        assertThat(base.members()).containsExactlyElementsOf(inherited);
        assertThat(base.wire().getFieldSegmentSeal()).isEqualTo(testSegmentSeal(base.rows()));
        assertThat(base.wire().getFieldTreeSeal()).isEqualTo(testTreeSeal(base.rows()));
        assertThat(base.wire().hasSegmentManifest()).isTrue();
        assertThat(base.wire().getFieldRowsSha256()).isEqualTo(ByteString.copyFrom(SCHEMA_BYTES));

        assertThat(original.wireRequest().getRows()).isEqualTo(heldMedia ? 1 : 2);
        if (heldMedia) {
            assertThat(original.wireRequest().getAllocation().getRetainedMedia()).isEqualTo(media.orElseThrow());
            authority.validateOriginalOssBlobMedia(scope, identity, pin);
        }
        var issued = historicalStage(fixture, grant, original.sha256());
        var evidence = authority.observeBlobStage(reservation, issued.invocation(),
                stageInventory(reservation, grant.transaction(), heldMedia ? 1 : 2));
        for (int ordinal = 0; ordinal < evidence.inventory().getMembersCount(); ordinal++) {
            authority.startBlobMember(reservation, ordinal);
            var revision = evidence.target(ordinal).acknowledged("fixture-append-original-" + ordinal);
            authority.acknowledgeBlobMember(reservation, ordinal, revision);
            authority.confirmBlobMember(reservation, ordinal, revision, HexFormat.of().formatHex(
                    evidence.inventory().getMembers(ordinal).getSha256().toByteArray()));
        }
        var receipts = authority.verifiedBlobStage(reservation);
        var retirement = org.pangrova.protocol.v2.LanceBlobStageControlResult.newBuilder()
                .setInvocationId(issued.invocation().invocationId())
                .setRequestSha256(ByteString.copyFrom(issued.invocation().requestSha256()))
                .setState(org.pangrova.protocol.v2.LanceBlobStageControlResult.State.RETIRED).build().toByteArray();
        authority.retireBlobStage(reservation, issued.invocation(), retirement);
        observeRetiredCandidate(fixture, evidence, issued, receipts, retirement, Optional.of(base), media);
        var prepared = authority.prepareBlobPublication(reservation);
        assertThat(prepared.rows()).isEqualTo(heldMedia ? 3 : 4);
        assertThat(fixtureHeadNumber(fixture, "visible_version")).isOne();
        assertThat(authority.acceptedExactClosure(prepared.candidate())).isEmpty();
        var next = new org.pangrova.connector.api.metadata.SourceTableState(parent.table().key(),
                parent.table().tableId(), parent.table().datasetUri(), parent.table().generation(),
                parent.table().revision() + 1, 2, prepared.rows(), parent.table().schemaSha256(), parent.table().payload());
        var accepted = authority.accept(reservation, prepared, next);
        var replay = authority.accept(reservation, prepared, next);
        assertThat(org.pangrova.protocol.source.SourceSnapshotCodec.encode(replay.reference(), prior.catalog()))
                .isEqualTo(org.pangrova.protocol.source.SourceSnapshotCodec.encode(accepted.reference(), prior.catalog()));
        assertThat(fixtureHeadNumber(fixture, "visible_version")).isEqualTo(2);
        assertThat(fixtureHeadNumber(fixture, "row_count")).isEqualTo(heldMedia ? 3 : 4);
        assertThat(journal.getEntry(execution).orElseThrow().state()).isEqualTo(WriteCommitState.COMMITTED);
        var history = new java.util.ArrayList<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>();
        authority.visitAcceptedExactMembers(parent.reference(), history::add);
        assertThat(history).containsExactlyElementsOf(inherited);
        var complete = new java.util.ArrayList<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>();
        authority.visitAcceptedExactMembers(accepted.reference(), complete::add);
        assertThat(complete).hasSize(4).containsAll(inherited).containsAll(receipts.dataAndMedia());
        assertThat(authority.acceptedExactClosure(accepted.reference()).orElseThrow().dataObjects()).isEqualTo(4);
        if (heldMedia) assertReleasedOriginalMediaPin(prior.source(), pin);
        verifyHistoricalBlobRead(source, name, parent, accepted);
    }

    @Test
    void originalS3ExtentConversionCommitsThroughOriginalWriteJournal() throws Exception {
        exerciseExtentSuccessor(MigratedPostgres.create(), false);
    }

    @Test
    void originalOssExtentConversionCommitsThroughOriginalWriteJournal() throws Exception {
        exerciseExtentSuccessor(MigratedPostgres.create(), true);
    }

    @Test
    void originalS3ExtentCreationCommitsThroughOriginalWriteJournal() throws Exception {
        exerciseExtentCreation(MigratedPostgres.create(), false);
    }

    @Test
    void originalOssExtentCreationCommitsThroughOriginalWriteJournal() throws Exception {
        exerciseExtentCreation(MigratedPostgres.create(), true);
    }

    @Test
    void originalExtentCreationMigratesFromPreGenesisAuthority() throws Exception {
        exerciseExtentCreationUpgrade(org.pangrova.testing.testkit.postgres.SharedPostgres.isolatedDataSource(),
                false, new String[]{"classpath:db/migration"});
    }

    @Test
    void originalExtentCreationLateAckRemainsBoundAfterAbort() throws Exception {
        exerciseExtentCreationAbort(MigratedPostgres.create(), false);
    }

    @Test
    void originalOssExtentCreationMigratesFromPreGenesisAuthority() throws Exception {
        exerciseExtentCreationUpgrade(org.pangrova.testing.testkit.postgres.SharedPostgres.isolatedDataSource(),
                true, new String[]{"classpath:db/migration"});
    }

    @Test
    void originalOssExtentCreationLateAckRemainsBoundAfterAbort() throws Exception {
        exerciseExtentCreationAbort(MigratedPostgres.create(), true);
    }

    static void exerciseExtentCreationUpgrade(DataSource source, boolean oss, String[] migrations) throws Exception {
        org.flywaydb.core.Flyway.configure().dataSource(source).locations(migrations).target("432").load().migrate();
        var fixture = fixture(true, oss, source);
        var reservation = fixture.reservation();
        var grant = new LanceBlobStageEvidence.Expected(UUID.randomUUID(), 100L, 65536, 2097152);
        assertThatThrownBy(() -> fixture.authority().enrollOriginalExtentCreation(reservation, grant))
                .hasRootCauseInstanceOf(java.sql.SQLException.class);
        assertThat(fixture.authority().originalClosureEnrollment(reservation)).isZero();
        org.flywaydb.core.Flyway.configure().dataSource(source).locations(migrations).load().migrate();
        var journal = new JdbcWriteCommitJournal(source);
        var entry = journal.getEntry(EXECUTION).orElseThrow();
        var created = completeOriginalExtent(source, fixture.authority(), reservation, fixture.catalog(),
                fixture.owner(), null, entry.fragments(), entry, journal);
        assertThat(created.reference().version()).isOne();
        var successor = exerciseOriginalAppend(source, created, true, true);
        assertThat(successor.reference().version()).isEqualTo(2);
        exerciseUnissuedOriginalAppend(source, successor, true);
    }

    static void exerciseExtentCreationAbort(DataSource source, boolean oss) throws Exception {
        var fixture = fixture(true, oss, source);
        var authority = fixture.authority();
        var reservation = fixture.reservation();
        var grant = new LanceBlobStageEvidence.Expected(UUID.randomUUID(), 100L, 65536, 2097152);
        authority.enrollOriginalExtentCreation(reservation, grant);
        var original = authority.originalExtentBlobInputRequest(reservation, grant);
        var issued = authority.issueExtentBlobStage(reservation, grant, "https://producer.invalid",
                original.request().sha256());
        var initial = extentInitial(reservation, grant, original.origin());
        authority.observeExtentBlobInitial(reservation, issued.invocation(), initial.toByteArray());
        authority.startBlobMember(reservation, 0);
        authority.abort(reservation);
        assertThat(new JdbcWriteCommitJournal(source).getEntry(EXECUTION).orElseThrow().state())
                .isEqualTo(WriteCommitState.ABORTED);
        // The already-issued acknowledgement remains bound to its original
        // immutable slot even after the head's original CAS no longer holds.
        try (var c = source.getConnection(); var statement = c.createStatement()) {
            assertThat(statement.executeUpdate("UPDATE managed_source_heads SET revision=revision+1"))
                    .isEqualTo(1);
        }
        try (var c = source.getConnection(); var query = c.prepareStatement("""
                SELECT (managed_lance_blob_extent_parent_metrics(p)).*
                FROM managed_source_publications p WHERE fingerprint=?
                """)) {
            query.setString(1, reservation.fingerprint());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong("row_count")).isZero();
                assertThat(row.getLong("data_count")).isZero();
                assertThat(row.getLong("data_bytes")).isZero();
            }
        }
        try (var c = source.getConnection(); var query = c.prepareStatement("""
                SELECT require_managed_lance_blob_extent_live_base(p)
                FROM managed_source_publications p WHERE fingerprint=?
                """)) {
            query.setString(1, reservation.fingerprint());
            assertThatThrownBy(query::executeQuery).isInstanceOf(java.sql.SQLException.class)
                    .hasMessageContaining("original empty unpublished source head CAS");
        }
        var member = initial.getMembers(0);
        var version = LanceBlobStageMemberCodec.target(reservation.base().datasetUri(),
                reservation.exactRevisionScopeSha256(), member).acknowledged("fixture-late-genesis-ack");
        authority.acknowledgeBlobMember(reservation, 0, version);
        assertThat(authority.confirmBlobMember(reservation, 0, version,
                HexFormat.of().formatHex(member.getSha256().toByteArray())).receipt().revision()).isEqualTo(version);
        assertThatThrownBy(() -> authority.startBlobMember(reservation, 1)).isInstanceOf(IllegalStateException.class);
        try (var c = source.getConnection(); var query = c.prepareStatement("""
                SELECT managed_lance_blob_extent_rows(0,1), managed_lance_blob_extent_rows(0,4096),
                    managed_lance_blob_extent_rows(0,4097), managed_lance_blob_extent_rows(0,0),
                    managed_lance_blob_aborted_extent_pack_proof(?)
                """)) {
            query.setString(1, reservation.fingerprint());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBoolean(1)).isTrue();
                assertThat(row.getBoolean(2)).isTrue();
                assertThat(row.getBoolean(3)).isFalse();
                assertThat(row.getBoolean(4)).isFalse();
                assertThat(row.getBoolean(5)).isFalse();
            }
        }
        assertThat(authority.reserveCleanup(reservation)).isEmpty();
    }

    /** Real original reservation and journal; provider and Native responses are synthetic. */
    static SourceSnapshot exerciseExtentCreation(DataSource source, boolean oss) throws Exception {
        var fixture = fixture(true, oss, source);
        var journal = new JdbcWriteCommitJournal(source);
        var entry = journal.getEntry(EXECUTION).orElseThrow();
        var created = completeOriginalExtent(source, fixture.authority(), fixture.reservation(), fixture.catalog(),
                fixture.owner(), null, entry.fragments(), entry, journal);
        assertThat(created.reference().version()).isOne();
        assertThat(created.table().rows()).isEqualTo(2);
        var successor = exerciseOriginalAppend(source, created, true, true);
        assertThat(successor.reference().version()).isEqualTo(2);
        assertThat(successor.table().rows()).isEqualTo(4);
        exerciseUnissuedOriginalAppend(source, successor, true);
        return successor;
    }

    @Test
    void originalExtentRetainedMediaPublishesThroughTheHeldSourceAndOriginalJournal() throws Exception {
        exerciseExtentRetainedMedia(MigratedPostgres.create(), false, false, false);
    }

    @Test
    void originalOssExtentRetainedMediaUsesItsCurrentHeldParent() throws Exception {
        exerciseExtentRetainedMedia(MigratedPostgres.create(), true, false, false);
    }

    @Test
    void originalS3ExtentRetainedMediaExternalReferenceKeepsOriginalReceipt() throws Exception {
        exerciseExtentRetainedMedia(MigratedPostgres.create(), false, true, false);
    }

    @Test
    void originalS3ExtentRetainedInlineUsesExactDataCarrier() throws Exception {
        exerciseExtentRetainedMedia(MigratedPostgres.create(), false, false, true);
    }

    @Test
    void originalOssExtentRetainedInlineUsesExactDataCarrier() throws Exception {
        exerciseExtentRetainedMedia(MigratedPostgres.create(), true, false, true);
    }

    @Test
    void originalOssExtentExternalReferenceCannotIssueAnInput() throws Exception {
        exerciseExtentRetainedMedia(MigratedPostgres.create(), true, true, false);
    }

    /** Actual PG custody, original elected journal and acceptance. Native/provider bytes remain synthetic. */
    static void exerciseExtentRetainedMedia(DataSource source, boolean oss, boolean external, boolean inline)
            throws Exception {
        var parent = exerciseExtentConversion(source, oss);
        var execution = "fixture-extent-retained-media";
        var owner = new JdbcExecutionAnchorStore(source).tryAcquire(execution, "coordinator", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(DEPLOYMENT.catalog())
                .setConnectorProvider("lance").setCatalogIncarnationId(DEPLOYMENT.incarnation())
                .setCatalogRevision(DEPLOYMENT.revision())
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var name = new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table());
        var declaration = new WriteDeclarationSnapshot(name, SCHEMA, SCHEMA, false);
        var authorization = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(List.of(
                new DeferredAuthorizationScope.TablePermission(name, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty()),
                new DeferredAuthorizationScope.TablePermission(name, Set.of("payload"), Privilege.SELECT,
                        AuthorizedReadMode.RAW_READ, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var authority = new JdbcManagedSourceCatalog(source, DEPLOYMENT, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection c, String principal,
                            Set<String> names) { return List.of(); }
                    @Override public void requireCurrent(Connection c, String principal, List<ModelSnapshot> expected) {
                        assertThat(expected).isEmpty();
                    }
                }, (connection, principal, deferred) -> {
                    assertThat(principal).isEqualTo(PRINCIPAL);
                    assertThat(deferred.definitionSnapshot().orElseThrow().declaration()).isEqualTo(declaration);
                    return Set.of("fixture-writer");
                });
        var scope = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(execution, TENANT, name);
        var media = heldExtentMedia(source, authority, scope, parent, catalog, external, inline);
        if (oss && external) {
            long publications = count(source, "managed_source_publications");
            assertThatThrownBy(() -> originalFixture(source, owner, catalog, parent.table().datasetUri(), execution,
                    Optional.of(parent.reference()), Optional.of(media), true, 1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(count(source, "managed_source_publications")).isEqualTo(publications);
            authority.unpinRetainedSnapshot(KEY, SourceRetentionIdentity.from(parent.reference()),
                    SnapshotPinOwner.forOriginalRetainedMedia(execution));
            return;
        }
        var input = originalFixture(source, owner, catalog, parent.table().datasetUri(), execution,
                Optional.of(parent.reference()), Optional.of(media), true, 1);
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                execution, TENANT, DEPLOYMENT.catalog(), KEY.table().toString(), "INSERT",
                parent.reference().version(), input.allocation(), PRINCIPAL, authorization, null), input.fragments());
        var entry = new WriteCommitEntry(execution, DEPLOYMENT.catalog(), KEY.table().toString(),
                WriteCommitState.PENDING, System.currentTimeMillis(), input.fragments(), "INSERT", fingerprint,
                TENANT, PRINCIPAL, authorization, parent.reference().version(), input.allocation(), fingerprint,
                owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), null, null, null);
        var journal = new JdbcWriteCommitJournal(source);
        journal.recordIntent(entry);
        var reservation = authority.reserve(parent.table(), input.fragments(), entry.commitContext());
        var accepted = completeOriginalExtent(source, authority, reservation, catalog, owner, parent, input.fragments(),
                entry, journal, 1);
        assertThat(accepted.table().rows()).isEqualTo(parent.table().rows() + 1);
        // Original joined producer and observer have committed exactly one new version. The old hold
        // must be released by the existing acceptance transaction, not early by media planning.
        try (var c = source.getConnection(); var query = c.prepareStatement("""
                SELECT released_at IS NOT NULL FROM managed_source_retained_snapshot_pins
                WHERE fingerprint=? AND owner_namespace=? AND owner_attempt=?
                """)) {
            var pin = SnapshotPinOwner.forOriginalRetainedMedia(execution);
            query.setString(1, parent.reference().membershipId());
            query.setString(2, pin.indexId());
            query.setString(3, pin.attemptId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getBoolean(1)).isTrue();
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput heldExtentMedia(DataSource source,
            JdbcManagedSourceCatalog authority,
            org.pangrova.connector.api.metadata.OriginalInputDefinitionScope scope, SourceSnapshot parent,
            CatalogExecutionBinding catalog, boolean external, boolean inline) throws Exception {
        var identity = SourceRetentionIdentity.from(parent.reference());
        var held = authority.pinOriginalExtentMedia(scope, identity);
        var root = held.closure().extentPack().root();
        var facts = fixturePriorFacts(source, parent.reference());
        var oracle = new SparseOracle(root.getSourceScopeSha256().toByteArray(), facts);
        var carrier = facts.stream().filter(fact -> fact.role() == 3).findFirst().orElseThrow();
        var payload = inline ? carrier : facts.stream().filter(fact -> fact.role() == 4).findFirst().orElseThrow();
        var selected = authority.selectOriginalExtentMedia(scope, identity, List.of(MemberProof.fromWire(oracle.proof(carrier))));
        var selection = org.pangrova.protocol.catalog.NativeLanceBlobCodec.bindExtent(held, catalog,
                0, 0, 0L, "payload", selected, 65536, 65536, 65536,
                extentDigest("synthetic fixture role qualification"));
        var payloadProof = oracle.proof(payload);
        assertThat(authority.selectOriginalExtentMedia(scope, identity, List.of(MemberProof.fromWire(payloadProof))).receipts())
                .containsExactly(payload.wire());
        var payloadBytes = payload.wire().getRevision().getSizeBytes();
        var plan = org.pangrova.protocol.v2.LanceBlobPlanResult.newBuilder().setSdkJoined(true)
                .setFieldName("payload").setSelectionSha256(ProtocolChecksums.sha256(selection.toByteArray()))
                .setBlobDescriptor(org.pangrova.protocol.v2.LanceBlobDescriptor.newBuilder()
                        .setPlacement(inline ? org.pangrova.protocol.v2.LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE
                                : org.pangrova.protocol.v2.LanceBlobPlacement.LANCE_BLOB_PLACEMENT_MANAGED)
                        .setRelativePath(payload.wire().getRelativePath()).setLength(payloadBytes)).build();
        var input = org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput.newBuilder()
                .setSelection(selection).setOriginalPlan(plan).setPayload(payload.wire())
                .setDestinationColumn("payload")
                .setExecutionId(scope.executionId())
                .setSourceHoldId(SnapshotPinOwner.forOriginalRetainedMedia(scope.executionId()).id())
                .setRangeLength(payloadBytes).setRangeSha256(payload.wire().getContentSha256())
                .setExternalReference(external);
        if (!inline) {
            input.setPayloadMemberProof(payloadProof);
        }
        return input.build();
    }

    @Test
    void originalExtentRetainedFileFailsBeforeStageWithoutSeparateTaskReadRoot() throws Exception {
        exerciseExtentFileRejection(MigratedPostgres.create(), true);
    }

    @Test
    void originalExtentRetainedFileFailsBeforeStageWithoutItsExactRawReadColumn() throws Exception {
        exerciseExtentFileRejection(MigratedPostgres.create(), false);
    }

    /** Actual original typed destination, elected Worker and pending journal; no fabricated source custody. */
    static void exerciseExtentFileRejection(DataSource source, boolean authorized) throws Exception {
        var created = fixture(true, false, source);
        var journal = new JdbcWriteCommitJournal(source);
        var genesis = journal.getEntry(EXECUTION).orElseThrow();
        var destination = completeOriginalExtent(source, created.authority(), created.reservation(), created.catalog(),
                created.owner(), null, genesis.fragments(), genesis, journal);
        var execution = "fixture-original-extent-file-rejected";
        var owner = new JdbcExecutionAnchorStore(source).tryAcquire(execution, "coordinator", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var file = unheldFile(destination, owner, created.catalog());
        var name = new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table());
        var declaration = new WriteDeclarationSnapshot(name, SCHEMA, SCHEMA, false);
        var authorization = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(List.of(
                new DeferredAuthorizationScope.TablePermission(name, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty()),
                new DeferredAuthorizationScope.TablePermission(file.source(),
                        Set.of(authorized ? file.column() : "different"), Privilege.SELECT,
                        AuthorizedReadMode.RAW_READ, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var authority = new JdbcManagedSourceCatalog(source, DEPLOYMENT, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) { return List.of(); }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) { assertThat(expected).isEmpty(); }
                }, (connection, principal, scope) -> {
                    assertThat(principal).isEqualTo(PRINCIPAL);
                    assertThat(scope.definitionSnapshot().orElseThrow().declaration()).isEqualTo(declaration);
                    return Set.of("fixture-writer");
                });
        var input = originalFixture(source, owner, created.catalog(), destination.table().datasetUri(), execution,
                Optional.of(destination.reference()), Optional.empty(), Optional.of(file), true, 1);
        var fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                execution, TENANT, DEPLOYMENT.catalog(), KEY.table().toString(), "INSERT", 1, input.allocation(),
                PRINCIPAL, authorization, null), input.fragments());
        var entry = new WriteCommitEntry(execution, DEPLOYMENT.catalog(), KEY.table().toString(),
                WriteCommitState.PENDING, System.currentTimeMillis(), input.fragments(), "INSERT", fingerprint,
                TENANT, PRINCIPAL, authorization, 1, input.allocation(), fingerprint, owner.ownerId(),
                owner.ownerIncarnation(), owner.fencingToken(), null, null, null);
        journal.recordIntent(entry);
        var reservation = authority.reserve(destination.table(), input.fragments(), entry.commitContext());
        var grant = new LanceBlobStageEvidence.Expected(UUID.randomUUID(), 1234L, 65536, 2097152);
        assertThatThrownBy(() -> authority.enrollOriginalExtentConversion(reservation, grant))
                .isInstanceOf(authorized ? IllegalStateException.class : SecurityException.class)
                .hasMessageContaining(authorized ? "missing its original held task root" : "original deferred SELECT");
        assertThat(authority.originalClosureEnrollment(reservation)).isZero();
        assertThat(authority.reopenExtentBlobStage(reservation)).isEmpty();
        assertThat(journal.getEntry(execution).orElseThrow().state()).isEqualTo(WriteCommitState.PENDING);
        authority.abort(reservation);
        assertThat(journal.getEntry(execution).orElseThrow().state()).isEqualTo(WriteCommitState.ABORTED);
    }

    /** Structurally valid FILE metadata fixture, deliberately absent from PG source/copy roots. */
    private static org.pangrova.protocol.catalog.OriginalRetainedFile unheldFile(SourceSnapshot destination,
            ExecutionAnchor owner, CatalogExecutionBinding catalog) {
        var parent = destination.reference();
        String fingerprint = Sha256Digests.sha256Hex("unheld file snapshot");
        var source = new AcceptedSourceSnapshot(DEPLOYMENT, TENANT, "unheld-file-source", 1,
                "s3://bucket/warehouse/unheld-source.lance", 1,
                "_pangrova/prepared/" + fingerprint + ".manifest", parent.manifestSha256(), parent.schemaSha256(),
                parent.manifestSize(), "V2", fingerprint, DEPLOYMENT.revision(), parent.exactRevisionScopeSha256());
        var key = new SourceTableKey(TENANT, new SchemaTableName(KEY.table().schema(), "unheld_file_source"));
        var publication = UUID.randomUUID();
        var sha = Sha256Digests.sha256Hex("fixture absent file bytes");
        var uri = "pangrova-blob://exact/" + Sha256Digests.sha256Hex(TENANT) + "/" + publication + "/"
                + UUID.randomUUID() + "/" + Sha256Digests.sha256Hex("fixture absent source") + "/" + sha;
        var row = new org.pangrova.protocol.catalog.StageFileSnapshotAuthority.Selection(key, source, owner,
                "attachment", publication, Sha256Digests.sha256Hex(uri), sha, 24, "application/octet-stream");
        var revision = new ExactObjectRevision(StorageType.S3, parent.exactRevisionScopeSha256(),
                "fixture/unheld-file", "immutable", 24);
        return new org.pangrova.protocol.catalog.StageFileSnapshotAuthority.Publication(key, source, owner,
                row.field(), publication, catalog, "payload").freeze(row, revision, uri);
    }

    /** Real original elected task and catalog transaction; native/provider responses are synthetic protocol fixtures. */
    static SourceSnapshot exerciseExtentConversion(DataSource source, boolean oss) throws Exception {
        return exerciseExtentConversion(source, oss, 2);
    }

    private static SourceSnapshot exerciseExtentConversion(DataSource source, boolean oss, int previousRows)
            throws Exception {
        var previous = exerciseOriginalManagedBlob(true, oss, source, previousRows);
        var name = new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table());
        String execution = "fixture-original-extent-append";
        var owner = new JdbcExecutionAnchorStore(source).tryAcquire(execution, "coordinator", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var declaration = new WriteDeclarationSnapshot(name, SCHEMA, SCHEMA, false);
        var authorization = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(new DeferredAuthorizationScope.TablePermission(name, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var authority = new JdbcManagedSourceCatalog(source, DEPLOYMENT, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) { return List.of(); }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) { assertThat(expected).isEmpty(); }
                }, (connection, principal, scope) -> {
                    assertThat(principal).isEqualTo(PRINCIPAL);
                    assertThat(scope.definitionSnapshot().orElseThrow().declaration()).isEqualTo(declaration);
                    return Set.of("fixture-writer");
                });
        var scope = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(execution, TENANT, name);
        var parent = oss ? authority.loadOriginalOssBlobAppendDefinition(scope).orElseThrow()
                : authority.snapshot(authority.load(KEY).orElseThrow());
        assertThat(parent.reference().version()).isOne();
        assertThat(parent.table().rows()).isEqualTo(previousRows);
        exerciseUnissuedOriginalAppend(source, parent, false);
        var input = originalFixture(source, owner, previous.catalog(), parent.table().datasetUri(), execution,
                Optional.of(parent.reference()), Optional.empty());
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                execution, TENANT, DEPLOYMENT.catalog(), KEY.table().toString(), "INSERT", 1, input.allocation(),
                PRINCIPAL, authorization, null), input.fragments());
        var entry = new WriteCommitEntry(execution, DEPLOYMENT.catalog(), KEY.table().toString(),
                WriteCommitState.PENDING, System.currentTimeMillis(), input.fragments(), "INSERT", fingerprint,
                TENANT, PRINCIPAL, authorization, 1, input.allocation(), fingerprint, owner.ownerId(),
                owner.ownerIncarnation(), owner.fencingToken(), null, null, null);
        var journal = new JdbcWriteCommitJournal(source);
        journal.recordIntent(entry);
        var reservation = authority.reserve(parent.table(), input.fragments(), entry.commitContext());
        return completeOriginalExtent(source, authority, reservation, previous.catalog(), owner, parent, input.fragments(),
                entry, journal);
    }

    private static SourceSnapshot completeOriginalExtent(DataSource source, JdbcManagedSourceCatalog authority,
            SourcePublicationReservation reservation, CatalogExecutionBinding catalog, ExecutionAnchor owner,
            SourceSnapshot parent, List<byte[]> fragments, WriteCommitEntry entry, JdbcWriteCommitJournal journal)
            throws Exception {
        return completeOriginalExtent(source, authority, reservation, catalog, owner, parent, fragments,
                entry, journal, 2);
    }

    private static SourceSnapshot completeOriginalExtent(DataSource source, JdbcManagedSourceCatalog authority,
            SourcePublicationReservation reservation, CatalogExecutionBinding catalog, ExecutionAnchor owner,
            SourceSnapshot parent, List<byte[]> fragments, WriteCommitEntry entry, JdbcWriteCommitJournal journal, int deltaRows)
            throws Exception {
        var fixture = new Fixture(source, authority, reservation, catalog, owner);
        long version = reservation.base().version();
        long nextRows = Math.addExact(reservation.base().rows(), deltaRows);
        String execution = reservation.executionId();
        var grant = new LanceBlobStageEvidence.Expected(UUID.fromString(version == 1
                ? "10203040-5060-8080-90a0-b0c0d0e0f002" : "10203040-5060-8080-90a0-b0c0d0e0f004"),
                100L + version, 65536, 2097152);
        assertThat(authority.originalClosureEnrollment(reservation)).isZero();
        if (version > 1) {
            assertThatThrownBy(() -> authority.originalExtentAppendParent(reservation, grant))
                    .isInstanceOf(IllegalStateException.class);
        }
        if (version == 0) {
            assertThatThrownBy(() -> authority.enrollOriginalExtentConversion(reservation, grant))
                    .isInstanceOf(IllegalArgumentException.class);
            var unissued = authority.originalExtentBlobInputRequest(reservation, grant);
            assertThatThrownBy(() -> authority.issueExtentBlobStage(reservation, grant, "https://producer.invalid",
                    unissued.request().sha256())).isInstanceOf(IllegalStateException.class);
            authority.enrollOriginalExtentCreation(reservation, grant);
            authority.enrollOriginalExtentCreation(reservation, grant);
        } else {
            authority.enrollOriginalExtentConversion(reservation, grant);
        }
        assertThat(authority.originalClosureEnrollment(reservation)).isEqualTo(2);
        var original = authority.originalExtentBlobInputRequest(reservation, grant);
        assertThat(original.request().rows()).isEqualTo(deltaRows);
        assertThat(original.request().wireRequest().getClosureProfileValue()).isEqualTo(2);
        var prior = original.origin();
        if (version == 0) {
            assertThat(prior).isInstanceOf(LanceBlobExtentStageSeal.Genesis.class);
            assertThat(original.request().wireRequest().hasCreateReservation()).isTrue();
            assertThat(original.request().wireRequest().hasAppendBase()).isFalse();
        }
        boolean typedParent = original.request().wireRequest().hasAppendBase()
                && original.request().wireRequest().getAppendBase().getClosureProfileValue() == 2;
        LanceBlobExtentSuccessorWitness witness = null;
        if (typedParent) {
            witness = verifyOriginalExtentAppendWitness(source, authority, reservation, grant, catalog);
            var wire = original.request().wireRequest().getAppendBase();
            assertThat(wire.getClosureProfileValue()).isEqualTo(2);
            assertThat(wire.getLegacyOriginsCount()).isZero();
            assertThat(wire.getReceipts().getObjectsCount()).isZero();
            assertThat(wire.getExtentRoot().getPackSha256()).isEqualTo(prior.packSha256());
        }
        var issued = authority.issueExtentBlobStage(reservation, grant, "https://producer.invalid",
                original.request().sha256());
        assertThat(issued.firstDispatch()).isTrue();
        assertThat(authority.issueExtentBlobStage(reservation, grant, "https://producer.invalid",
                original.request().sha256()).firstDispatch()).isFalse();
        if (typedParent) {
            assertThat(authority.originalExtentAppendParent(reservation, grant).closure().extentPack().root())
                    .isEqualTo(original.request().wireRequest().getAppendBase().getExtentRoot());
            var wrongGrant = new LanceBlobStageEvidence.Expected(UUID.randomUUID(), grant.timestampNanos(),
                    grant.stageBytes(), grant.metadataBytes());
            assertThatThrownBy(() -> authority.originalExtentAppendParent(reservation, wrongGrant))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var control = LanceBlobStageControlRequest.newBuilder().setClosureProfileValue(2)
                .setCatalog(catalog).setSecurity(SecurityContext.newBuilder()
                        .setTenantId(TENANT).setPrincipal(PRINCIPAL))
                .setExecutionId(execution).setControlEpoch(1).setDeadlineEpochMs(System.currentTimeMillis() + 60000)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                .setInvocationId(issued.invocation().invocationId())
                .setRequestSha256(ByteString.copyFrom(issued.invocation().requestSha256()))
                .setDatasetUri(reservation.base().datasetUri())
                .setExactRevisionScopeSha256(ByteString.fromHex(reservation.exactRevisionScopeSha256()))
                .setPublicationIntentSha256(ByteString.fromHex(reservation.fingerprint())).build();
        var prepareControl = control.toBuilder().setInput(original.request().wireRequest());
        if (witness != null) prepareControl.setExtentSuccessorWitness(witness);
        org.pangrova.protocol.catalog.LanceBlobStageControlCodec.requireRequest(
                org.pangrova.protocol.v2.RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                prepareControl.build());
        var initial = extentInitial(reservation, grant, prior, deltaRows);
        var allocation = original.request().wireRequest().getAllocation();
        if (allocation.hasRetainedMedia() && allocation.getRetainedMedia().getExternalReference()) {
            var extra = initial.toBuilder().addMembers(0,
                    extentMember(Member.Role.MEDIA, "_blobs/copied-" + reservation.fingerprint(), 13))
                    .setTotalBytes(initial.getTotalBytes() + 13);
            extra.setInventorySha256(extentInventoryDigest(extra.getMembersList(), false));
            assertThatThrownBy(() -> authority.observeExtentBlobInitial(reservation, issued.invocation(),
                    extra.build().toByteArray())).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("must not issue a newly copied member");
            assertThat(authority.reopenExtentBlobInventory(reservation)).isEmpty();
        }
        var proof = authority.observeExtentBlobInitial(reservation, issued.invocation(), initial.toByteArray());
        var receipts = new java.util.ArrayList<ExactReceipt>();
        for (int ordinal = 0; ordinal < initial.getMembersCount(); ordinal++) {
            receipts.add(confirmExtentFixtureMember(authority, reservation, initial.getMembers(ordinal), ordinal));
        }
        var prefix = authority.verifiedExtentBlobPrefix(reservation, issued.invocation());
        assertThat(prefix.verified()).containsExactlyElementsOf(receipts);
        assertThat(prefix.terminal()).isEmpty();
        var terminal = extentTerminal(source, reservation, prior, proof, receipts);
        assertThat(authority.finalizeExtentBlobStage(reservation, issued.invocation(), terminal.toByteArray()).wire())
                .isEqualTo(terminal);
        var retirement = LanceBlobStageControlResult.newBuilder()
                .setInvocationId(issued.invocation().invocationId())
                .setRequestSha256(ByteString.copyFrom(issued.invocation().requestSha256()))
                .setState(LanceBlobStageControlResult.State.RETIRED).build().toByteArray();
        assertThatThrownBy(() -> authority.retireExtentBlobStage(reservation, issued.invocation(), retirement))
                .isInstanceOf(IllegalStateException.class);
        confirmExtentFixtureMember(authority, reservation, terminal.getMembers(3), 3);
        authority.retireExtentBlobStage(reservation, issued.invocation(), retirement);
        assertThatThrownBy(() -> authority.prepareExtentBlobPublication(reservation))
                .isInstanceOf(IllegalStateException.class);
        var selection = authority.originalExtentCandidateSelection(reservation);
        var observerStage = control.toBuilder();
        if (witness != null) observerStage.setExtentSuccessorWitness(witness);
        var request = LanceBlobCandidateObserveRequest.newBuilder().setStage(observerStage)
                .setSelection(selection.wireSelection()).build();
        var call = LanceBlobCandidateCodec.observerCall(request, WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId("00000000-0000-0000-0000-000000000005")
                .setIncarnationId("00000000-0000-0000-0000-000000000006").build());
        var observer = authority.issueExtentBlobCandidateObserver(reservation, call, "https://observer.invalid");
        assertThat(observer.firstDispatch()).isTrue();
        var response = LanceBlobCandidateObserveResult.newBuilder().setClosureProfileValue(2).setSdkJoined(true)
                .setOriginalObserver(call.issue(observer.invocation()).getOriginalObserver())
                .setSelectionSha256(ProtocolChecksums.sha256(selection.wireSelection().toByteArray()).getDigest())
                .setInventorySha256(terminal.getInventorySha256())
                .setPhysicalSchemaSha256(terminal.getPhysicalSchemaSha256())
                .setSemanticSchemaSha256(terminal.getSemanticSchemaSha256()).setRows(terminal.getRows())
                .addFieldRows(LanceBlobCandidateObserveResult.FieldRows.newBuilder()
                        .setFieldId(terminal.getBlobFieldIds(0)).setExtentRoot(terminal.getProducerExtentRoot())).build();
        var wrong = response.toBuilder().setFieldRows(0, response.getFieldRows(0).toBuilder()
                .setExtentRoot(terminal.getProducerExtentRoot().toBuilder().setMemberRootSha256(extentDigest("wrong"))))
                .build();
        assertThatThrownBy(() -> authority.observeExtentBlobCandidate(reservation, observer.invocation(),
                call, wrong.toByteArray())).isInstanceOf(IllegalArgumentException.class);
        assertThat(authority.reopenExtentBlobCandidate(reservation)).isEmpty();
        assertThat(fixtureHeadNumber(fixture, "visible_version")).isEqualTo(version);
        assertThat(journal.getEntry(execution).orElseThrow().state()).isEqualTo(WriteCommitState.PENDING);
        assertThat(authority.observeExtentBlobCandidate(reservation, observer.invocation(), call,
                response.toByteArray()).wire()).isEqualTo(response);
        var prepared = authority.prepareExtentBlobPublication(reservation);
        assertThat(prepared.rows()).isEqualTo(nextRows);
        assertThat(fixtureHeadNumber(fixture, "visible_version")).isEqualTo(version);
        var base = reservation.base();
        var next = new org.pangrova.connector.api.metadata.SourceTableState(base.key(),
                base.tableId(), base.datasetUri(), base.generation(), base.revision() + 1,
                version + 1, prepared.rows(), base.schemaSha256(), base.payload());
        var accepted = authority.accept(reservation, prepared, next);
        var replay = authority.accept(reservation, prepared, next);
        assertThat(SourceSnapshotCodec.encodeExtent(replay.reference(), catalog))
                .isEqualTo(SourceSnapshotCodec.encodeExtent(accepted.reference(), catalog));
        var recovered = authority.accepted(base, fragments, entry.commitContext()).orElseThrow();
        assertThat(SourceSnapshotCodec.encodeExtent(recovered.reference(), catalog))
                .isEqualTo(SourceSnapshotCodec.encodeExtent(accepted.reference(), catalog));
        assertThat(fixtureHeadNumber(fixture, "visible_version")).isEqualTo(version + 1);
        assertThat(fixtureHeadNumber(fixture, "row_count")).isEqualTo(nextRows);
        assertThat(journal.getEntry(execution).orElseThrow().state()).isEqualTo(WriteCommitState.COMMITTED);
        if (version > 0 && !typedParent) {
            assertThat(authority.acceptedExactClosure(parent.reference())).isPresent();
        } else if (typedParent) {
            assertThatThrownBy(() -> authority.acceptedExactClosure(parent.reference()))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> authority.acceptedExactClosure(accepted.reference()))
                .isInstanceOf(IllegalStateException.class);
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            if (typedParent) {
                var old = JdbcLanceBlobExtentParents.accepted(connection, parent.reference()).closure();
                assertThat(old.extentPack().root().getPackSha256()).isEqualTo(prior.packSha256());
            }
            var closure = JdbcLanceBlobExtentParents.accepted(connection, accepted.reference()).closure();
            assertThat(closure.extentPack().root()).isEqualTo(terminal.getProducerExtentRoot());
            assertThat(closure.extentPack().root().getParentPackSha256()).isEqualTo(prior.packSha256());
            assertThat(closure.dataObjects()).isEqualTo(prior.objects() + 1);
            assertThatThrownBy(closure::dataMembershipSha256).isInstanceOf(IllegalArgumentException.class);
            try (var query = connection.prepareStatement(
                    "SELECT count(*) FROM managed_source_exact_closure_members WHERE fingerprint=?")) {
                query.setString(1, reservation.fingerprint());
                try (var row = query.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getLong(1)).isZero();
                }
            }
            connection.commit();
        }
        return accepted;
    }

    /** Same actual elected task/owner path reopens a typed immediate parent without copying its old DATA roster. */
    static void exerciseExtentSuccessor(DataSource source, boolean oss) throws Exception {
        // S3 legacy V1 fixture deliberately reaches 4096 then crosses it through the typed original owner.
        // OSS retains its separate small V2/V3 segment/tree fixture. The response bytes here are synthetic.
        int previousRows = oss ? 2 : 4094;
        var accepted = exerciseExtentConversion(source, oss, previousRows);
        assertThat(accepted.table().rows()).isEqualTo(previousRows + 2);
        exerciseUnissuedOriginalAppend(source, accepted, true);
        var successor = exerciseOriginalAppend(source, accepted, true, true);
        assertThat(successor.reference().version()).isEqualTo(3);
        assertThat(successor.table().rows()).isEqualTo(previousRows + 4);
        // The typed v3 accepted root links to v2. A new original unissued
        // v4 reservation can resolve its exact ancestor, without any Query pin.
        exerciseUnissuedOriginalAppend(source, successor, true);
    }

    private static void exerciseUnissuedOriginalAppend(DataSource source, SourceSnapshot accepted, boolean extent)
            throws Exception {
        exerciseOriginalAppend(source, accepted, extent, false);
    }

    private static SourceSnapshot exerciseOriginalAppend(DataSource source, SourceSnapshot accepted, boolean extent,
            boolean publish) throws Exception {
        var name = new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table());
        String execution = publish ? "fixture-original-extent-successor-publish"
                : extent ? accepted.reference().version() > 2 ? "fixture-original-extent-after-publish"
                        : "fixture-original-extent-successor" : "fixture-original-legacy-unissued-abort";
        var owner = new JdbcExecutionAnchorStore(source).tryAcquire(execution, "coordinator", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var declaration = new WriteDeclarationSnapshot(name, SCHEMA, SCHEMA, false);
        var authorization = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(new DeferredAuthorizationScope.TablePermission(name, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var authority = new JdbcManagedSourceCatalog(source, DEPLOYMENT, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) { return List.of(); }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) { assertThat(expected).isEmpty(); }
                }, (connection, principal, scope) -> {
                    assertThat(principal).isEqualTo(PRINCIPAL);
                    assertThat(scope.definitionSnapshot().orElseThrow().declaration()).isEqualTo(declaration);
                    return Set.of("fixture-writer");
                });
        var entryJournal = new JdbcWriteCommitJournal(source);
        var catalog = WriteOutputBinding.parseFrom(entryJournal
                .getEntry(extent ? "fixture-original-extent-append" : EXECUTION)
                .or(() -> entryJournal.getEntry(EXECUTION)).orElseThrow().writeOutputBinding())
                .getLance().getCatalog();
        var input = originalFixture(source, owner, catalog, accepted.table().datasetUri(), execution,
                Optional.of(accepted.reference()), Optional.empty(), extent);
        var binding = WriteOutputBinding.parseFrom(input.allocation());
        long version = accepted.reference().version();
        assertThat(binding.getLance().getBaseSnapshot().getClosureProfileValue()).isEqualTo(extent ? 2 : 0);
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                execution, TENANT, DEPLOYMENT.catalog(), KEY.table().toString(), "INSERT", version, input.allocation(),
                PRINCIPAL, authorization, null), input.fragments());
        var entry = new WriteCommitEntry(execution, DEPLOYMENT.catalog(), KEY.table().toString(),
                WriteCommitState.PENDING, System.currentTimeMillis(), input.fragments(), "INSERT", fingerprint,
                TENANT, PRINCIPAL, authorization, version, input.allocation(), fingerprint, owner.ownerId(),
                owner.ownerIncarnation(), owner.fencingToken(), null, null, null);
        var journal = new JdbcWriteCommitJournal(source);
        journal.recordIntent(entry);
        var reservation = authority.reserve(accepted.table(), input.fragments(), entry.commitContext());
        var base = reservation.baseSnapshot().orElseThrow();
        assertThat(extent ? SourceSnapshotCodec.encodeExtent(base, catalog) : SourceSnapshotCodec.encode(base, catalog))
                .isEqualTo(binding.getLance().getBaseSnapshot());
        assertThat(authority.originalClosureEnrollment(reservation)).isZero();
        if (publish) {
            assertThat(extent).isTrue();
            return completeOriginalExtent(source, authority, reservation, catalog, owner, accepted,
                    input.fragments(), entry, journal);
        }
        var expected = new LanceBlobStageEvidence.Expected(UUID.fromString("10203040-5060-8080-90a0-b0c0d0e0f003"),
                101L, 65536, 2097152);
        if (extent) {
            assertThatThrownBy(() -> authority.originalExtentAppendParent(reservation, expected))
                    .isInstanceOf(IllegalStateException.class);
            authority.enrollOriginalExtentConversion(reservation, expected);
            assertThat(authority.originalClosureEnrollment(reservation)).isEqualTo(2);
            verifyOriginalExtentAppendWitness(source, authority, reservation, expected, catalog);
            var original = authority.originalExtentBlobInputRequest(reservation, expected);
            assertThat(original.request().rows()).isEqualTo(2);
            var parent = original.request().wireRequest().getAppendBase();
            assertThat(parent.getClosureProfileValue()).isEqualTo(2);
            assertThat(parent.getSnapshot()).isEqualTo(binding.getLance().getBaseSnapshot());
            assertThat(parent.getLegacyOriginsCount()).isZero();
            assertThat(parent.getReceipts().getObjectsCount()).isZero();
            assertThat(parent.hasExtentRoot()).isTrue();
            assertThat(parent.hasExtentPack()).isTrue();
            assertThat(original.origin().packSha256()).isEqualTo(parent.getExtentRoot().getPackSha256());
            assertThat(authority.reopenExtentBlobStage(reservation)).isEmpty();
        } else {
            var original = authority.originalBlobInputRequest(reservation, expected);
            assertThat(original.rows()).isEqualTo(2);
            assertThat(original.appendParent().orElseThrow().members()).hasSize(2);
            assertThat(authority.reopenBlobStage(reservation)).isEmpty();
        }
        // No producer or provider operation was issued for this successor.
        authority.abort(reservation);
        assertThat(journal.getEntry(execution).orElseThrow().state()).isEqualTo(WriteCommitState.ABORTED);
        if (extent) {
            assertThatThrownBy(() -> authority.originalExtentAppendParent(reservation, expected))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThat(fixtureHeadNumber(new Fixture(source, authority, reservation, catalog, owner),
                "visible_version")).isEqualTo(version);
        return accepted;
    }

    /** Independent test-only read of this tiny actual fixture's accepted creating receipt rows. */
    private static List<Fact> fixturePriorFacts(DataSource source, AcceptedSourceSnapshot reference) throws Exception {
        var facts = new java.util.ArrayList<Fact>();
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT r.*,p.published_version,m.role
                FROM managed_source_exact_closure_receipts r
                JOIN managed_source_publications p USING(fingerprint)
                JOIN managed_lance_blob_stage_members m ON m.fingerprint=r.fingerprint
                    AND m.relative_path=r.relative_path
                WHERE p.state='ACCEPTED' AND p.catalog_name=? AND p.catalog_incarnation=? AND p.tenant_id=?
                    AND p.table_id=? AND p.generation=? AND p.published_version<=?
                    AND p.exact_revision_scope_sha256=? AND m.role IN ('DATA','MEDIA')
                ORDER BY r.relative_path
                """)) {
            query.setString(1, reference.deployment().catalog());
            query.setString(2, reference.deployment().incarnation());
            query.setString(3, reference.tenant());
            query.setString(4, reference.tableId());
            query.setLong(5, reference.generation());
            query.setLong(6, reference.version());
            query.setString(7, reference.exactRevisionScopeSha256());
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var receipt = new ExactReceipt(reference.datasetUri() + "/" + rows.getString("relative_path"),
                            new ExactObjectRevision(StorageType.valueOf(rows.getString("provider")),
                                    rows.getString("scope_sha256"), rows.getString("object_key"),
                                    rows.getString("version_id"), rows.getLong("size_bytes")),
                            rows.getString("content_sha256"));
                    facts.add(new Fact(JdbcLanceBlobExtentSelectedMembersIntegrationTest.wire(
                            reference.datasetUri(), receipt), "DATA".equals(rows.getString("role")) ? 3 : 4,
                            rows.getLong("published_version"), HexFormat.of().parseHex(rows.getString("fingerprint"))));
                }
            }
        }
        return List.copyOf(facts);
    }

    private static LanceBlobExtentSuccessorWitness verifyOriginalExtentAppendWitness(DataSource source,
            JdbcManagedSourceCatalog authority, SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected grant, CatalogExecutionBinding catalog) throws Exception {
        var held = authority.originalExtentAppendParent(reservation, grant);
        var reference = held.snapshot().reference();
        assertThat(SourceSnapshotCodec.encodeExtent(reference, catalog))
                .isEqualTo(SourceSnapshotCodec.encodeExtent(reservation.baseSnapshot().orElseThrow(), catalog));
        var root = held.closure().extentPack().root();
        var facts = fixturePriorFacts(source, reference);
        var oracle = new SparseOracle(root.getSourceScopeSha256().toByteArray(), facts);
        assertThat(oracle.commitment(root.getVersion(), root.getPublicationIntentSha256().toByteArray(),
                root.getDataBytes())).isEqualTo(root.getMemberRootSha256());
        var chosen = root.getRows() % 256 == 0 ? List.<Fact>of() : facts.stream().filter(fact ->
                root.getRows() <= 256 || fact.version() == reference.version()).toList();
        var proofs = chosen.stream().map(oracle::proof).toList();
        var selected = authority.selectOriginalExtentAppendMembers(reservation, grant,
                MemberProof.fromWireList(proofs));
        assertThat(selected.receipts()).containsExactlyElementsOf(chosen.stream().map(Fact::wire).toList());
        if (!proofs.isEmpty()) {
            var bad = proofs.get(0).toBuilder().setCreatedVersion(1).setCreatedIntentSha256(ByteString.fromHex(
                    "0".repeat(64))).build();
            assertThatThrownBy(() -> authority.selectOriginalExtentAppendMembers(reservation, grant,
                    List.of(MemberProof.fromWire(bad))))
                    .isInstanceOf(reference.version() == 1
                            ? IllegalArgumentException.class : IllegalStateException.class);
        } else {
            assertThatThrownBy(() -> authority.selectOriginalExtentAppendMembers(reservation, grant,
                    List.of(MemberProof.fromWire(oracle.proof(facts.get(0)))))).isInstanceOf(IllegalArgumentException.class);
        }
        var witness = LanceBlobExtentSuccessorWitness.newBuilder().addAllTailProofs(proofs)
                .addAllTailReceipts(selected.receipts());
        if (!root.getParentPackSha256().isEmpty()) {
            try (var connection = source.getConnection()) {
                connection.setAutoCommit(false);
                String ancestorId;
                try (var query = connection.prepareStatement("""
                        SELECT fingerprint FROM managed_source_publications WHERE state='ACCEPTED'
                            AND table_id=? AND generation=? AND published_version=?
                        """)) {
                    query.setString(1, reference.tableId());
                    query.setLong(2, reference.generation());
                    query.setLong(3, reference.version() - 1);
                    try (var row = query.executeQuery()) {
                        assertThat(row.next()).isTrue();
                        ancestorId = row.getString(1);
                        assertThat(row.next()).isFalse();
                    }
                }
                var ancestor = JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(connection, ancestorId);
                var closure = JdbcLanceBlobExtentParents.accepted(connection, ancestor).closure();
                var pack = JdbcLanceBlobExtentSelectedMembersIntegrationTest.wire(ancestor.datasetUri(),
                        closure.extentPack().pack());
                var need = LanceBlobExtentPriorNeed.newBuilder().setVersion(ancestor.version())
                        .setReceiptSha256(ProtocolChecksums.sha256(pack.toByteArray()).getDigest())
                        .setOffset(closure.extentPack().root().getPackIndexBytes()).setLength(1)
                        .setPageSha256(extentDigest("fixture actual range not read")).build();
                connection.commit();
                var query = org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentAncestorRequest
                        .fromWire(catalog, need);
                var resolved = org.pangrova.protocol.catalog.NativeLanceBlobCodec.extentAncestorReference(
                        authority.resolveOriginalExtentAppendAncestor(reservation, grant, query), query);
                assertThat(resolved.getPack()).isEqualTo(pack);
                assertThat(resolved.getRoot()).isEqualTo(closure.extentPack().root());
                assertThatThrownBy(() -> authority.resolveOriginalExtentAppendAncestor(reservation, grant,
                        org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentAncestorRequest.fromWire(
                                catalog, need.toBuilder().setVersion(0).build())))
                        .isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> authority.resolveOriginalExtentAppendAncestor(reservation, grant,
                        org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentAncestorRequest.fromWire(
                                catalog, need.toBuilder().setReceiptSha256(extentDigest("another receipt")).build())))
                        .isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> authority.resolveOriginalExtentAppendAncestor(reservation, grant,
                        org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentAncestorRequest.fromWire(
                                catalog.toBuilder().setCatalogRevision(catalog.getCatalogRevision() + 1).build(), need)))
                        .isInstanceOf(IllegalArgumentException.class);
                witness.addAncestors(resolved);
            }
        }
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) FROM managed_source_retained_snapshot_pins
                WHERE owner_namespace=? AND owner_attempt='window' AND released_at IS NULL
                """)) {
            query.setString(1, "blob-read:" + reservation.executionId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong(1)).isZero();
            }
        }
        return witness.build();
    }

    private static ExactReceipt confirmExtentFixtureMember(JdbcManagedSourceCatalog authority,
            SourcePublicationReservation reservation, Member member, int ordinal) {
        var target = LanceBlobStageMemberCodec.target(reservation.base().datasetUri(),
                reservation.exactRevisionScopeSha256(), member);
        authority.startBlobMember(reservation, ordinal);
        var version = target.acknowledged("fixture-extent-original-" + ordinal);
        authority.acknowledgeBlobMember(reservation, ordinal, version);
        return authority.confirmBlobMember(reservation, ordinal, version,
                HexFormat.of().formatHex(member.getSha256().toByteArray())).receipt();
    }

    private static LanceBlobStageInventory extentInitial(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, LanceBlobExtentStageSeal.Origin prior) {
        return extentInitial(reservation, expected, prior, 2);
    }

    private static LanceBlobStageInventory extentInitial(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, LanceBlobExtentStageSeal.Origin prior, int deltaRows) {
        var tx = expected.transaction();
        var b = LanceBlobStageInventory.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(ByteString.fromHex(reservation.fingerprint()))
                .setTransactionUuid(ByteString.copyFrom(ByteBuffer.allocate(16)
                        .putLong(tx.getMostSignificantBits()).putLong(tx.getLeastSignificantBits()).array()))
                .setTimestampNanos(expected.timestampNanos()).setVersion(prior.version() + 1).setRows(prior.rows() + deltaRows)
                .addBlobFieldIds(prior instanceof LanceBlobExtentStageSeal.PriorExtent parent ? parent.field() : 0)
                .setPhysicalSchemaSha256(ByteString.copyFrom(reservation.base().schemaSha256()))
                .setSemanticSchemaSha256(prior instanceof LanceBlobExtentStageSeal.PriorExtent parent
                        ? parent.semanticSchema() : extentDigest("genesis semantic schema"))
                .setProducerExtentRowRootSha256(extentDigest("row root " + reservation.fingerprint()))
                .addMembers(extentMember(Member.Role.MANIFEST, reservation.manifestRelativePath(), 3))
                .addMembers(extentMember(Member.Role.TRANSACTION, "_transactions/" + prior.version() + "-" + tx + ".txn", 2))
                .addMembers(extentMember(Member.Role.DATA, "data/" + reservation.fingerprint() + ".lance", 123))
                .setTotalBytes(128);
        return b.setInventorySha256(extentInventoryDigest(b.getMembersList(), false)).build();
    }

    private static LanceBlobStageInventory extentTerminal(DataSource source, SourcePublicationReservation reservation,
            LanceBlobExtentStageSeal.Origin prior, LanceBlobExtentStageSeal.Initial initial,
            List<ExactReceipt> receipts) throws Exception {
        // Actual original durable fixture receipts; we are not claiming a
        // provider read or a real Native pack, only an independent canonical
        // member proof over the same synthetic provider acknowledgments.
        var facts = new java.util.ArrayList<Fact>();
        if (reservation.baseSnapshot().isPresent()) {
            facts.addAll(fixturePriorFacts(source, reservation.baseSnapshot().orElseThrow()));
        }
        var data = receipts.get(2);
        facts.add(new Fact(JdbcLanceBlobExtentSelectedMembersIntegrationTest.wire(
                reservation.base().datasetUri(), data), 3, prior.version() + 1,
                HexFormat.of().parseHex(reservation.fingerprint())));
        facts.sort(java.util.Comparator.comparing(fact -> fact.wire().getRelativePath()));
        var oracle = new SparseOracle(prior.stableScope().toByteArray(), facts);
        var memberRoot = oracle.commitment(prior.version() + 1,
                HexFormat.of().parseHex(reservation.fingerprint()), prior.bytes() + 123);
        String packContent = "bounded fixture pack " + reservation.fingerprint();
        var packSha = extentDigest(packContent);
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(prior.version() + 1)
                .setRows(initial.inventory().getRows()).setSourceScopeSha256(prior.stableScope()).setPublicationIntentSha256(ByteString.fromHex(reservation.fingerprint()))
                .setBlobFieldId(initial.inventory().getBlobFieldIds(0)).setDataObjects(prior.objects() + 1).setDataBytes(prior.bytes() + 123)
                .setRowRootSha256(initial.inventory().getProducerExtentRowRootSha256())
                .setMemberRootSha256(memberRoot)
                .setPackIndexSha256(extentDigest("index " + reservation.fingerprint())).setPackIndexBytes(20).setPackBytes(100)
                .setPackSha256(packSha).setParentPackSha256(prior.packSha256());
        var b = initial.inventory().toBuilder().addMembers(Member.newBuilder().setRole(Member.Role.EXTENT_PACK)
                .setRelativePath("_pangrova/blob-extents/" + reservation.fingerprint() + "/"
                        + Sha256Digests.sha256Hex(packContent) + ".bin").setSizeBytes(100).setSha256(packSha))
                .setProducerExtentRoot(root).setOriginalInitialInventorySha256(initial.rawSha256())
                .setVerifiedPrefixReceiptsSha256(LanceBlobExtentStageSeal.receiptDigest(
                        LanceBlobExtentStageSeal.request(reservation, initial, receipts)))
                .setTotalBytes(initial.inventory().getTotalBytes() + 100);
        return b.setInventorySha256(extentInventoryDigest(b.getMembersList(), true)).build();
    }

    private static Member extentMember(Member.Role role, String path, long size) {
        return Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(size)
                .setSha256(extentDigest(path)).build();
    }

    private static ByteString extentInventoryDigest(List<Member> members, boolean terminal) {
        var hash = Sha256Digests.sha256();
        hash.update((terminal ? "pangrova.lance.managed-blob.members.v2\0"
                : "pangrova.lance.managed-blob.members.v1\0").getBytes(StandardCharsets.UTF_8));
        hash.update(ByteBuffer.allocate(4).putInt(members.size()).array());
        for (var member : members) {
            var path = member.getRelativePathBytes();
            hash.update(ByteBuffer.allocate(8).putInt(member.getRoleValue()).putInt(path.size()).array());
            hash.update(path.asReadOnlyByteBuffer());
            hash.update(ByteBuffer.allocate(8).putLong(member.getSizeBytes()).array());
            hash.update(member.getSha256().asReadOnlyByteBuffer());
        }
        return ByteString.copyFrom(hash.digest());
    }

    private static ByteString extentDigest(String value) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(value));
    }

    private static void verifyHistoricalBlobRead(DataSource source, QualifiedTableName name, SourceSnapshot first,
            SourceSnapshot second) throws Exception {
        String read = "fixture-historical-oss-blob-read";
        String otherRead = "fixture-independent-oss-blob-read";
        var anchors = new JdbcExecutionAnchorStore(source);
        var anchor = anchors.tryAcquire(read, "coordinator", "reader", Duration.ofMinutes(10)).orElseThrow();
        var otherAnchor = anchors.tryAcquire(otherRead, "coordinator", "reader", Duration.ofMinutes(10)).orElseThrow();
        var independentlyOwned = Map.of(read, anchor, otherRead, otherAnchor);
        var authority = new JdbcManagedSourceCatalog(source, DEPLOYMENT, independentlyOwned::get,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) {
                        throw new AssertionError("Blob read must not acquire model authority");
                    }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> models) {
                        assertThat(models).isEmpty();
                    }
                }, (connection, principal, authorization) -> {
                    throw new AssertionError("Historical Blob read must not request write permission");
                });
        var scope = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(read, TENANT, name);
        var identity = org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(first.reference());
        var window = org.pangrova.connector.api.index.SnapshotPinOwner.forBlobRead(read);
        assertThat(authority.reopenOriginalOssBlobReadDefinition(scope, 1).reference().membershipId())
                .isEqualTo(first.reference().membershipId());
        assertThat(authority.reopenOriginalOssBlobReadDefinition(scope, 2).reference().membershipId())
                .isEqualTo(second.reference().membershipId());
        assertThatThrownBy(() -> authority.reopenOriginalOssBlobReadDefinition(scope, 3))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> authority.pinOriginalOssBlobMedia(scope, identity))
                .hasMessageContaining("current parent");
        var field = authority.pinOriginalOssBlobWindow(scope, identity);
        assertThat(field.rows()).isEqualTo(first.table().rows());
        assertThat(authority.validateOriginalOssBlobMedia(scope, identity, window).reference().membershipId())
                .isEqualTo(first.reference().membershipId());
        var datasetOwner = org.pangrova.connector.api.index.SnapshotPinOwner.forTrainingDataset("f".repeat(64));
        assertThatThrownBy(() -> authority.pinRetainedSnapshot(KEY, identity, datasetOwner))
                .isInstanceOf(SecurityException.class).hasMessageContaining("exact ordinary OSS publication");
        var otherScope = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(otherRead, TENANT, name);
        var otherWindow = org.pangrova.connector.api.index.SnapshotPinOwner.forBlobRead(otherRead);
        assertThat(authority.pinOriginalOssBlobWindow(otherScope, identity)).isEqualTo(field);
        assertThatThrownBy(() -> authority.validateOriginalOssBlobMedia(scope, identity, otherWindow))
                .hasMessageContaining("current query owner");
        var historical = authority.validateOriginalOssBlobMedia(otherScope, identity, otherWindow).reference();
        var originalObjects = new java.util.ArrayList<CatalogObjectMembership.ExactReceipt>();
        authority.visitAcceptedExactMembers(historical, originalObjects::add);
        assertThat(originalObjects).hasSize(2);
        authority.unpinRetainedSnapshot(KEY, identity, window);
        assertThatThrownBy(() -> authority.validateOriginalOssBlobMedia(scope, identity, window))
                .hasMessageContaining("no active pin");

        // Closing one exact query window must not release the independent surviving hold
        // or rebind it to the newer head. A terminal owner cannot reacquire its old hold.
        var surviving = authority.validateOriginalOssBlobMedia(otherScope, identity, otherWindow).reference();
        var survivingObjects = new java.util.ArrayList<CatalogObjectMembership.ExactReceipt>();
        authority.visitAcceptedExactMembers(surviving, survivingObjects::add);
        assertThat(survivingObjects).containsExactlyElementsOf(originalObjects);
        assertThatThrownBy(() -> authority.pinOriginalOssBlobWindow(scope, identity))
                .hasMessageContaining("no active pin");
        authority.unpinRetainedSnapshot(KEY, identity, otherWindow);
        assertThatThrownBy(() -> authority.validateOriginalOssBlobMedia(otherScope, identity, otherWindow))
                .hasMessageContaining("no active pin");
    }

    private static org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput heldOriginalOssMedia(
            JdbcManagedSourceCatalog authority, AcceptedSourceSnapshot snapshot, CatalogExecutionBinding catalog,
            String execution, org.pangrova.connector.api.index.SnapshotPinOwner pin,
            List<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt> objects) {
        var closure = authority.acceptedExactClosure(snapshot).orElseThrow();
        var carrier = objects.stream().filter(member -> member.uri().endsWith("/data/chunk.lance"))
                .findFirst().orElseThrow();
        var payload = objects.stream().filter(member -> member.uri().endsWith("/_blobs/media"))
                .findFirst().orElseThrow();
        var selected = authority.selectAcceptedExactMembers(snapshot,
                List.of(new org.pangrova.protocol.catalog.CatalogObjectMembership.Required(
                        carrier.uri(), carrier.revision().sizeBytes())));
        var selection = org.pangrova.protocol.v2.LanceBlobSelection.newBuilder()
                .setAcceptedSnapshot(org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, catalog))
                .setManifest(wireReceipt(snapshot.datasetUri(), closure.manifest()))
                .setFieldId(0).setFieldName("payload").setSemanticSchemaSha256(checksum(SCHEMA_BYTES))
                .addDescriptorObjects(wireReceipt(snapshot.datasetUri(), carrier))
                .setCompleteDataObjects(closure.dataObjects())
                .setCompleteMembershipSha256(checksum(HexFormat.of().parseHex(closure.dataMembershipSha256())))
                .setSelectedMembershipSha256(checksum(HexFormat.of().parseHex(selected.selectedMembershipSha256())))
                .setMetadataBudgetBytes(65536).setDecodedByteBudget(65536).setObjectReadBudgetBytes(65536).build();
        var plan = org.pangrova.protocol.v2.LanceBlobPlanResult.newBuilder().setSdkJoined(true)
                .setFieldName("payload").setSelectionSha256(ProtocolChecksums.sha256(selection.toByteArray()))
                .setBlobDescriptor(org.pangrova.protocol.v2.LanceBlobDescriptor.newBuilder()
                        .setPlacement(org.pangrova.protocol.v2.LanceBlobPlacement.LANCE_BLOB_PLACEMENT_MANAGED)
                        .setRelativePath("_blobs/media").setLength(payload.revision().sizeBytes())).build();
        var scope = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(execution, TENANT,
                new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table()));
        authority.pinOriginalOssBlobMedia(scope, org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(snapshot));
        return org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput.newBuilder().setSelection(selection)
                .setOriginalPlan(plan).setPayload(wireReceipt(snapshot.datasetUri(), payload))
                .setDestinationColumn("payload").setExecutionId(execution).setSourceHoldId(pin.id())
                .setRangeLength(payload.revision().sizeBytes()).setRangeSha256(
                        checksum(HexFormat.of().parseHex(payload.sha256()))).build();
    }

    private static void assertReleasedOriginalMediaPin(DataSource source,
            org.pangrova.connector.api.index.SnapshotPinOwner pin) throws Exception {
        try (var c = source.getConnection(); var check = c.prepareStatement("""
                SELECT released_at IS NOT NULL AS released
                FROM managed_source_retained_snapshot_pins WHERE owner_namespace=? AND owner_attempt=?
                """)) {
            check.setString(1, pin.indexId());
            check.setString(2, pin.attemptId());
            try (var row = check.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBoolean("released")).isTrue();
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static Fixture exerciseOriginalManagedBlob(boolean publish) throws Exception {
        return exerciseOriginalManagedBlob(publish, false);
    }

    private static Fixture exerciseOriginalManagedBlob(boolean publish, boolean oss) throws Exception {
        return exerciseOriginalManagedBlob(publish, oss, MigratedPostgres.create());
    }

    /** Real original legacy ownership and publication fixture for the extent migration tests. */
    static String createAcceptedLegacyBlobFixture(DataSource source, boolean oss) throws Exception {
        return exerciseOriginalManagedBlob(true, oss, source).reservation().fingerprint();
    }

    private static Fixture exerciseOriginalManagedBlob(boolean publish, boolean oss, DataSource source)
            throws Exception {
        return exerciseOriginalManagedBlob(publish, oss, source, 2);
    }

    private static Fixture exerciseOriginalManagedBlob(boolean publish, boolean oss, DataSource source, int rows)
            throws Exception {
        var fixture = fixture(true, oss, source, rows);
        var reservation = fixture.reservation();
        var authority = fixture.authority();
        var transaction = UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001");
        var grant = new LanceBlobStageEvidence.Expected(transaction, 100L, 65536, 65536);
        var request = authority.originalBlobInputRequest(reservation, grant);
        assertThat(request.rows()).isEqualTo(rows);
        assertThat(request.wireRequest().getWinnersList())
                .extracting(winner -> winner.getTaskAttempt().getPartitionId())
                .containsExactly(0, 1);
        assertThat(authority.originalBlobInputRequest(reservation, grant)).isEqualTo(request);
        // Normal journal history retirement retains the exact original physical issuance.
        try (var connection = fixture.source().getConnection(); var delete = connection.prepareStatement(
                "DELETE FROM task_state_journal WHERE query_id=?")) {
            delete.setString(1, EXECUTION);
            assertThat(delete.executeUpdate()).isEqualTo(4);
        }
        assertThat(count(fixture.source(), "retired_physical_write_issuance")).isEqualTo(2);
        assertThat(authority.originalBlobInputRequest(reservation, grant)).isEqualTo(request);
        var requestDigest = request.sha256();
        var issued = historicalStage(fixture, grant, requestDigest);
        assertThat(issued.firstDispatch()).isTrue();
        assertThat(authority.reopenBlobStage(reservation).orElseThrow().firstDispatch()).isFalse();
        assertThat(authority.reopenBlobInventory(reservation)).isEmpty();

        var evidence = authority.observeBlobStage(reservation, issued.invocation(),
                stageInventory(reservation, transaction, rows));
        for (int ordinal = 0; ordinal < evidence.inventory().getMembersCount(); ordinal++) {
            assertThat(authority.reopenBlobMember(reservation, ordinal).state())
                    .isEqualTo(org.pangrova.protocol.catalog.enums.CatalogWriteObjectState.RESERVED);
            authority.startBlobMember(reservation, ordinal);
            var revision = evidence.target(ordinal).acknowledged("fixture-original-" + ordinal);
            authority.acknowledgeBlobMember(reservation, ordinal, revision);
            var recorded = authority.acknowledgedBlobMember(reservation, ordinal).orElseThrow();
            assertThat(recorded).isEqualTo(revision);
            authority.confirmBlobMember(reservation, ordinal, recorded, HexFormat.of().formatHex(
                    evidence.inventory().getMembers(ordinal).getSha256().toByteArray()));
        }
        var receipts = authority.verifiedBlobStage(reservation);
        assertThat(receipts.dataAndMedia()).hasSize(2);
        assertThat(fixtureHeadNumber(fixture, "visible_version")).isZero();
        assertThat(count(fixture.source(), "managed_lance_blob_stage_members"))
                .isEqualTo(evidence.inventory().getMembersCount());
        assertThat(count(fixture.source(), "managed_source_exact_closure_seals")).isZero();
        var retirement = org.pangrova.protocol.v2.LanceBlobStageControlResult.newBuilder()
                .setInvocationId(issued.invocation().invocationId())
                .setRequestSha256(com.google.protobuf.ByteString.copyFrom(issued.invocation().requestSha256()))
                .setState(org.pangrova.protocol.v2.LanceBlobStageControlResult.State.RETIRED).build().toByteArray();
        assertThat(authority.retireBlobStage(reservation, issued.invocation(), retirement)).isEqualTo(retirement);
        assertThat(authority.reopenBlobRetirement(reservation).orElseThrow()).isEqualTo(retirement);
        var observed = observeRetiredCandidate(fixture, evidence, issued, receipts, retirement);
        if (publish) {
            assertOriginalBlobPublication(fixture, receipts, observed, rows);
            return fixture;
        }
        // A normal abort still retains every managed Blob output; cleanup remains closed.
        authority.abort(reservation);
        assertThat(authority.reserveCleanup(reservation)).isEmpty();
        assertThat(authority.verifiedBlobStage(reservation).transaction()).isEqualTo(receipts.transaction());
        assertThat(authority.reopenBlobCandidate(reservation)).contains(observed);
        assertThat(count(fixture.source(), "managed_source_exact_closure_seals")).isZero();
        assertThat(fixtureHeadNumber(fixture, "visible_version")).isZero();
        return fixture;
    }

    @Test
    void originalRetainedMediaBeforeStageAbortReleasesOnlyItsExactParentHold() throws Exception {
        var prior = exerciseOriginalManagedBlob(true);
        var base = prior.authority().load(KEY).orElseThrow();
        var snapshot = prior.authority().snapshot(base).reference();
        var closure = prior.authority().acceptedExactClosure(snapshot).orElseThrow();
        var objects = new java.util.ArrayList<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>();
        prior.authority().visitAcceptedExactMembers(snapshot, objects::add);
        var carrier = objects.stream().filter(member -> member.uri().endsWith("/data/chunk.lance"))
                .findFirst().orElseThrow();
        var payload = objects.stream().filter(member -> member.uri().endsWith("/_blobs/media"))
                .findFirst().orElseThrow();
        var selected = prior.authority().selectAcceptedExactMembers(snapshot,
                List.of(new org.pangrova.protocol.catalog.CatalogObjectMembership.Required(
                        carrier.uri(), carrier.revision().sizeBytes())));
        var snapshotRef = org.pangrova.protocol.source.SourceSnapshotCodec.encode(snapshot, prior.catalog());
        var selection = org.pangrova.protocol.v2.LanceBlobSelection.newBuilder()
                .setAcceptedSnapshot(snapshotRef).setManifest(wireReceipt(closure.manifest()))
                .setFieldId(0).setFieldName("payload").setSemanticSchemaSha256(checksum(SCHEMA_BYTES))
                .addDescriptorObjects(wireReceipt(carrier)).setCompleteDataObjects(closure.dataObjects())
                .setCompleteMembershipSha256(checksum(HexFormat.of().parseHex(closure.dataMembershipSha256())))
                .setSelectedMembershipSha256(checksum(HexFormat.of().parseHex(selected.selectedMembershipSha256())))
                .setMetadataBudgetBytes(65536).setDecodedByteBudget(65536).setObjectReadBudgetBytes(65536)
                .build();
        var plan = org.pangrova.protocol.v2.LanceBlobPlanResult.newBuilder().setSdkJoined(true)
                .setFieldName("payload").setSelectionSha256(ProtocolChecksums.sha256(selection.toByteArray()))
                .setBlobDescriptor(org.pangrova.protocol.v2.LanceBlobDescriptor.newBuilder()
                        .setPlacement(org.pangrova.protocol.v2.LanceBlobPlacement.LANCE_BLOB_PLACEMENT_MANAGED)
                        .setRelativePath("_blobs/media").setLength(payload.revision().sizeBytes())).build();
        String write = "original-retained-media-cancel";
        var pin = org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia(write);
        var identity = org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(snapshot);
        prior.authority().pinRetainedSnapshot(KEY, identity, pin);
        var media = org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput.newBuilder()
                .setSelection(selection).setOriginalPlan(plan).setPayload(wireReceipt(payload))
                .setDestinationColumn("payload").setExecutionId(write).setSourceHoldId(pin.id())
                .setRangeLength(payload.revision().sizeBytes()).setRangeSha256(
                        checksum(HexFormat.of().parseHex(payload.sha256()))).build();
        var original = WriteOutputBinding.parseFrom(new JdbcWriteCommitJournal(prior.source())
                .getEntry(EXECUTION).orElseThrow().writeOutputBinding());
        var originalAllocation = original.getLance().getOriginalInputAllocation();
        var output = original.toBuilder().setLance(original.getLance().toBuilder()
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND).setExpectedReadVersion(1)
                .setBaseSnapshot(snapshotRef).setOriginalInputAllocation(originalAllocation.toBuilder()
                        .setMaximumRows(1))).build();
        var bound = OriginalArrowInputAllocationCodec.attachRetainedMedia(output, media).toByteArray();
        var name = new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table());
        var declaration = new WriteDeclarationSnapshot(name, SCHEMA, SCHEMA, false);
        var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(List.of(
                new DeferredAuthorizationScope.TablePermission(name, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty()),
                new DeferredAuthorizationScope.TablePermission(name, Set.of("payload"), Privilege.SELECT,
                        AuthorizedReadMode.RAW_READ, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var owner = new JdbcExecutionAnchorStore(prior.source()).tryAcquire(write, "coordinator", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var fragments = List.of(new byte[] {1});
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                write, TENANT, DEPLOYMENT.catalog(), KEY.table().toString(), "INSERT", 1, bound,
                PRINCIPAL, receipt, null), fragments);
        var entry = new WriteCommitEntry(write, DEPLOYMENT.catalog(), KEY.table().toString(),
                WriteCommitState.PENDING, System.currentTimeMillis(), fragments, "INSERT", fingerprint, TENANT,
                PRINCIPAL, receipt, 1, bound, fingerprint, owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), null, null, null);
        new JdbcWriteCommitJournal(prior.source()).recordIntent(entry);
        var authority = new JdbcManagedSourceCatalog(prior.source(), DEPLOYMENT, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) {
                        return List.of();
                    }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) {
                        assertThat(expected).isEmpty();
                    }
                }, (connection, principal, scope) -> {
                    assertThat(principal).isEqualTo(PRINCIPAL);
                    assertThat(scope.definitionSnapshot().orElseThrow().declaration()).isEqualTo(declaration);
                    return Set.of("fixture-writer");
                });
        var reservation = authority.reserve(base, fragments, entry.commitContext());
        assertThat(authority.reopenBlobStage(reservation)).isEmpty();
        authority.validateRetainedSnapshot(KEY, identity, pin);
        authority.abort(reservation);
        authority.abort(reservation);
        assertThat(authority.reopenBlobStage(reservation)).isEmpty();
        assertThat(new JdbcWriteCommitJournal(prior.source()).getEntry(write).orElseThrow().state())
                .isEqualTo(WriteCommitState.ABORTED);
        try (var c = prior.source().getConnection(); var check = c.prepareStatement("""
                SELECT released_at IS NOT NULL AS released
                FROM managed_source_retained_snapshot_pins WHERE owner_namespace=? AND owner_attempt=?
                """)) {
            check.setString(1, pin.indexId());
            check.setString(2, pin.attemptId());
            try (var row = check.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBoolean("released")).isTrue();
                assertThat(row.next()).isFalse();
            }
        }
        assertThat(authority.load(KEY).orElseThrow().version()).isOne();
    }

    @Test
    void joinedSourceReadBeforeDurableWorkReleasesOnlyAfterActualQueryTerminal() throws Exception {
        exerciseJoinedSourceReadBeforeDurableWork(false);
    }

    @Test
    void joinedOriginalOssMediaBeforeDurableWorkReleasesOnlyAfterActualQueryTerminal() throws Exception {
        exerciseJoinedSourceReadBeforeDurableWork(true);
    }

    private static void exerciseJoinedSourceReadBeforeDurableWork(boolean oss) throws Exception {
        var prior = exerciseOriginalManagedBlob(true, oss);
        String execution = oss ? "original-oss-retained-media-before-work" : "original-retained-media-before-work";
        var pin = org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia(execution);
        var owner = new JdbcExecutionAnchorStore(prior.source()).tryAcquire(execution, "coordinator", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var authority = new JdbcManagedSourceCatalog(prior.source(), DEPLOYMENT, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) {
                        return List.of();
                    }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) {
                        assertThat(expected).isEmpty();
                    }
                }, (connection, principal, scope) -> Set.of("fixture-writer"));
        var scope = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(execution, TENANT,
                new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table()));
        var snapshot = oss ? authority.loadOriginalOssBlobAppendDefinition(scope).orElseThrow().reference()
                : prior.authority().snapshot(prior.authority().load(KEY).orElseThrow()).reference();
        var identity = org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(snapshot);
        if (oss) authority.pinOriginalOssBlobMedia(scope, identity);
        else prior.authority().pinRetainedSnapshot(KEY, identity, pin);
        var config = new org.pangrova.persistence.query.api.state.StateJournalConfig("JDBC", null, 100, 16, 24, 1024);
        try (var journal = new JdbcQueryStateJournal(prior.source(), config)) {
            journal.appendFencedAdmissionSync(new org.pangrova.query.api.journal.QueryStateEvent(
                    JournalEventContext.create(System.currentTimeMillis(), owner.ownerId()), execution,
                    "INSERT INTO media SELECT payload", "{}", "QUEUED"), owner);
            // Ordinary early cancellation, before the query ever creates any Worker or write intent.
            journal.appendOwnedTerminalSync(new org.pangrova.query.api.journal.QueryStateEvent(
                    JournalEventContext.create(System.currentTimeMillis(), owner.ownerId()), execution,
                    null, null, "CANCELLED", null, null,
                    new org.pangrova.query.api.journal.QueryTerminalOutcome(
                            org.pangrova.common.enums.ResultDisposition.NONE, null, null)), owner);
            assertThat(authority.releaseOriginalMediaBeforeWrite(KEY, identity, execution)).isTrue();
            assertThat(authority.releaseOriginalMediaBeforeWrite(KEY, identity, execution)).isTrue();
        }
        try (var c = prior.source().getConnection(); var check = c.prepareStatement("""
                SELECT released_at IS NOT NULL AS released
                FROM managed_source_retained_snapshot_pins WHERE owner_namespace=? AND owner_attempt=?
                """)) {
            check.setString(1, pin.indexId());
            check.setString(2, pin.attemptId());
            try (var row = check.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBoolean("released")).isTrue();
                assertThat(row.next()).isFalse();
            }
        }
        if (oss) assertThat(authority.loadOriginalOssBlobAppendDefinition(scope).orElseThrow().reference().version()).isOne();
        else assertThat(authority.load(KEY).orElseThrow().version()).isOne();
    }

    private static org.pangrova.protocol.v2.LanceReadObjectReceipt wireReceipt(
            org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt receipt) {
        return wireReceipt(ROOT, receipt);
    }

    private static org.pangrova.protocol.v2.LanceReadObjectReceipt wireReceipt(String root,
            org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt receipt) {
        return org.pangrova.protocol.v2.LanceReadObjectReceipt.newBuilder()
                .setRelativePath(receipt.uri().substring(root.length() + 1))
                .setRevision(org.pangrova.protocol.storage.ObjectRevisionCodec.encode(receipt.revision()))
                .setContentSha256(checksum(HexFormat.of().parseHex(receipt.sha256()))).build();
    }

    private static void assertOriginalBlobPublication(Fixture fixture,
            LanceBlobStageEvidence.StageReceipts receipts, LanceBlobStageAuthority.ObservedCandidate observed, int rows)
            throws Exception {
        var reservation = fixture.reservation();
        var authority = fixture.authority();
        var prepared = authority.prepareBlobPublication(reservation);
        var replay = authority.prepareBlobPublication(reservation);
        assertThat(prepared.rows()).isEqualTo(rows);
        assertThat(prepared.candidate().manifestSha256())
                .isEqualTo(HexFormat.of().parseHex(receipts.manifest().sha256()));
        assertThat(replay.objectsSha256()).isEqualTo(prepared.objectsSha256());
        int metadataSidecar = receipts.segmentManifest().isPresent() ? 1 : 0;
        assertThat(count(fixture.source(), "managed_source_objects")).isEqualTo(4 + metadataSidecar);
        assertThat(count(fixture.source(), "managed_source_exact_closure_receipts")).isEqualTo(3 + metadataSidecar);
        assertThat(count(fixture.source(), "managed_source_exact_closure_seals")).isOne();
        assertThat(authority.acceptedExactClosure(prepared.candidate())).isEmpty();
        assertThat(fixtureHeadNumber(fixture, "visible_version")).isZero();
        var journal = new JdbcWriteCommitJournal(fixture.source());
        assertThat(journal.getEntry(EXECUTION).orElseThrow().state()).isEqualTo(WriteCommitState.PENDING);

        var base = reservation.base();
        var next = new org.pangrova.connector.api.metadata.SourceTableState(base.key(), base.tableId(),
                base.datasetUri(), base.generation(), base.revision() + 1, 1, prepared.rows(),
                base.schemaSha256(), base.payload());
        var accepted = authority.accept(reservation, prepared, next);
        var acceptedReplay = authority.accept(reservation, prepared, next);
        assertThat(acceptedReplay.reference().membershipId()).isEqualTo(accepted.reference().membershipId());
        assertThat(fixtureHeadNumber(fixture, "visible_version")).isOne();
        assertThat(fixtureHeadNumber(fixture, "row_count")).isEqualTo(rows);
        var entry = journal.getEntry(EXECUTION).orElseThrow();
        assertThat(entry.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(entry.publication().publishedVersion()).isOne();
        var closure = authority.acceptedExactClosure(accepted.reference()).orElseThrow();
        assertThat(closure.manifest()).isEqualTo(receipts.manifest());
        assertThat(closure.dataObjects()).isEqualTo(2);
        assertThat(closure.dataMembershipSha256()).isEqualTo(observed.candidate().membershipSha256());
        var retained = new java.util.ArrayList<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>();
        authority.visitAcceptedExactMembers(accepted.reference(), retained::add);
        assertThat(retained).containsExactlyElementsOf(receipts.dataAndMedia());
        // Publication is not permission to reclaim the V269/V281 source owners.
        assertThat(authority.reserveCleanup(reservation)).isEmpty();
        assertThat(authority.verifiedBlobStage(reservation).transaction()).isEqualTo(receipts.transaction());
    }

    private static long fixtureHeadNumber(Fixture fixture, String column) throws Exception {
        if (!fixture.reservation().base().datasetUri().startsWith("oss://")) {
            var head = fixture.authority().load(KEY).orElseThrow();
            return "visible_version".equals(column) ? head.version() : head.rows();
        }
        // Fixture-only assertion of original CAS, not a new connector lookup or storage right.
        try (var connection = fixture.source().getConnection(); var statement = connection.prepareStatement(
                "SELECT visible_version,row_count FROM managed_source_heads WHERE tenant_id=? AND table_id=?")) {
            statement.setString(1, TENANT);
            statement.setString(2, fixture.reservation().base().tableId());
            try (var row = statement.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original fixture source head absent");
                return row.getLong(column);
            }
        }
    }

    private static LanceBlobStageAuthority.ObservedCandidate observeRetiredCandidate(
            Fixture fixture, LanceBlobStageEvidence evidence, LanceBlobStageAuthority.StageGrant grant,
            LanceBlobStageEvidence.StageReceipts receipts, byte[] retirement) throws Exception {
        return observeRetiredCandidate(fixture, evidence, grant, receipts, retirement, Optional.empty());
    }

    private static LanceBlobStageAuthority.ObservedCandidate observeRetiredCandidate(
            Fixture fixture, LanceBlobStageEvidence evidence, LanceBlobStageAuthority.StageGrant grant,
            LanceBlobStageEvidence.StageReceipts receipts, byte[] retirement,
            Optional<org.pangrova.protocol.catalog.LanceBlobAppendParent> parent) throws Exception {
        return observeRetiredCandidate(fixture, evidence, grant, receipts, retirement, parent, Optional.empty());
    }

    private static LanceBlobStageAuthority.ObservedCandidate observeRetiredCandidate(
            Fixture fixture, LanceBlobStageEvidence evidence, LanceBlobStageAuthority.StageGrant grant,
            LanceBlobStageEvidence.StageReceipts receipts, byte[] retirement,
            Optional<org.pangrova.protocol.catalog.LanceBlobAppendParent> parent,
            Optional<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput> media) throws Exception {
        var reservation = fixture.reservation();
        var authority = fixture.authority();
        assertThat(authority.reopenBlobCandidate(reservation)).isEmpty();
        var candidate = evidence.candidate(receipts);
        var selection = LanceBlobCandidateCodec.selection(candidate, grant.expected(), retirement, parent, media);
        var inventory = candidate.inventory();
        var stage = org.pangrova.protocol.v2.LanceBlobStageControlRequest.newBuilder().setCatalog(fixture.catalog())
                .setSecurity(SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal(PRINCIPAL))
                .setExecutionId(reservation.executionId())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(fixture.owner().ownerId())
                        .setOwnerIncarnation(fixture.owner().ownerIncarnation())
                        .setFencingToken(fixture.owner().fencingToken()))
                .setControlEpoch(1).setDeadlineEpochMs(System.currentTimeMillis() + 60000)
                .setInvocationId(grant.invocation().invocationId())
                .setRequestSha256(ByteString.copyFrom(grant.invocation().requestSha256()))
                .setPublicationIntentSha256(ByteString.copyFrom(HexFormat.of().parseHex(reservation.fingerprint())))
                .setDatasetUri(reservation.base().datasetUri()).setExactRevisionScopeSha256(
                        ByteString.copyFrom(HexFormat.of().parseHex(reservation.exactRevisionScopeSha256())))
                .build();
        var request = org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest.newBuilder().setStage(stage)
                .setSelection(selection.wireSelection()).build();
        var target = WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId("00000000-0000-0000-0000-000000000005")
                .setIncarnationId("00000000-0000-0000-0000-000000000006").build();
        var original = LanceBlobCandidateCodec.observerCall(request, target);
        assertThat(authority.reopenBlobCandidateObserver(reservation)).isEmpty();
        try (var connection = fixture.source().getConnection()) {
            assertThat(JdbcLanceBlobStages.originalReadersJoined(connection, reservation)).isFalse();
        }
        var observer = authority.issueBlobCandidateObserver(reservation, original, "https://observer.invalid");
        assertThat(observer.firstDispatch()).isTrue();
        assertThat(observer.invocation().invocationId()).isNotEqualTo(grant.invocation().invocationId());
        assertThat(authority.issueBlobCandidateObserver(reservation, original, "https://observer.invalid")
                .firstDispatch()).isFalse();
        try (var connection = fixture.source().getConnection()) {
            assertThat(JdbcLanceBlobStages.originalReadersJoined(connection, reservation)).isFalse();
        }
        // Deliberate test-only observer evidence: S3 historical receipts have V1 only,
        // OSS exercises immutable storage and replay of V2 metadata and the root-only V3 corroboration.
        var fieldRows = LanceBlobCandidateObserveResult.FieldRows.newBuilder()
                .setFieldId(0).setRowsSha256(ByteString.copyFrom(SCHEMA_BYTES));
        if (reservation.base().datasetUri().startsWith("oss://")) {
            fieldRows.setSegmentSeal(testSegmentSeal(inventory.getRows()));
            fieldRows.setTreeSeal(testTreeSeal(inventory.getRows()));
        }
        var actual = LanceBlobCandidateObserveResult.newBuilder().setSdkJoined(true)
                .setOriginalObserver(original.issue(observer.invocation()).getOriginalObserver())
                .setSelectionSha256(ProtocolChecksums.sha256(selection.wireSelection().toByteArray()).getDigest())
                .setInventorySha256(inventory.getInventorySha256())
                .setPhysicalSchemaSha256(inventory.getPhysicalSchemaSha256())
                .setSemanticSchemaSha256(inventory.getSemanticSchemaSha256())
                .setRows(inventory.getRows()).addFieldRows(fieldRows).build();
        if (inventory.hasProducerSegmentSeal()) {
            var wrongRoot = actual.toBuilder().setFieldRows(0, actual.getFieldRows(0).toBuilder()
                    .setSegmentSeal(testSegmentSeal(inventory.getRows()).toBuilder().setRootSha256(
                            ByteString.copyFrom(HexFormat.of().parseHex("24".repeat(32)))))).build();
            assertThatThrownBy(() -> authority.observeBlobCandidate(reservation, observer.invocation(),
                    original, wrongRoot.toByteArray())).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("differs from its original producer");
            assertThat(authority.reopenBlobCandidate(reservation)).isEmpty();
            try (var connection = fixture.source().getConnection()) {
                assertThat(JdbcLanceBlobStages.originalReadersJoined(connection, reservation)).isFalse();
            }
        }
        if (selection.wireSelection().hasAppendBase()
                && selection.wireSelection().getAppendBase().hasFieldSegmentSeal()) {
            var dropped = actual.toBuilder().setFieldRows(0,
                    actual.getFieldRows(0).toBuilder().clearSegmentSeal()).build();
            assertThatThrownBy(() -> authority.observeBlobCandidate(reservation, observer.invocation(),
                    original, dropped.toByteArray())).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(inventory.hasProducerSegmentSeal()
                            ? "differs from its original producer" : "cannot omit its inherited segment commitment");
            assertThat(authority.reopenBlobCandidate(reservation)).isEmpty();
            try (var connection = fixture.source().getConnection()) {
                assertThat(JdbcLanceBlobStages.originalReadersJoined(connection, reservation)).isFalse();
            }
        }
        if (inventory.hasProducerTreeSeal()) {
            for (var altered : List.of(
                    actual.getFieldRows(0).toBuilder().clearTreeSeal(),
                    actual.getFieldRows(0).toBuilder().setTreeSeal(testTreeSeal(inventory.getRows()).toBuilder()
                            .setRootSha256(ByteString.copyFrom(HexFormat.of().parseHex("25".repeat(32))))))) {
                var rejected = actual.toBuilder().setFieldRows(0, altered).build();
                assertThatThrownBy(() -> authority.observeBlobCandidate(reservation, observer.invocation(),
                        original, rejected.toByteArray())).isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("differs from its original producer");
                assertThat(authority.reopenBlobCandidate(reservation)).isEmpty();
                try (var connection = fixture.source().getConnection()) {
                    assertThat(JdbcLanceBlobStages.originalReadersJoined(connection, reservation)).isFalse();
                }
            }
        }
        var observed = authority.observeBlobCandidate(reservation, observer.invocation(),
                original, actual.toByteArray());
        assertThat(observed.candidate()).isEqualTo(candidate);
        assertThat(observed.observation()).isEqualTo(actual);
        assertThat(observed.observerEndpoint()).isEqualTo("https://observer.invalid");
        assertThat(authority.reopenBlobCandidate(reservation)).contains(observed);
        try (var connection = fixture.source().getConnection()) {
            assertThat(JdbcLanceBlobStages.originalReadersJoined(connection, reservation)).isTrue();
        }
        // Exact original joined replay returns the immutable receipt without a new observer dispatch.
        assertThat(authority.observeBlobCandidate(reservation, observer.invocation(),
                original, actual.toByteArray())).isEqualTo(observed);
        return observed;
    }

    private static byte[] stageInventory(SourcePublicationReservation reservation, UUID transaction) {
        return stageInventory(reservation, transaction, 2);
    }

    private static byte[] stageInventory(SourcePublicationReservation reservation, UUID transaction, long rows) {
        boolean append = reservation.base().version() > 0;
        var members = new java.util.ArrayList<>(List.of(
                stageMember(Member.Role.MEDIA, append ? "_blobs/media-v2" : "_blobs/media", "media"),
                stageMember(Member.Role.MANIFEST, reservation.manifestRelativePath(), "manifest"),
                stageMember(Member.Role.TRANSACTION, "_transactions/" + reservation.base().version()
                        + "-" + transaction + ".txn", "transaction"),
                stageMember(Member.Role.DATA, append ? "data/chunk-v2.lance" : "data/chunk.lance", "data")));
        long totalRows = reservation.base().rows() + rows;
        boolean oss = reservation.base().datasetUri().startsWith("oss://");
        if (oss) {
            var bytes = testSegmentManifest(totalRows);
            String sha = HexFormat.of().formatHex(Sha256Digests.sha256().digest(bytes));
            members.add(stageMember(Member.Role.SEGMENT_MANIFEST,
                    "_pangrova/blob-segments/" + reservation.fingerprint() + "/" + sha + ".bin", bytes));
            members.sort(java.util.Comparator.comparing(Member::getRelativePath));
        }
        var digest = Sha256Digests.sha256();
        digest.update("pangrova.lance.managed-blob.members.v1\0".getBytes(StandardCharsets.UTF_8));
        digest.update(ByteBuffer.allocate(4).putInt(members.size()).array());
        for (var member : members) {
            var bytes = member.getRelativePathBytes();
            digest.update(ByteBuffer.allocate(8).putInt(member.getRoleValue()).putInt(bytes.size()).array());
            digest.update(bytes.asReadOnlyByteBuffer());
            digest.update(ByteBuffer.allocate(8).putLong(member.getSizeBytes()).array());
            digest.update(member.getSha256().asReadOnlyByteBuffer());
        }
        var inventory = LanceBlobStageInventory.newBuilder()
                .setPublicationIntentSha256(ByteString.copyFrom(HexFormat.of().parseHex(reservation.fingerprint())))
                .setTransactionUuid(ByteString.copyFrom(ByteBuffer.allocate(16)
                        .putLong(transaction.getMostSignificantBits()).putLong(transaction.getLeastSignificantBits())
                        .array()))
                .setTimestampNanos(100L).setVersion(reservation.base().version() + 1)
                .setRows(reservation.base().rows() + rows).addBlobFieldIds(0)
                .setTotalBytes(members.stream().mapToLong(Member::getSizeBytes).sum())
                .setInventorySha256(ByteString.copyFrom(digest.digest()))
                .setPhysicalSchemaSha256(ByteString.copyFrom(reservation.base().schemaSha256()))
                .setSemanticSchemaSha256(ByteString.copyFrom(SCHEMA_BYTES))
                .addAllMembers(members);
        // Fixture-only typed sidecar on both original OSS create/append; S3 remains historical V1.
        if (oss) {
            inventory.setProducerSegmentSeal(testSegmentSeal(totalRows));
            inventory.setProducerTreeSeal(testTreeSeal(totalRows));
        }
        return inventory.build().toByteArray();
    }

    private static Member stageMember(Member.Role role, String path, String text) {
        return stageMember(role, path, text.getBytes(StandardCharsets.UTF_8));
    }

    private static Member stageMember(Member.Role role, String path, byte[] bytes) {
        return Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(bytes.length)
                .setSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(bytes))).build();
    }

    private static LanceBlobStageAuthority.StageGrant historicalStage(Fixture fixture,
            LanceBlobStageEvidence.Expected grant, byte[] digest) throws Exception {
        var authority = fixture.authority();
        var reservation = fixture.reservation();
        assertThatThrownBy(() -> authority.issueBlobStage(reservation, grant, "https://worker.invalid", digest))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("New managed Blob stages require");
        assertThat(authority.originalClosureEnrollment(reservation)).isZero();
        assertThat(authority.reopenBlobStage(reservation)).isEmpty();
        LanceBlobStageAuthority.StageGrant seeded;
        try (var c = fixture.source().getConnection()) {
            c.setAutoCommit(false);
            seeded = HistoricalLanceBlobStageFixture.seed(c, DEPLOYMENT, reservation, fixture.owner(), grant,
                    "https://worker.invalid", digest);
            c.commit();
        }
        assertThat(authority.issueBlobStage(reservation, grant, "https://worker.invalid", digest).firstDispatch())
                .isFalse();
        return seeded;
    }

    @Test
    void originalS3ExtentCreationPreflightUsesOnlyTheCurrentRoot() throws Exception {
        exerciseCreationPreflight(MigratedPostgres.create(), false);
    }

    @Test
    void originalOssExtentCreationPreflightUsesOnlyTheCurrentRoot() throws Exception {
        exerciseCreationPreflight(MigratedPostgres.create(), true);
    }

    static void exerciseCreationPreflight(DataSource source, boolean oss) throws Exception {
        var fixture = fixture(true, oss, source);
        var reservation = fixture.reservation();
        var table = reservation.base();
        var name = new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table());
        var scope = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(EXECUTION, TENANT, name);
        var authority = fixture.authority();
        long reservations = count(source, "managed_source_publications");
        var result = authority.originalBlobCreateScope(scope, table);
        assertThat(result.deployment()).isEqualTo(DEPLOYMENT);
        assertThat(result.table().tableId()).isEqualTo(table.tableId());
        assertThat(result.table().version()).isZero();
        assertThat(result.exactRevisionScopeSha256()).isEqualTo(reservation.exactRevisionScopeSha256());
        var wrongOwner = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope("different", TENANT, name);
        assertThatThrownBy(() -> authority.originalBlobCreateScope(wrongOwner, table))
                .isInstanceOf(SecurityException.class);
        var wrongRows = new org.pangrova.connector.api.metadata.SourceTableState(table.key(), table.tableId(),
                table.datasetUri(), table.generation(), table.revision(), 0, 1, table.schemaSha256(), table.payload());
        assertThatThrownBy(() -> authority.originalBlobCreateScope(scope, wrongRows))
                .isInstanceOf(SecurityException.class);
        var stale = new org.pangrova.connector.api.metadata.SourceTableState(table.key(), table.tableId(),
                table.datasetUri(), table.generation(), table.revision() + 1, 0, 0, table.schemaSha256(),
                table.payload());
        assertThatThrownBy(() -> authority.originalBlobCreateScope(scope, stale))
                .isInstanceOf(IllegalStateException.class);
        assertThat(count(source, "managed_source_publications")).isEqualTo(reservations);
        assertThat(authority.originalClosureEnrollment(reservation)).isZero();
        assertThat(authority.reopenExtentBlobStage(reservation)).isEmpty();
    }

    private static Fixture fixture() throws Exception {
        return fixture(false);
    }

    private record OriginalFixture(byte[] allocation, List<byte[]> fragments,
            org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation original) { }

    private static Fixture fixture(boolean originalBlob) throws Exception {
        return fixture(originalBlob, false);
    }

    private static Fixture fixture(boolean originalBlob, boolean oss) throws Exception {
        return fixture(originalBlob, oss, MigratedPostgres.create());
    }

    private static Fixture fixture(boolean originalBlob, boolean oss, DataSource source) throws Exception {
        return fixture(originalBlob, oss, source, 2);
    }

    private static Fixture fixture(boolean originalBlob, boolean oss, DataSource source, int rows) throws Exception {
        provision(source, oss);
        String dataset = oss ? ROOT.replace("s3://", "oss://") : ROOT;
        var owner = new JdbcExecutionAnchorStore(source).tryAcquire(EXECUTION, "coordinator", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(DEPLOYMENT.catalog())
                .setConnectorProvider("lance").setCatalogIncarnationId(DEPLOYMENT.incarnation())
                .setCatalogRevision(DEPLOYMENT.revision())
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        byte[] output = WriteOutputBinding.newBuilder().setLance(LanceWriteBinding.newBuilder()
                .setCatalog(catalog).setDatasetUri(dataset)
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE)
                .setSchemaFenceSha256(checksum(SCHEMA_BYTES))).build().toByteArray();
        var name = new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table());
        var declaration = new WriteDeclarationSnapshot(name, SCHEMA, SCHEMA, false);
        var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(List.of(
                new DeferredAuthorizationScope.TablePermission(name, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        // The Blob fixture uses the real task issuance and write journals.
        var fragments = List.of(new byte[]{1});
        OriginalFixture original = null;
        if (originalBlob) {
            original = originalFixture(source, owner, catalog, dataset, EXECUTION,
                    Optional.empty(), Optional.empty(), false, rows);
            output = original.allocation();
            fragments = original.fragments();
        }
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                EXECUTION, TENANT, DEPLOYMENT.catalog(), KEY.table().toString(), "INSERT", 0, output,
                PRINCIPAL, receipt, null), fragments);
        var entry = new WriteCommitEntry(EXECUTION, DEPLOYMENT.catalog(), KEY.table().toString(),
                WriteCommitState.PENDING, System.currentTimeMillis(), fragments, "INSERT", fingerprint, TENANT,
                PRINCIPAL, receipt, 0, output, fingerprint, owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), null, null, null);
        new JdbcWriteCommitJournal(source).recordIntent(entry);
        var authority = new JdbcManagedSourceCatalog(source, DEPLOYMENT, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) {
                        return List.of();
                    }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) {
                        assertThat(expected).isEmpty();
                    }
                }, (connection, principal, scope) -> {
                    // Fixture permission adapter; real PG tenant/deployment/owner and journal remain active.
                    assertThat(principal).isEqualTo(PRINCIPAL);
                    assertThat(scope.definitionSnapshot().orElseThrow().declaration()).isEqualTo(declaration);
                    return Set.of("fixture-writer");
                });
        org.pangrova.connector.api.metadata.SourceTableState base;
        if (oss) {
            var scope = new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(EXECUTION, TENANT, name);
            var table = new org.pangrova.connector.api.metadata.SourceTableState(KEY, "table-id", dataset,
                    1, 1, 0, 0, SCHEMA_BYTES, new byte[]{1});
            authority.createInitialOssBlobDefinition(
                    scope, table, java.util.Objects.requireNonNull(original).original());
            base = authority.loadInitialOssBlobDefinition(scope).orElseThrow();
            assertThat(base.tableId()).isEqualTo(table.tableId());
            assertThat(base.schemaSha256()).isEqualTo(table.schemaSha256());
        } else {
            base = authority.load(KEY).orElseThrow();
        }
        var reservation = authority.reserve(base, entry.fragments(), entry.commitContext());
        return new Fixture(source, authority, reservation, catalog, owner);
    }

    private static OriginalFixture originalFixture(DataSource source, ExecutionAnchor owner,
            CatalogExecutionBinding catalog, String dataset) {
        return originalFixture(source, owner, catalog, dataset, EXECUTION, Optional.empty());
    }

    private static OriginalFixture originalFixture(DataSource source, ExecutionAnchor owner,
            CatalogExecutionBinding catalog, String dataset, String execution,
            Optional<AcceptedSourceSnapshot> parent) {
        return originalFixture(source, owner, catalog, dataset, execution, parent, Optional.empty());
    }

    private static OriginalFixture originalFixture(DataSource source, ExecutionAnchor owner,
            CatalogExecutionBinding catalog, String dataset, String execution,
            Optional<AcceptedSourceSnapshot> parent,
            Optional<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput> media) {
        return originalFixture(source, owner, catalog, dataset, execution, parent, media, false);
    }

    private static OriginalFixture originalFixture(DataSource source, ExecutionAnchor owner,
            CatalogExecutionBinding catalog, String dataset, String execution,
            Optional<AcceptedSourceSnapshot> parent,
            Optional<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput> media, boolean extent) {
        return originalFixture(source, owner, catalog, dataset, execution, parent, media, extent,
                media.isPresent() ? 1 : 2);
    }

    private static OriginalFixture originalFixture(DataSource source, ExecutionAnchor owner,
            CatalogExecutionBinding catalog, String dataset, String execution,
            Optional<AcceptedSourceSnapshot> parent,
            Optional<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput> media, boolean extent, int rows) {
        return originalFixture(source, owner, catalog, dataset, execution, parent, media, Optional.empty(), extent, rows);
    }

    private static OriginalFixture originalFixture(DataSource source, ExecutionAnchor owner,
            CatalogExecutionBinding catalog, String dataset, String execution,
            Optional<AcceptedSourceSnapshot> parent,
            Optional<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput> media,
            Optional<org.pangrova.protocol.catalog.OriginalRetainedFile> file, boolean extent, int rows) {
        boolean oss = dataset.startsWith("oss://");
        long version = parent.map(AcceptedSourceSnapshot::version).orElse(0L);
        String suffix = execution.equals("fixture-original-extent-successor-publish") ? "-extent-successor-publish"
                : execution.equals("fixture-original-extent-after-publish") ? "-extent-after-publish"
                : extent ? "-extent-successor" : execution.equals("fixture-original-legacy-unissued-abort") ? "-legacy-unissued-abort"
                : parent.isPresent() ? "-append" : "";
        var output = new NativeWriteAllocation(dataset, parent.isPresent() ? NativeWriteOperation.APPEND
                : NativeWriteOperation.CREATE, version, SCHEMA_BYTES,
                "blob-write" + suffix, "_pangrova/write-staging/blob-write" + suffix,
                "blob-generation" + suffix, List.of("payload"));
        var logicalSchema = new Schema(List.of(
                new Field("payload", new FieldType(true, new ArrowType.Struct(), null,
                        Map.of("ARROW:extension:name", "lance.blob.v2")), List.of(
                            new Field("data", FieldType.nullable(new ArrowType.LargeBinary()), List.of()),
                            new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of())))),
                Map.of("lance.blob.managed", "true"));
        var originalInput = OriginalArrowInputAllocationCodec.freeze(output, logicalSchema, rows, 4096, 8192, 2);
        var allocation = OriginalArrowInputAllocationCodec.encode(originalInput);
        var encoded = SerializedConnectorOutputHandle.newBuilder().setPayload(ByteString.copyFromUtf8("fixture output"))
                .addAllWriteColumnNames(output.writeColumnNames());
        encoded.setPayloadChecksum(ProtocolChecksums.sha256(encoded.getPayload()));
        var lance = LanceWriteBinding.newBuilder().setCatalog(catalog).setOutputHandle(encoded)
                .setDatasetUri(dataset).setWriteId(output.writeId()).setGeneration(output.generation())
                .setOperation(parent.isPresent() ? LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                        : LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE).setExpectedReadVersion(version)
                .setSchemaFenceSha256(checksum(SCHEMA_BYTES)).setAllocationStagingPrefix(output.stagingPrefix())
                .setTransactionStagingPrefix(output.stagingPrefix()).addAllWriteColumnNames(output.writeColumnNames())
                .setOriginalInputAllocation(allocation);
        parent.ifPresent(value -> lance.setBaseSnapshot(extent
                ? SourceSnapshotCodec.encodeExtent(value, catalog) : SourceSnapshotCodec.encode(value, catalog)));
        var template = WriteOutputBinding.newBuilder().setLance(lance).build();
        if (media.isPresent()) {
            template = OriginalArrowInputAllocationCodec.attachRetainedMedia(template, media.orElseThrow());
            allocation = template.getLance().getOriginalInputAllocation();
        }
        if (file.isPresent()) {
            template = OriginalArrowInputAllocationCodec.attachRetainedFile(template, file.orElseThrow());
            allocation = template.getLance().getOriginalInputAllocation();
        }
        boolean singleton = media.isPresent() || file.isPresent();
        long retainedBytes = file.map(value -> value.revision().sizeBytes()).orElse(0L);
        var fragments = new java.util.ArrayList<byte[]>();
        var config = new StateJournalConfig("JDBC", null, 100, 16, 24, 1024);
        try (var journal = new JdbcQueryStateJournal(source, config)) {
            // Reverse arrival order, so deterministic cohort order must come from the elected partitions.
            for (int partition : singleton ? List.of(0) : List.of(1, 0)) {
                int taskRows = singleton ? 1 : rows / 2 + (partition == 0 ? rows % 2 : 0);
                var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(execution).setTaskId("blob-" + partition + suffix)
                        .setStageId(file.isPresent() ? 0 : 1).setPartitionId(partition).setPlanEpoch(1)
                        .setControlEpoch(1).setFencingToken(1)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                        .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                                .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                                .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
                var initial = TaskRequest.newBuilder().setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_WRITE)
                        .setProtocol(CanonicalProtocolIdentity.current())
                        .setDeadlineEpochMs(System.currentTimeMillis() + 300_000)
                        .setSecurity(SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal(PRINCIPAL))
                        .setResourceGrant(StageResourceGrant.newBuilder().setSpillBytes(8192 + retainedBytes)
                                .setObjectStoreReadBytes(retainedBytes).setObjectStoreWriteBytes(8192))
                        .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                                .setTargetTable(DEPLOYMENT.catalog() + "." + KEY.table()).setOutputBinding(template)))
                        .build();
                String root = dataset + "/" + NativeWriteBinder.attemptPrefix(output.stagingPrefix(), attempt)
                        + "/original-arrow";
                var scope = oss ? ByteString.copyFrom(HexFormat.of().parseHex(
                        org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                                org.pangrova.protocol.storage.ArtifactStorageAuthorityContract.REVISION_PROFILE,
                                org.pangrova.common.enums.StorageType.OSS, root,
                                "https://oss-cn-hangzhou.aliyuncs.com", "cn-hangzhou", Map.of(),
                                Map.of("path-style-access", "true", "sse-type", "AES256", "sse-kms-key-id", ""))
                                .revisionScopeSha256()))
                        : ProtocolChecksums.sha256(root.getBytes(StandardCharsets.UTF_8)).getDigest();
                var provider = oss ? ExactObjectRevisionRef.Provider.PROVIDER_OSS
                        : ExactObjectRevisionRef.Provider.PROVIDER_S3;
                var storageBuilder = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root)
                        .setRequireS3Version(!oss).setExactRevisionScopeSha256(scope);
                if (oss) storageBuilder.setExactRevisionProvider(provider);
                var storage = storageBuilder.build();
                var request = OriginalArrowInputTaskPlan.bind(initial, allocation, storage);
                var issued = OriginalArrowInputTaskPlan.require(request);
                var allocationDigest = ProtocolChecksums.sha256(issued.toByteArray());
                var physical = new PhysicalWriteIssuance(TENANT, "lance", DEPLOYMENT.catalog(),
                        DEPLOYMENT.incarnation(), DEPLOYMENT.revision(), DEPLOYMENT.catalog() + "." + KEY.table(),
                        HexFormat.of().formatHex(encoded.getPayloadChecksum().getDigest().toByteArray()), version,
                        output.writeId(), output.generation(), issued.getObjectUris(0),
                        HexFormat.of().formatHex(allocationDigest.getDigest().toByteArray()),
                        issued.getObjectUrisList());
                var seal = TaskAdmissionSealRequest.newBuilder().setProtocol(request.getProtocol()).setAttempt(attempt)
                        .setDeadlineEpochMs(request.getDeadlineEpochMs())
                        .setCanonicalRequestChecksum(checksum(CanonicalTaskAdmissionSeals.digest(request))).build();
                var issuance = new TaskIssuance("localhost", 8081, owner.ownerIncarnation(), owner.fencingToken(),
                        seal.toByteArray(), physical);
                journal.appendTaskIssuancesSync(List.of(new TaskStateEvent(
                        JournalEventContext.create(System.currentTimeMillis(), owner.ownerId()), execution,
                        attempt.getTaskId(), "worker", "SCHEDULED", 1, 0, issuance)));
                journal.appendTaskEventSync(new TaskStateEvent(
                        JournalEventContext.create(System.currentTimeMillis(), owner.ownerId()), execution,
                        attempt.getTaskId(), "worker", "FINISHED", 1, 1, null,
                        new TaskStateEvent.ReportAuthority(owner.ownerIncarnation(), owner.fencingToken())));
                String uri = issued.getObjectUris(0);
                var retained = ArtifactObject.newBuilder().setObjectId("original-" + partition).setOpaqueUri(uri)
                        .setChecksum(checksum(SCHEMA_BYTES)).setRowCount(taskRows).setSizeBytes(2048)
                        .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT).setObjectRole("TABULAR_DATA")
                        .setSourceObjectId(attempt.getTaskId())
                        .setExactRevision(ExactObjectRevisionRef.newBuilder().setProvider(provider)
                                .setScopeSha256(scope)
                                .setObjectKey(URI.create(uri).getPath().substring(1))
                                .setVersionId("fixture-input-" + partition).setSizeBytes(2048));
                if (!oss) retained.setS3VersionId("fixture-input-" + partition);
                var fragment = LanceOriginalArrowInputFragment.newBuilder().setContractVersion(1)
                        .setTaskAttempt(attempt).setAllocationSha256(allocationDigest).setIssuedTask(issued)
                        .addObjects(retained).setRowsWritten(taskRows).setInputBytes(2048).build();
                fragments.add(OriginalArrowInputReceiptCodec.require(request, fragment).toByteArray());
            }
        }
        return new OriginalFixture(template.toByteArray(), List.copyOf(fragments), originalInput);
    }

    private static void provision(DataSource source) throws Exception {
        provision(source, false);
    }

    private static void provision(DataSource source, boolean oss) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            if (oss) {
                statement.execute("""
                        INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                        VALUES('source-scope','CONNECTOR','lance','ACTIVE',
                        '{"warehouse":"oss://bucket/warehouse","native.storage.oss.endpoint":
                          "https://oss-cn-hangzhou.aliyuncs.com","native.storage.oss.region":"cn-hangzhou",
                          "native.storage.oss.path-style-access":"true","native.storage.oss.tls-enabled":"true",
                          "native.storage.oss.sse-type":"AES256"}','instance',1)
                        """);
            } else {
                statement.execute("""
                    INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                    VALUES('source-scope','CONNECTOR','lance','ACTIVE',
                    '{"warehouse":"s3://bucket/warehouse","native.storage.s3.endpoint":"https://localhost:9000",
                      "native.storage.s3.region":"us-east-1","native.storage.s3.path-style-access":"true",
                      "native.storage.s3.tls-enabled":"true"}','instance',1)
                    """);
            }
            statement.execute("INSERT INTO managed_source_schemas VALUES ('source-scope','instance','tenant','db')");
            if (!oss) {
                statement.execute("""
                        INSERT INTO managed_source_heads VALUES('source-scope','instance','tenant','db','records',
                        'table-id','s3://bucket/warehouse/table.lance',1,1,0,0,
                            decode(repeat('ab',32),'hex'),decode('01','hex'))
                        """);
            }
        }
        var tenants = new JdbcTenantStore(source);
        tenants.createTenant(new Tenant(TENANT, TENANT, TenantStatus.ACTIVE, null, List.of(), List.of(), null,
                Map.of(), Instant.EPOCH, PRINCIPAL));
        tenants.addUserToTenant(TENANT, PRINCIPAL, TenantRole.MEMBER);
    }

    private static SourceObjectPage page(SourcePublicationReservation reservation) {
        var objects = List.of(new SourceObjectPage.ObjectReference(reservation.manifestRelativePath(), 7,
                        SourceObjectPurpose.SOURCE),
                new SourceObjectPage.ObjectReference("data/chunk.lance", 13, SourceObjectPurpose.SOURCE));
        return new SourceObjectPage(0, "", objects, SourceObjectPage.digest(objects), true);
    }

    private static PreparedSourcePublication publication(Fixture fixture) {
        var reservation = fixture.reservation();
        var candidate = new AcceptedSourceSnapshot(DEPLOYMENT, TENANT, reservation.base().tableId(), 1, ROOT, 1,
                reservation.manifestRelativePath(), SCHEMA_BYTES, SCHEMA_BYTES, 7, "V2",
                reservation.fingerprint(), 1, reservation.exactRevisionScopeSha256());
        var page = page(reservation);
        return new PreparedSourcePublication(candidate, 2, page.objects().size(), page.sha256(), "");
    }

    private static PrepareDistributedWriteResult response(Fixture fixture, PreparedSourcePublication publication,
            SourceObjectPage page, SourcePrepareInvocation invocation) {
        var objectPage = PreparedSourceObjectPage.newBuilder().setPageIndex(page.index())
                .setAfterPath(page.afterPath()).setSha256(checksum(page.sha256())).setIsLast(page.last());
        for (var object : page.objects()) {
            objectPage.addObjects(PreparedSourceObject.newBuilder().setRelativePath(object.relativePath())
                    .setSizeBytes(object.sizeBytes())
                    .setPurpose(org.pangrova.protocol.v2.SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_SOURCE));
        }
        return PrepareDistributedWriteResult.newBuilder()
                .setOutcome(WritePreparationOutcome.WRITE_PREPARATION_OUTCOME_PREPARED)
                .setCommitFingerprint(invocation.fingerprint()).setSdkJoined(true)
                .setInvocationId(invocation.invocationId()).setObjectPage(objectPage)
                .setPublication(org.pangrova.protocol.v2.PreparedSourcePublication.newBuilder()
                        .setCandidate(SourceSnapshotCodec.encode(publication.candidate(), fixture.catalog()))
                        .setRowCount(publication.rows()).setObjectsCount(publication.objectsCount())
                        .setObjectsSha256(checksum(publication.objectsSha256()))).build();
    }

    private static Checksum checksum(byte[] digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(digest)).build();
    }

    private static long count(DataSource source, String table) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var row = statement.executeQuery("SELECT count(*) FROM " + table)) {
            assertThat(row.next()).isTrue();
            return row.getLong(1);
        }
    }

    private record Fixture(DataSource source, JdbcManagedSourceCatalog authority,
            SourcePublicationReservation reservation, CatalogExecutionBinding catalog, ExecutionAnchor owner) { }
}
