package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.query.postgresql.state.JdbcTaskIssuanceTransaction;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.CompactionRunIdentity;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionError;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalAssignment;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.catalog.LanceOrdinaryPlanResult;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Map;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Ordinary real durable page settlement; no qualified Native or provider transfer. */
@Isolated
class JdbcLanceCompactionReservationIntegrationTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("scope", "instance", 1);
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
    private static final byte[] SHA = HexFormat.of().parseHex("ab".repeat(32));
    private static final int REFERENCE_BUDGET = 4096;
    private static final long BYTE_BUDGET = 1048576;
    private static final long WORKING_BYTES = 4096;
    private static final long SECOND_INPUT_BYTES = 1536;
    // Existing registry-only test identity, not a Native capability advertisement.
    private static final String REGISTRY_ONLY_INVENTORY =
            "CjIIAhogRdVbleB2e7KyN0ENsyhXMAxZ2xaezSU0lUC4Od3Gd8giDGFpLW5hdGl2ZS1y"
                    + "MigBMhZtZXRhZGF0YS1yZWdpc3RyeS10ZXN0";
    @TempDir Path directory;

    @Test
    void settledLanceMaintenanceReservesOneVersionUnderOriginalRun() throws Exception {
        verifySettledLanceReservation(MigratedPostgres.create());
    }

    /** Ordinary durable page/receipt fixture; no qualified Native transfer or provider confirmation. */
    static void verifySettledLanceReservation(DataSource source) throws Exception {
        UUID table = UUID.randomUUID();
        UUID runId = UUID.randomUUID();
        String principal = "compaction-user";
        String holder = "compaction-lease";
        var version = LanceCompactionAuthority.version("table-id", 2, 3);
        var run = new ConnectorMaintenanceRun(table, runId, holder, 1, version.token());
        var budget = new CompactionPlan.Budget(2, REFERENCE_BUDGET, 4, BYTE_BUDGET, BYTE_BUDGET, 4, BYTE_BUDGET);
        var plan = new CompactionPlan(run, new TableIdentity("LANCE", "table-id", ROOT,
                HexFormat.of().formatHex(SHA)), version, Sha256Digests.sha256Hex("fixture ordinary plan"), budget);
        var original = createOrdinarySource(source, "https://fixture.invalid");
        var owner = new JdbcExecutionAnchorStore(source)
                .tryAcquire(runId.toString(), "coordinator", "process", Duration.ofMinutes(5)).orElseThrow();
        admitCompaction(source, plan, owner, principal);
        var settlement = settleOriginalPages(source, plan);
        var catalog = catalog(source, owner);
        var base = catalog.snapshot(catalog.load(KEY).orElseThrow());
        assertThat(base.reference().membershipId()).isEqualTo(original.membershipId());
        var admission = new LanceCompactionAuthority.Admission(principal, plan, base);
        CompactionMaintenance.SettlementSource altered = visitor -> settlement.visit(page -> {
            var receipt = page.receipts().get(0);
            var changed = new CompactionStage.Receipt(receipt.identity(), receipt.outputInventorySha256(),
                    receipt.receiptReference(), receipt.outputFiles(), receipt.outputBytes() + 1);
            visitor.accept(new CompactionMaintenance.Settlement(page.page(), List.of(changed)));
        });
        assertThatThrownBy(() -> catalog.reservePublication(admission, altered))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("differs from original receipt");
        var reservation = catalog.reservePublication(admission, visitor -> {
            // Replay checkpoints renew the lease through a separate connection. Fail immediately
            // if publication already holds a conflicting lock instead of waiting for lease expiry.
            try (var connection = source.getConnection();
                    var query = connection.prepareStatement(
                            "SELECT holder_id FROM distributed_lease WHERE lease_key=? FOR UPDATE NOWAIT")) {
                connection.setAutoCommit(false);
                query.setString(1, "table-maintenance:" + table);
                try (var row = query.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getString(1)).isEqualTo(holder);
                }
                connection.commit();
            } catch (SQLException failure) {
                throw new AssertionError("Lease renewal blocked during settlement replay", failure);
            }
            settlement.visit(visitor);
        });
        assertThat(reservation.executionId()).isEqualTo(runId.toString());
        assertThat(reservation.base().version()).isEqualTo(2);
        assertThat(reservation.baseSnapshot().orElseThrow().membershipId()).isEqualTo(original.membershipId());
        var replay = catalog.reservePublication(admission, settlement);
        assertThat(replay.fingerprint()).isEqualTo(reservation.fingerprint());
        assertThat(replay.manifestRelativePath()).isEqualTo(reservation.manifestRelativePath());
        assertThat(catalog.load(KEY).orElseThrow().version()).isEqualTo(2);
        verifyReservation(source, original, owner, reservation);
    }

    @Test
    void exactSettledEmptyLancePlanKeepsTheAcceptedHeadAndCreatesNoPublication() throws Exception {
        verifyEmptyLancePlan(MigratedPostgres.create());
    }

    /** Allows this journal regression to use an independently migrated PostgreSQL topology. */
    static void verifyEmptyLancePlan(DataSource source) throws Exception {
        createOrdinarySource(source, "https://fixture.invalid");
        UUID runId = UUID.randomUUID();
        String principal = "compaction-user";
        var version = LanceCompactionAuthority.version("table-id", 2, 3);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), runId, "compaction-lease", 1, version.token());
        var owner = new JdbcExecutionAnchorStore(source)
                .tryAcquire(runId.toString(), "coordinator", "process", Duration.ofMinutes(5)).orElseThrow();
        CatalogExecutionBinding binding;
        try (var connection = source.getConnection()) {
            binding = originalCatalogBinding(connection);
        }
        var physical = new TableIdentity("LANCE", "table-id", ROOT, HexFormat.of().formatHex(SHA));
        var profile = new LanceOrdinaryRewriteGroup.Profile(64, 4096, 4096, 16, 4, 4096, 0, 4,
                1024, 1024, 4, 64, BYTE_BUDGET, 0);
        var budget = new CompactionPlan.Budget(2, REFERENCE_BUDGET, 4, BYTE_BUDGET,
                profile.nativeBytes(), 4, BYTE_BUDGET);
        var request = new CompactionPlanningRequest(run, KEY, physical, budget, binding,
                originalSecurity(principal), owner.expiresAt().toEpochMilli());
        // Synthetic zero-group SDK observation for the JDBC terminal test; not physical Native evidence.
        var result = new LanceOrdinaryPlanResult(Sha256Digests.sha256Hex("fixture empty ordinary plan"), List.of());
        var plan = result.admission(request);
        admitCompaction(source, plan, owner, principal);
        var catalog = catalog(source, owner);
        var base = catalog.snapshot(catalog.load(KEY).orElseThrow());
        var retained = catalog.openPlanningSource(new LanceCompactionAuthority.PlanningAdmission(request, base));
        assertThat(retained.btreeContributor()).isEmpty();
        var indexed = new LanceCompactionAuthority.PlanningAdmission(request, base, true);
        assertThatThrownBy(() -> catalog.openPlanningSource(indexed))
                .hasMessageContaining("no independently observed BTree");
        verifyPlanningJournal(source, catalog, request, base, retained, profile, owner);
        var prepared = result.prepare(request, retained, profile);
        var empty = prepared.pages().get(0);
        var input = new LanceCompactionAuthority.NoRewrite(new LanceCompactionAuthority.Admission(
                principal, plan, base), request, prepared, empty);
        assertThatThrownBy(() -> catalog.completeNoRewrite(input)).hasMessageContaining("settled empty page");
        var pages = new JdbcCompactionPageAuthority(source);
        var issued = pages.issue(empty).issued();
        assertThat(pages.settleAfterDrains(issued, List.of()).settled()).contains(List.of());
        catalog.completeNoRewrite(input);
        catalog.completeNoRewrite(input);
        assertThat(catalog.load(KEY).orElseThrow().version()).isEqualTo(base.table().version());
        try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                SELECT state,version_after,
                    (SELECT count(*) FROM managed_source_publications WHERE execution_id=r.run_id::text)
                FROM table_control_maintenance_run r WHERE run_id=?
                """)) {
            statement.setObject(1, runId);
            try (var row = statement.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString(1)).isEqualTo("SKIPPED");
                assertThat(row.getString(2)).isEqualTo(run.versionBefore());
                assertThat(row.getLong(3)).isZero();
            }
        }
    }

    private static void verifyPlanningJournal(DataSource source, JdbcManagedSourceCatalog catalog,
            CompactionPlanningRequest request, SourceSnapshot base, LanceCompactionAuthority.StageSource retained,
            LanceOrdinaryRewriteGroup.Profile profile, ExecutionAnchor owner) throws Exception {
        var admission = new LanceCompactionAuthority.PlanningAdmission(request, base);
        var command = org.pangrova.protocol.catalog.LanceRecordedPlanningCommand.from(request, retained, profile);
        var worker = finalWorker("planning-worker");
        assertThatThrownBy(() -> catalog.openAssignedPlanningSource(admission, command, profile,
                worker.workerId(), worker.identity())).hasMessageContaining("No journal issuance");
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId())
                .setTaskId(command.taskId()).setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                        .setFencingToken(owner.fencingToken()))
                .setWorkerExecutionIdentity(worker.identity().toProto()).build();
        var seal = command.seal(attempt, request.deadlineEpochMs());
        var event = new TaskStateEvent(JournalEventContext.create(owner.acquiredAt().toEpochMilli(), owner.ownerId()),
                owner.executionId(), command.taskId(), worker.workerId(), "SCHEDULED", 0, 0,
                new TaskIssuance("worker", 8443, owner.ownerIncarnation(), owner.fencingToken(), seal.toByteArray()));
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            JdbcTaskIssuanceTransaction.append(connection, event);
            connection.commit();
        }
        var original = catalog.openAssignedPlanningSource(admission, command, profile, worker.workerId(),
                worker.identity());
        assertThat(original.seal()).isEqualTo(seal);
        assertThat(original.source().orderedReceipts()).isEqualTo(retained.orderedReceipts());
        var recovered = catalog(source, owner).openAssignedPlanningSource(admission, command, profile,
                worker.workerId(), worker.identity());
        assertThat(recovered.seal().toByteArray()).containsExactly(seal.toByteArray());
        assertThat(recovered.source().orderedReceipts()).isEqualTo(retained.orderedReceipts());
        var restarted = finalWorker(worker.workerId());
        assertThatThrownBy(() -> catalog.openAssignedPlanningSource(admission, command, profile,
                restarted.workerId(), restarted.identity())).hasMessageContaining("exact registered owner");
    }

    @Test
    void maintenanceWorkerOwnsCompleteVerifiedPhysicalInventoryUnderExistingJournal() throws Exception {
        var first = directory.resolve("ordinary-1.lance");
        var second = directory.resolve("ordinary-2.lance");
        Files.writeString(first, "ordinary data file");
        Files.writeString(second, "ordinary second data file");
        verifyPhysicalSlots(MigratedPostgres.create(), directory, List.of(first, second),
                JdbcLanceCompactionReservationIntegrationTest::enrollFixture);
    }

    @Test
    void exactFinalizationAdoptsOneHeadAndReplaysWithoutNewPublication() throws Exception {
        var first = Files.writeString(directory.resolve("compacted-1.lance"), "replacement data");
        var second = Files.writeString(directory.resolve("compacted-2.lance"), "second replacement data");
        verifyPhysicalSlots(MigratedPostgres.create(), directory, List.of(first, second), null, null, null,
                JdbcLanceCompactionReservationIntegrationTest::enrollFixture, true);
    }

    @FunctionalInterface
    interface Enroller {
        void enroll(DataSource source, TaskStateEvent event, TaskRequest request) throws Exception;
    }

    /** Actual provider transfers and original V249 journal, with ordinary local SDK files or test data. */
    static void verifyPhysicalSlots(DataSource source, Path directory, List<Path> physicalData,
            Enroller enroller) throws Exception {
        verifyPhysicalSlots(source, directory, physicalData, null, enroller);
    }

    static void verifyPhysicalSlots(DataSource source, Path directory, List<Path> physicalData, Path sdkResult,
            Enroller enroller) throws Exception {
        verifyPhysicalSlots(source, directory, physicalData, sdkResult, null, null, enroller);
    }

    static void verifyPhysicalSlots(DataSource source, Path directory, List<Path> physicalData, Path sdkResult,
            Path finalManifest, Path finalTransaction, Enroller enroller) throws Exception {
        verifyPhysicalSlots(source, directory, physicalData, sdkResult, finalManifest, finalTransaction,
                enroller, false);
    }

    private static void verifyPhysicalSlots(DataSource source, Path directory, List<Path> physicalData, Path sdkResult,
            Path finalManifest, Path finalTransaction, Enroller enroller, boolean adopt) throws Exception {
        var providerDirectory = Files.createDirectory(directory.resolve("stage-provider"));
        try (var fixture = new S3VersionedMultipartFixture(providerDirectory, "bucket", "");
                var ignored = fixture.trustInIsolatedJvm();
                var stores = new S3ObjectStoreAccessorProvider(
                        StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")))) {
            var original = createOrdinarySource(source, fixture.endpoint());
            var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, ROOT,
                    fixture.endpoint(), "us-east-1", Map.of(), Map.of("path-style-access", "true"));
            assertThat(original.exactRevisionScopeSha256()).isEqualTo(location.revisionScopeSha256());
            var runId = UUID.randomUUID();
            var version = LanceCompactionAuthority.version("table-id", 2, 3);
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), runId, "compaction-lease", 1, version.token());
            var plan = new CompactionPlan(run, new TableIdentity("LANCE", "table-id", ROOT,
                    HexFormat.of().formatHex(SHA)), version, Sha256Digests.sha256Hex("original stage"),
                    new CompactionPlan.Budget(2, REFERENCE_BUDGET, 4, BYTE_BUDGET,
                            adopt ? 12 * BYTE_BUDGET : BYTE_BUDGET, 4, BYTE_BUDGET));
            var owner = new JdbcExecutionAnchorStore(source)
                    .tryAcquire(runId.toString(), "coordinator", "process", Duration.ofMinutes(5)).orElseThrow();
            var principal = "compaction-user";
            admitCompaction(source, plan, owner, principal);
            var inputDigest = Sha256Digests.sha256Hex("inputs");
            var profile = new LanceOrdinaryRewriteGroup.Profile(64, 4096, 4096, 16, 4, 4096, 0, 4,
                    1024, 1024, 4, 64, BYTE_BUDGET, 0);
            var frozenGroup = new LanceOrdinaryRewriteGroup(HexFormat.of().formatHex(original.manifestSha256()),
                    plan.fingerprint(), 0, Sha256Digests.sha256Hex("fixture SDK task"), inputDigest,
                    2, 1024, 4, profile);
            var group = new CompactionPlan.Group(0, new CompactionPlan.Scope(Sha256Digests.sha256Hex("layout"),
                    Sha256Digests.sha256Hex("partition"), OptionalInt.empty()), inputDigest,
                    frozenGroup.inputReference(), 2, 1024, WORKING_BYTES);
            var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan), List.of(group), Optional.empty());
            var pages = new JdbcCompactionPageAuthority(source);
            var plannedSource = openAndSealOriginalPlan(source, owner, principal, plan, page, pages);
            var issued = pages.issue(page).issued();
            var stage = issueWorker(source, owner, issued.attempts().get(0), principal, enroller);
            var loss = new LostObjectCommit();
            var catalog = catalog(loss.wrap(source), owner);
            var base = catalog.snapshot(catalog.load(KEY).orElseThrow());
            var admission = new LanceCompactionAuthority.Admission(principal, plan, base);
            var stageRequest = CompactionStageRequest.admitted(stage.request());
            var opened = catalog.openStage(admission, stageRequest);
            assertThat(opened.source().accepted()).isEqualTo(plannedSource.accepted());
            assertThat(opened.source().orderedReceipts()).isEqualTo(plannedSource.orderedReceipts());
            assertThat(opened.source().completeMembershipSha256())
                    .isEqualTo(plannedSource.completeMembershipSha256());
            verifyCompleteStageSource(opened.source(), catalog(source, owner).openStage(admission, stageRequest).source(),
                    catalog.acceptedExactClosure(base.reference()).orElseThrow(), stageRequest, original);
            var session = opened.objects();
            var inventory = physicalInventory(directory, physicalData, sdkResult, issued.attempts().get(0).attemptId());
            var slots = session.reserveAll(inventory.stream().map(PhysicalOutput::output).toList());
            var replay = session.reserveAll(inventory.stream().map(PhysicalOutput::output).toList());
            assertThat(replay).isEqualTo(slots);
            var accessor = stores.accessor(location.profile());
            for (var row : slots) {
                var file = inventory.stream().filter(value -> value.output().equals(row.slot().output()))
                        .findFirst().orElseThrow();
                var relative = row.slot().output().uri().substring(ROOT.length() + 1);
                try (var input = java.nio.channels.FileChannel.open(file.path(), StandardOpenOption.READ)) {
                    var verified = ReservedObjectTransfer.submitPrepared(accessor, location, relative,
                            new StageTransfer(session, row.slot(), loss), input, "application/octet-stream");
                    assertThat(verified.sha256()).isEqualTo(file.output().sha256());
                    assertThat(verified.revision()).isEqualTo(session.acknowledged(row.slot()));
                }
            }
            assertThat(loss.commits).isEqualTo(slots.size());
            var verified = session.verifiedOutputs();
            assertThat(verified).hasSize(inventory.size());
            assertThat(session.reserveAll(inventory.stream().map(PhysicalOutput::output).toList()))
                    .allSatisfy(row -> assertThat(row.state().name()).isEqualTo("VERIFIED"));
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
            var membership = CatalogObjectMembership.verifyExact(scope, verified.stream()
                    .map(v -> new CatalogObjectMembership.Required(v.uri(), v.revision().sizeBytes())).iterator(),
                    verified.iterator());
            var resultUri = LanceCompactionAuthority.stageResultUri(ROOT, issued.attempts().get(0).attemptId());
            var manifest = verified.stream().filter(v -> v.uri().equals(resultUri))
                    .findFirst().orElseThrow();
            String reference = MaintenanceStageObjectAuthority.resultReference(manifest);
            var receipt = new CompactionStage.Receipt(issued.attempts().get(0).identity(), membership.digest(scope),
                    reference, verified.size(), verified.stream().mapToLong(v -> v.revision().sizeBytes()).sum());
            retainOriginalResultAndDrain(source, stage, owner, receipt);
            var settled = pages.settleAfterDrains(issued, List.of(receipt));
            assertThat(settled.settled()).contains(List.of(receipt));
            var reopenedCatalog = catalog(source, owner);
            var reopened = reopenedCatalog.reopenSettledStageObjects(admission, page.cursor().ordinal(), receipt);
            assertThat(reopened.receipt()).isEqualTo(receipt);
            assertThat(reopened.result()).isEqualTo(manifest);
            assertThat(reopened.data()).containsExactlyElementsOf(verified.stream()
                    .filter(v -> !v.uri().equals(resultUri)).toList());
            // A fresh provider owner reopens the exact historical versions after the original
            // stage has independently drained; no latest/list selection or re-submission.
            try (var freshStores = new S3ObjectStoreAccessorProvider(
                    StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")))) {
                var fresh = freshStores.accessor(location.profile());
                verifyReopenedBytes(fresh, location, reopened.result());
                for (var object : reopened.data()) verifyReopenedBytes(fresh, location, object);
            }
            CompactionMaintenance.SettlementSource results = visitor ->
                    visitor.accept(new CompactionMaintenance.Settlement(page, settled.settled().orElseThrow()));
            var reservation = reopenedCatalog.reserveVerifiedPublication(admission, results);
            var publicationReplay = catalog(source, owner).reserveVerifiedPublication(admission, results);
            assertThat(publicationReplay.fingerprint()).isEqualTo(reservation.fingerprint());
            assertThat(publicationReplay.manifestRelativePath()).isEqualTo(reservation.manifestRelativePath());
            assertThat(reservation.base().version()).isEqualTo(2);
            assertThat(catalog.load(KEY).orElseThrow().version()).isEqualTo(2);
            verifyPhysicalRows(source, stage, verified, reservation);
            var finalMetadata = verifyFinalMetadata(source, owner, admission, results, reservation, accessor, location,
                    directory, finalManifest, finalTransaction);
            if (adopt) {
                verifyFinalizationAdoption(source, owner, admission, results, reservation, reopened, finalMetadata);
            }
        }
    }

    private static LanceCompactionAuthority.FinalMetadataReceipts verifyFinalMetadata(
            DataSource source, ExecutionAnchor owner,
            LanceCompactionAuthority.Admission admission, CompactionMaintenance.SettlementSource results,
            SourcePublicationReservation reservation, ObjectStoreAccessor accessor, ObjectLocation location,
            Path directory, Path manifest, Path transaction) throws Exception {
        var publication = catalog(source, owner).openPublicationObjects(admission, results);
        assertThat(publication.reservation().fingerprint()).isEqualTo(reservation.fingerprint());
        assertThat(publication.transactionId()).isEqualTo(admission.plan().run().runId());
        if (manifest == null) {
            manifest = directory.resolve("final-manifest-fixture");
            Files.writeString(manifest, "ordinary candidate metadata fixture");
        }
        if (transaction == null) {
            transaction = directory.resolve("final-transaction-fixture");
            Files.writeString(transaction, "ordinary candidate transaction fixture");
        }
        var inventory = List.of(finalOutput(manifest, reservation.manifestRelativePath()),
                finalOutput(transaction, LanceCompactionAuthority.transactionRelativePath(reservation)));
        var outputs = inventory.stream().map(PhysicalOutput::output).toList();
        var slots = publication.objects().reserveAll(outputs);
        assertThat(slots).hasSize(2);
        for (var slot : slots) {
            var file = inventory.stream().filter(value -> value.output().equals(slot.slot().output()))
                    .findFirst().orElseThrow();
            try (var input = java.nio.channels.FileChannel.open(file.path(), StandardOpenOption.READ)) {
                var verified = ReservedObjectTransfer.submitPrepared(accessor, location,
                        file.output().uri().substring(ROOT.length() + 1),
                        new StageTransfer(publication.objects(), slot.slot()), input, "application/octet-stream");
                assertThat(verified.sha256()).isEqualTo(file.output().sha256());
            }
        }
        var exact = publication.objects().verifiedOutputs();
        var replay = catalog(source, owner).openPublicationObjects(admission, results);
        assertThat(replay.transactionId()).isEqualTo(publication.transactionId());
        assertThat(replay.startedAt()).isEqualTo(publication.startedAt());
        assertThat(replay.identity()).isEqualTo(publication.identity());
        assertThat(replay.reservation().fingerprint()).isEqualTo(reservation.fingerprint());
        assertThat(replay.reopenOriginalOutputs()).hasSize(2).allSatisfy(row ->
                assertThat(row.state().name()).isEqualTo("VERIFIED"));
        assertThat(replay.objects().reserveAll(outputs)).allSatisfy(row ->
                assertThat(row.state().name()).isEqualTo("VERIFIED"));
        assertThat(replay.objects().verifiedOutputs()).containsExactlyElementsOf(exact);
        var manifestReceipt = exact.stream().filter(receipt -> receipt.uri().equals(replay.identity().manifestUri()))
                .findFirst().orElseThrow();
        var transactionReceipt = exact.stream()
                .filter(receipt -> receipt.uri().equals(replay.identity().transactionUri())).findFirst().orElseThrow();
        var paired = replay.verifyMetadata(manifestReceipt, transactionReceipt);
        assertThat(paired.manifest()).isEqualTo(manifestReceipt);
        assertThat(paired.transaction()).isEqualTo(transactionReceipt);
        try (var freshStores = new S3ObjectStoreAccessorProvider(
                StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")))) {
            var fresh = freshStores.accessor(location.profile());
            for (var object : exact) verifyReopenedBytes(fresh, location, object);
        }
        assertThat(catalog(source, owner).load(KEY).orElseThrow().version()).isEqualTo(2);
        try (var c = source.getConnection(); var query = c.prepareStatement("""
                SELECT count(*) FROM iceberg_object_owners o JOIN write_commit_reserved_objects s USING(fingerprint)
                WHERE o.maintenance_publication_fingerprint=? AND o.maintenance_issuance_event IS NULL
                    AND s.state='VERIFIED'
                """)) {
            query.setString(1, reservation.fingerprint());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getInt(1)).isEqualTo(2);
            }
        }
        return paired;
    }

    private static void verifyOriginalFinalizationLocator(JdbcManagedSourceCatalog catalog,
            LanceCompactionAuthority.FinalizationDispatch dispatch, LanceCompactionFinalWorkerLease.Target worker,
            LanceCompactionFinalCommand locator, SourcePrepareInvocation issued) {
        assertThat(catalog.reopenFinalization(dispatch, locator, worker.workerId(), worker.identity()).invocation())
                .usingRecursiveComparison().isEqualTo(issued);
        var other = new LanceCompactionFinalCommand(locator.version(), locator.role(), locator.run(),
                locator.intentSha256(), "9".repeat(32), locator.requestSha256());
        assertThatThrownBy(() -> catalog.reopenFinalization(dispatch, other, worker.workerId(), worker.identity()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original issuance");
    }

    /** Tests real JDBC state with a deliberately synthetic Native response and verified provider fixture bytes. */
    private static void verifyFinalizationAdoption(DataSource source, ExecutionAnchor owner,
            LanceCompactionAuthority.Admission admission, CompactionMaintenance.SettlementSource settlements,
            SourcePublicationReservation reservation, MaintenanceStageObjectAuthority.Settled output,
            LanceCompactionAuthority.FinalMetadataReceipts metadata) throws Exception {
        var catalog = catalog(source, owner);
        var plan = admission.plan();
        CatalogExecutionBinding binding;
        try (var connection = source.getConnection()) {
            binding = originalCatalogBinding(connection);
        }
        var request = new CompactionPlanningRequest(plan.run(), KEY, plan.table(), plan.budget(), binding,
                originalSecurity(admission.principal()), owner.expiresAt().toEpochMilli());
        var profile = new LanceOrdinaryRewriteGroup.Profile(64, 4096, 4096, 16, 4, 4096, 0, 4,
                1024, 1024, 4, 64, BYTE_BUDGET, 0);
        var producer = finalWorker("producer");
        var observer = finalWorker("observer");
        var produceLease = new LanceCompactionFinalWorkerLease(owner, 1, request.deadlineEpochMs(), producer, observer,
                LanceFinalizationRole.PRODUCER, BYTE_BUDGET, 12 * BYTE_BUDGET);
        var observeLease = new LanceCompactionFinalWorkerLease(owner, 1, request.deadlineEpochMs(), producer, observer,
                LanceFinalizationRole.OBSERVER, BYTE_BUDGET, 12 * BYTE_BUDGET);
        var produce = new LanceCompactionAuthority.FinalizationDispatch(admission, reservation, request, profile,
                produceLease, URI.create("https://producer.invalid:8443" + LanceCompactionFinalCommand.PATH), Optional.empty());
        var observe = new LanceCompactionAuthority.FinalizationDispatch(admission, reservation, request, profile,
                observeLease, URI.create("https://observer.invalid:8443" + LanceCompactionFinalCommand.PATH), Optional.of(produceLease));
        var roles = new LanceCompactionFinalAssignment(produceLease, produce.privateEndpoint(),
                observeLease, observe.privateEndpoint());
        assertThat(catalog.finalAssignment(admission, reservation, request, Optional.empty())).isEmpty();
        assertThat(catalog.finalAssignment(admission, reservation, request, Optional.of(roles))).contains(roles);
        assertThat(catalog.finalAssignment(admission, reservation, request, Optional.empty())).contains(roles);
        var changed = new LanceCompactionFinalAssignment(produceLease, produce.privateEndpoint(), observeLease,
                URI.create("https://other.invalid:8443" + LanceCompactionFinalCommand.PATH));
        assertThatThrownBy(() -> catalog.finalAssignment(admission, reservation, request, Optional.of(changed)))
                .hasMessageContaining("Cannot replace the original Lance final role assignment");
        assertThatThrownBy(() -> catalog.issueFinalization(observe)).hasMessageContaining("joined producer");
        var issued = catalog.issueFinalization(produce).invocation();
        assertThat(catalog.issueFinalization(produce).invocation().invocationId()).isEqualTo(issued.invocationId());
        assertThat(catalog.reopenFinalization(produce, issued, producer.workerId(), producer.identity())
                .joinedSha256()).isEmpty();
        assertThatThrownBy(() -> catalog.reopenFinalization(produce, issued, observer.workerId(), observer.identity()))
                .hasMessageContaining("Worker incarnation");
        var producerLocator = LanceCompactionFinalCommand.from(produceLease.role(), issued);
        verifyOriginalFinalizationLocator(catalog, produce, producer, producerLocator, issued);
        var producerReply = finalReply(issued, producer, new LanceCompactionFinalJoin.Frozen(
                finalObject(metadata.manifest()), finalObject(metadata.transaction())));
        assertThat(catalog.joinFinalization(produce, producerReply, producer.workerId(), producer.identity())
                .joinedSha256()).isPresent();
        assertThatThrownBy(() -> catalog.reopenFinalization(produce, issued, producer.workerId(), producer.identity()))
                .hasMessageContaining("already joined");
        var observedInvocation = catalog.issueFinalization(observe).invocation();
        assertThat(catalog.reopenFinalization(observe, observedInvocation, observer.workerId(), observer.identity())
                .joinedSha256()).isEmpty();
        var baseline = admission.source().table();
        var generated = output.data().stream()
                .map(receipt -> new CatalogObjectMembership.Required(receipt.uri(), receipt.revision().sizeBytes()))
                .sorted(java.util.Comparator.comparing(CatalogObjectMembership.Required::uri)).toList();
        var observed = new LanceCompactionVerifiedClosure.Observed(baseline.version() + 1, baseline.rows(), 1,
                HexFormat.of().formatHex(admission.source().reference().manifestSha256()),
                HexFormat.of().formatHex(baseline.schemaSha256()), metadata.manifest().sha256(),
                metadata.transaction().sha256(), List.of(), generated);
        var reply = finalReply(observedInvocation, observer, new LanceCompactionFinalJoin.Observation(observed));
        assertThatThrownBy(() -> catalog.joinFinalization(observe, reply, observer.workerId(), observer.identity()))
                .hasMessageContaining("joins only with publication");
        assertThat(catalog.reopenFinalObservation(observe, observedInvocation, settlements)).isEmpty();
        var observerDrain = journalObserverRelease(source, observeLease, observedInvocation);
        var runs = new JdbcTableControlMaintenanceStore(source);
        var publicRun = runs.findRun(plan.run().runId()).orElseThrow();
        catalog.retainFinalObservation(observe, observedInvocation, settlements, reply, observer.workerId(),
                observer.identity(), observerDrain);
        catalog.retainFinalObservation(observe, observedInvocation, settlements, reply, observer.workerId(),
                observer.identity(), observerDrain);
        assertThat(catalog.reopenFinalObservation(observe, observedInvocation, settlements)).contains(reply);
        assertThat(runs.findRun(plan.run().runId())).contains(publicRun);
        assertThat(catalog.reopenFinalization(observe, observedInvocation, observer.workerId(), observer.identity())
                .joinedSha256()).isEmpty();
        var stale = new LanceCompactionAuthority.FinalizationAdoption(observe, settlements, reply,
                observer.workerId(), observer.identity(), baseline);
        assertThatThrownBy(() -> catalog.adoptFinalization(stale)).hasMessageContaining("replacement differs");
        assertThat(catalog.reopenFinalization(observe, observedInvocation, observer.workerId(), observer.identity())
                .joinedSha256()).isEmpty();
        assertThat(catalog.load(KEY).orElseThrow().version()).isEqualTo(baseline.version());
        var restartedCatalog = catalog(source, owner);
        assertThat(restartedCatalog.finalAssignment(admission, reservation, request, Optional.empty())).contains(roles);
        var recovered = restartedCatalog.reopenFinalObservation(observe, observedInvocation, settlements).orElseThrow();
        assertThat(recovered).isEqualTo(reply);
        var next = new SourceTableState(baseline.key(), baseline.tableId(), baseline.datasetUri(),
                baseline.generation(), baseline.revision() + 1, baseline.version() + 1, baseline.rows(), baseline.schemaSha256(),
                new byte[]{2});
        var adoption = new LanceCompactionAuthority.FinalizationAdoption(observe, settlements, recovered,
                observer.workerId(), observer.identity(), next);
        var accepted = restartedCatalog.adoptFinalization(adoption);
        assertThat(accepted.reference().membershipId()).isEqualTo(reservation.fingerprint());
        assertThat(catalog.adoptFinalization(adoption).reference().membershipId()).isEqualTo(reservation.fingerprint());
        assertThat(catalog.load(KEY).orElseThrow().version()).isEqualTo(next.version());
        assertThat(catalog.acceptedExactClosure(accepted.reference()).orElseThrow().dataObjects())
                .isEqualTo(generated.size());
        var replaced = catalog.acceptedExactClosure(admission.source().reference()).orElseThrow().dataObjects();
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT details->>'compaction_publication_metrics_version',
                       details->>'compaction_publication_input_files',details->>'compaction_publication_output_files'
                FROM table_control_maintenance_run WHERE run_id=? AND state='SUCCEEDED'
                """)) {
            query.setObject(1, plan.run().runId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString(1)).isEqualTo("1");
                assertThat(row.getLong(2)).isEqualTo(replaced);
                assertThat(row.getLong(3)).isEqualTo(generated.size());
            }
        }
    }

    private static LanceCompactionAuthority.FinalObserverDrain journalObserverRelease(DataSource source,
            LanceCompactionFinalWorkerLease lease, SourcePrepareInvocation issued) {
        var locator = LanceCompactionFinalCommand.from(lease.role(), issued);
        var owner = lease.owner();
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId())
                .setTaskId(locator.taskId()).setControlEpoch(lease.controlEpoch()).setPlanEpoch(1).setFencingToken(1)
                .setWorkerExecutionIdentity(lease.target().identity().toProto())
                .setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken())).build();
        var seal = locator.seal(attempt, lease);
        var issuance = new TaskIssuance("observer.invalid", 8443, owner.ownerIncarnation(), owner.fencingToken(),
                seal.toByteArray(), null, null,
                new TaskIssuance.DrainIdentity(Sha256Digests.sha256Hex(attempt.toByteArray()), false));
        var event = new TaskStateEvent(new JournalEventContext(UUID.randomUUID(), owner.acquiredAt().toEpochMilli(),
                owner.ownerId()), owner.executionId(), attempt.getTaskId(), lease.target().workerId(),
                "SCHEDULED", attempt.getStageId(), 0, issuance);
        try (var journal = new JdbcQueryStateJournal(source,
                new StateJournalConfig("JDBC", null, 50, 20, 24, 50_000))) {
            journal.appendTaskIssuancesSync(List.of(event));
        }
        // This test supplies the original canonical lifecycle receipt without claiming real Native execution.
        var release = TaskReport.newBuilder().setAttempt(attempt).setState(TaskState.TASK_STATE_CANCELLED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setError(ExecutionError.newBuilder().setErrorClass(ErrorClass.ERROR_CLASS_CANCELLED)
                                .setCode(LanceCompactionFinalCommand.JOINED_CODE)
                                .setFailedComponent("lance-finalization")
                                .setMessage("Original observer released")).build();
        return new LanceCompactionAuthority.FinalObserverDrain(seal, release);
    }

    private static LanceCompactionFinalWorkerLease.Target finalWorker(String name) {
        return new LanceCompactionFinalWorkerLease.Target(name,
                new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                        UUID.randomUUID().toString(), UUID.randomUUID().toString()));
    }

    private static LanceCompactionFinalJoin.Metadata finalObject(CatalogObjectMembership.ExactReceipt receipt) {
        return new LanceCompactionFinalJoin.Metadata(receipt.uri(), receipt.revision().sizeBytes(), receipt.sha256());
    }

    private static LanceCompactionFinalJoin finalReply(
            org.pangrova.connector.api.metadata.SourcePrepareInvocation invocation,
            LanceCompactionFinalWorkerLease.Target worker, LanceCompactionFinalJoin.Outcome result) {
        return new LanceCompactionFinalJoin(invocation.invocationId(),
                HexFormat.of().formatHex(invocation.requestSha256()), worker,
                new LanceCompactionFinalJoin.PhysicalReads(128, 128, 2, 1, 0), result);
    }

    private static PhysicalOutput finalOutput(Path file, String relative) throws Exception {
        return new PhysicalOutput(file, new MaintenanceStageObjectAuthority.Output(
                ROOT + "/" + relative, Files.size(file), contentDigest(file)));
    }

    private static void verifyReopenedBytes(ObjectStoreAccessor store, ObjectLocation location,
            CatalogObjectMembership.ExactReceipt member) throws Exception {
        var digest = Sha256Digests.sha256();
        var revision = member.revision();
        store.statRevision(location, revision);
        long position = 0;
        while (position < revision.sizeBytes()) {
            int length = (int) Math.min(4096, revision.sizeBytes() - position);
            try (var input = store.openRevisionRange(location, revision, position, length)) {
                byte[] chunk = input.readNBytes(length);
                assertThat(chunk).hasSize(length);
                assertThat(input.read()).isEqualTo(-1);
                digest.update(chunk);
            }
            position += length;
        }
        assertThat(HexFormat.of().formatHex(digest.digest())).isEqualTo(member.sha256());
    }

    private record PhysicalOutput(Path path, MaintenanceStageObjectAuthority.Output output) {}

    private static void verifyCompleteStageSource(LanceCompactionAuthority.StageSource originalSource,
            LanceCompactionAuthority.StageSource independentSource,
            org.pangrova.protocol.catalog.AcceptedSourceClosure sourceClosure,
            CompactionStageRequest stageRequest, AcceptedSourceSnapshot original) {
        assertThat(originalSource.accepted().getCatalog()).isEqualTo(stageRequest.catalogBinding());
        assertThat(originalSource.accepted().getMembershipId()).isEqualTo(original.membershipId());
        assertThat(originalSource.completeMembershipSha256()).isEqualTo(sourceClosure.dataMembershipSha256());
        assertThat(originalSource.orderedReceipts()).extracting(LanceReadObjectReceipt::getRelativePath)
                .containsExactly(original.manifestRelativePath(), "data/a-initial.lance", "data/b-appended.lance");
        assertThat(originalSource.orderedReceipts().stream().skip(1).map(v -> v.getRevision().getVersionId()))
                .containsExactly("fixture-data-initial", "fixture-data-appended");
        assertThat(independentSource.accepted()).isEqualTo(originalSource.accepted());
        assertThat(independentSource.orderedReceipts()).isEqualTo(originalSource.orderedReceipts());
        assertThat(independentSource.completeMembershipSha256()).isEqualTo(originalSource.completeMembershipSha256());
    }

    private static List<PhysicalOutput> physicalInventory(Path directory, List<Path> files, Path sdkResult, UUID attempt)
            throws Exception {
        var results = new ArrayList<PhysicalOutput>();
        for (var file : files) {
            String uri = ROOT + "/data/" + file.getFileName();
            results.add(new PhysicalOutput(file,
                    new MaintenanceStageObjectAuthority.Output(uri, Files.size(file), contentDigest(file))));
        }
        // SDK-specific metadata references are a physical immutable object, not a growing PG task JSON.
        Path manifest = sdkResult;
        if (manifest == null) {
            manifest = directory.resolve("original-stage-fixture.rewrite");
            Files.writeString(manifest, CanonicalJsonMapper.writeValueAsStringUnchecked(results.stream()
                    .map(PhysicalOutput::output).toList()));
        }
        results.add(new PhysicalOutput(manifest, new MaintenanceStageObjectAuthority.Output(
                LanceCompactionAuthority.stageResultUri(ROOT, attempt), Files.size(manifest), contentDigest(manifest))));
        return List.copyOf(results);
    }

    private static String contentDigest(Path file) throws Exception {
        var digest = Sha256Digests.sha256();
        try (InputStream input = Files.newInputStream(file)) {
            byte[] window = new byte[REFERENCE_BUDGET];
            for (int n; (n = input.read(window)) != -1;) digest.update(window, 0, n);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Lose only the reply to the actual acknowledgement commit, after PostgreSQL made it durable. */
    private static final class LostObjectCommit {
        private boolean armed;
        private int commits;

        DataSource wrap(DataSource data) {
            return DataSource.class.cast(java.lang.reflect.Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                    new Class<?>[]{DataSource.class}, (proxy, method, args) -> {
                        Object result = invoke(data, method, args);
                        return result instanceof Connection connection ? wrapConnection(connection) : result;
                    }));
        }

        private Connection wrapConnection(Connection connection) {
            return Connection.class.cast(java.lang.reflect.Proxy.newProxyInstance(Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                        Object result = invoke(connection, method, args);
                        if (armed && method.getName().equals("commit")) {
                            armed = false;
                            commits++;
                            throw new SQLException("Lost maintenance acknowledgement after commit", "08006");
                        }
                        return result;
                    }));
        }

        private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(target, args);
            } catch (java.lang.reflect.InvocationTargetException failure) {
                throw failure.getCause();
            }
        }
    }

    private record StageTransfer(MaintenanceStageObjectAuthority.Session session,
            MaintenanceStageObjectAuthority.Slot slot, LostObjectCommit loss)
            implements ReservedObjectTransfer.OriginalReservation {
        StageTransfer(MaintenanceStageObjectAuthority.Session session, MaintenanceStageObjectAuthority.Slot slot) {
            this(session, slot, null);
        }
        @Override public ReservedObjectTransfer.Intent intent() {
            return new ReservedObjectTransfer.Intent(slot.target(), slot.output().sha256());
        }
        @Override public void requireCurrent() { session.requireActive(); }
        @Override public void start() { session.start(slot); }
        @Override public void acknowledge(ExactObjectRevision original) {
            if (loss != null) loss.armed = true;
            session.acknowledge(slot, original);
        }
        @Override public ExactObjectRevision acknowledged() { return session.acknowledged(slot); }
        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision original, String digest) {
            var receipt = session.confirm(slot, original, digest);
            return new ReservedObjectTransfer.Verified(receipt.revision(), receipt.sha256());
        }
    }

    private record IssuedStage(TaskStateEvent event, TaskRequest request) {}

    private static LanceCompactionAuthority.StageSource openAndSealOriginalPlan(DataSource source,
            ExecutionAnchor owner, String principal, CompactionPlan plan, CompactionPlanPage page,
            JdbcCompactionPageAuthority pages) throws Exception {
        var planningCatalog = catalog(source, owner);
        var planningBase = planningCatalog.snapshot(planningCatalog.load(KEY).orElseThrow());
        CatalogExecutionBinding planningBinding;
        try (var connection = source.getConnection()) {
            planningBinding = originalCatalogBinding(connection);
        }
        var planning = new CompactionPlanningRequest(plan.run(), KEY, plan.table(), plan.budget(), planningBinding,
                originalSecurity(principal), owner.expiresAt().toEpochMilli());
        var planningAdmission = new LanceCompactionAuthority.PlanningAdmission(planning, planningBase);
        var plannedSource = planningCatalog.openPlanningSource(planningAdmission);
        assertThat(plannedSource.orderedReceipts()).hasSize(3);
        var durablePlan = pages.planPreparation(plan).orElseThrow();
        durablePlan.append(page);
        assertThat(durablePlan.sealed()).isTrue();
        assertThat(durablePlan.page(page.cursor())).isEqualTo(page);
        return plannedSource;
    }

    private static CatalogExecutionBinding originalCatalogBinding(Connection c) throws SQLException {
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(c, DEPLOYMENT);
        return CatalogExecutionBinding.newBuilder().setCatalogName(DEPLOYMENT.catalog())
                .setCatalogIncarnationId(DEPLOYMENT.incarnation()).setCatalogRevision(DEPLOYMENT.revision())
                .setConnectorProvider(declaration.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
    }

    private static SecurityContext originalSecurity(String principal) {
        return SecurityContext.newBuilder().setTenantId(KEY.tenant()).setPrincipal(principal).build();
    }

    private static IssuedStage issueWorker(DataSource source, ExecutionAnchor owner, CompactionStage.Attempt attempt,
            String principal, Enroller enroller) throws Exception {
        var worker = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(UUID.randomUUID().toString())
                .setIncarnationId(UUID.randomUUID().toString()).build();
        String workerId = UUID.randomUUID().toString();
        CatalogExecutionBinding binding;
        try (var c = source.getConnection();
                var insert = c.prepareStatement("""
                        INSERT INTO worker_registry(worker_id,host,http_port,transport_port,last_heartbeat_ms,
                            registered_at_ms,admission_domain_id,incarnation_id,capability_inventory_proto)
                        VALUES (?,'worker',8081,8082,?,?,?,?,?)
                        """)) {
            insert.setString(1, workerId);
            insert.setLong(2, System.currentTimeMillis());
            insert.setLong(3, System.currentTimeMillis());
            insert.setString(4, worker.getAdmissionDomainId());
            insert.setString(5, worker.getIncarnationId());
            insert.setString(6, REGISTRY_ONLY_INVENTORY);
            insert.executeUpdate();
            binding = originalCatalogBinding(c);
        }
        var work = new CompactionStageCodec.Work(binding, KEY.table().schema(), KEY.table().table(), 0, attempt);
        var id = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId())
                .setTaskId("compact-" + attempt.attemptId()).setPlanEpoch(1)
                .setFencingToken(owner.fencingToken()).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                .setWorkerExecutionIdentity(worker);
        var request = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setAttempt(id)
                .setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE)
                .setSecurity(originalSecurity(principal))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("ordinary-grant").setCpuSlots(1)
                        .setJvmHeapBytes(BYTE_BUDGET).setObjectStoreReadBytes(BYTE_BUDGET)
                        .setObjectStoreWriteBytes(BYTE_BUDGET))
                .setDeadlineEpochMs(owner.expiresAt().minusSeconds(1).toEpochMilli())
                .setCompactionStage(CompactionStageCodec.encode(work)).build();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        String attemptSha = Sha256Digests.sha256Hex(seal.getAttempt().toByteArray());
        var event = new TaskStateEvent(new JournalEventContext(attempt.attemptId(), System.currentTimeMillis(),
                owner.ownerId()), owner.executionId(), request.getAttempt().getTaskId(), workerId, "SCHEDULED", 0, 0,
                new TaskIssuance("worker", 8081, owner.ownerIncarnation(), owner.fencingToken(), seal.toByteArray(),
                        null, null, new TaskIssuance.DrainIdentity(attemptSha, false)));
        enroller.enroll(source, event, request);
        return new IssuedStage(event, request);
    }

    /** Uses the existing exact task-issuance transaction and actual V249 constraints in this DB fixture. */
    private static void enrollFixture(DataSource source, TaskStateEvent event, TaskRequest request) throws Exception {
        var work = CompactionStageCodec.decodeTask(request);
        var seal = CanonicalTaskAdmissionSeals.create(request);
        var owner = seal.getAttempt().getExecutionOwner();
        var worker = seal.getAttempt().getWorkerExecutionIdentity();
        try (var c = source.getConnection()) {
            c.setAutoCommit(false);
            JdbcTaskIssuanceTransaction.append(c, event);
            try (var insert = c.prepareStatement("""
                    INSERT INTO compaction_group_worker_issuances
                        (run_id,page_ordinal,group_ordinal,issuance_event_id,task_id,worker_id,
                         worker_admission_domain,worker_incarnation,coordinator_id,coordinator_incarnation,
                         coordinator_fencing_token,seal_sha256,attempt_sha256,canonical_request)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """)) {
                int p = 1;
                insert.setObject(p++, work.attempt().plan().run().runId());
                insert.setLong(p++, work.pageOrdinal());
                insert.setLong(p++, work.attempt().group().ordinal());
                insert.setObject(p++, event.context().eventId());
                insert.setString(p++, request.getAttempt().getTaskId());
                insert.setString(p++, event.workerId());
                insert.setString(p++, worker.getAdmissionDomainId());
                insert.setString(p++, worker.getIncarnationId());
                insert.setString(p++, owner.getOwnerId());
                insert.setString(p++, owner.getOwnerIncarnation());
                insert.setLong(p++, owner.getFencingToken());
                insert.setString(p++, Sha256Digests.sha256Hex(seal.toByteArray()));
                insert.setString(p++, Sha256Digests.sha256Hex(seal.getAttempt().toByteArray()));
                insert.setBytes(p, request.toByteArray());
                assertThat(insert.executeUpdate()).isOne();
            }
            c.commit();
        }
    }

    private static void retainOriginalResultAndDrain(DataSource source, IssuedStage stage, ExecutionAnchor owner,
            CompactionStage.Receipt receipt) throws Exception {
        var request = stage.request();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        try (var journal = new JdbcQueryStateJournal(source,
                new StateJournalConfig("JDBC", null, 50, 20, 24, 50_000))) {
            var report = CompactionStageCodec.stageReport(request, receipt);
            var output = new TaskStateEvent.CompactionOutput(stage.event().context().eventId(),
                    receipt.outputInventorySha256(), receipt.receiptReference(), receipt.outputFiles(),
                    receipt.outputBytes(), report.toByteArray());
            var terminal = new TaskStateEvent(new JournalEventContext(UUID.randomUUID(), System.currentTimeMillis(),
                    owner.ownerId()), owner.executionId(), request.getAttempt().getTaskId(), stage.event().workerId(),
                    "FINISHED", 0, 1, null, new TaskStateEvent.ReportAuthority(owner.ownerIncarnation(),
                            owner.fencingToken(), output));
            journal.appendTaskEventSync(terminal);
            // Normal fixture-only canonical independent drain; not a production Worker execution claim.
            var finished = TaskReport.newBuilder().setAttempt(seal.getAttempt())
                    .setState(TaskState.TASK_STATE_FINISHED)
                    .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                    .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
            var drain = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(finished).toByteArray();
            CanonicalExecutionDrainReports.decode(drain, seal.getAttempt());
            journal.retainJoinedTaskDrain(owner.executionId(), request.getAttempt().getTaskId(),
                    owner.ownerIncarnation(), owner.fencingToken(),
                    Sha256Digests.sha256Hex(seal.getAttempt().toByteArray()), drain);
        }
    }

    private static void verifyPhysicalRows(DataSource source, IssuedStage stage,
            List<CatalogObjectMembership.ExactReceipt> verified, SourcePublicationReservation reservation)
            throws SQLException {
        try (var c = source.getConnection(); var statement = c.prepareStatement("""
                SELECT o.maintenance_issuance_event,o.maintenance_scope_sha256,
                    s.uri,s.object_version,encode(s.sha256,'hex'),s.bytes,s.state,
                    s.format_table_uuid,s.base_snapshot,i.drained_at
                FROM iceberg_object_owners o JOIN write_commit_reserved_objects s USING(fingerprint)
                JOIN compaction_group_worker_issuances i ON i.issuance_event_id=o.maintenance_issuance_event
                WHERE o.maintenance_issuance_event=? ORDER BY s.uri COLLATE "C"
                """)) {
            statement.setObject(1, stage.event().context().eventId());
            try (var rows = statement.executeQuery()) {
                for (var member : verified) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getObject(1, UUID.class)).isEqualTo(stage.event().context().eventId());
                    assertThat(rows.getString(2)).isEqualTo(member.revision().scopeSha256());
                    assertThat(rows.getString(3)).isEqualTo(member.uri());
                    assertThat(rows.getString(4)).isEqualTo(member.revision().versionId());
                    assertThat(rows.getString(5)).isEqualTo(member.sha256());
                    assertThat(rows.getLong(6)).isEqualTo(member.revision().sizeBytes());
                    assertThat(rows.getString(7)).isEqualTo("VERIFIED");
                    assertThat(rows.getObject(8)).isNull();
                    assertThat(rows.getObject(9)).isNull();
                    assertThat(rows.getObject(10)).isNotNull();
                }
                assertThat(rows.next()).isFalse();
            }
            assertThat(count(c, "SELECT count(*) FROM write_commit_receipts")).isZero();
            try (var proposal = c.prepareStatement(
                    "SELECT state,published_version FROM managed_source_publications WHERE fingerprint=?")) {
                proposal.setString(1, reservation.fingerprint());
                try (var row = proposal.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getString(1)).isEqualTo("PREPARING");
                    assertThat(row.getLong(2)).isEqualTo(3);
                }
            }
        }
    }

    private static JdbcManagedSourceCatalog catalog(DataSource source, ExecutionAnchor owner) {
        return new JdbcManagedSourceCatalog(source, DEPLOYMENT, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot>
                            observe(Connection c, String actor, Set<String> names) {
                        throw new AssertionError("Ordinary query authority is not the original maintenance run");
                    }
                    @Override public void requireCurrent(Connection c, String actor,
                            List<ModelSnapshot> models) {
                        throw new AssertionError("Unexpected ordinary query authority");
                    }
                }, (connection, actor, writeScope) -> {
                    throw new AssertionError("Unexpected ordinary write authority");
                });
    }

    private static AcceptedSourceSnapshot createOrdinarySource(DataSource source, String endpoint) throws Exception {
        AcceptedSourceSnapshot original;
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.createStatement()) {
                statement.execute("""
                        INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                        VALUES('scope','CONNECTOR','lance','ACTIVE',
                        '{"warehouse":"s3://bucket/warehouse",
                          "native.storage.s3.endpoint":"%s",
                          "native.storage.s3.region":"us-east-1","native.storage.s3.path-style-access":"true",
                          "native.storage.s3.tls-enabled":"true"}','instance',1)
                        """.formatted(endpoint));
                statement.execute("INSERT INTO managed_source_schemas VALUES ('scope','instance','tenant','db')");
                statement.execute("""
                        INSERT INTO managed_source_heads VALUES('scope','instance','tenant','db','records',
                        'table-id','s3://bucket/warehouse/table.lance',1,3,2,4,
                        decode(repeat('ab',32),'hex'),decode('01','hex'))
                        """);
                statement.execute("""
                        INSERT INTO tenants(tenant_id,name,status,created_at,updated_at)
                        VALUES('tenant','fixture tenant','ACTIVE',clock_timestamp(),clock_timestamp())
                        """);
                statement.execute("INSERT INTO tenant_user_memberships VALUES ('compaction-user','tenant','MEMBER')");
            }
            original = JdbcSourceExactClosuresIntegrationTest.createOrdinaryAcceptedAppend(connection,
                    JdbcSourceNamespace.exactRevisionScope(connection, DEPLOYMENT, ROOT));
            connection.commit();
        }
        return original;
    }

    private static CompactionMaintenance.SettlementSource settleOriginalPages(DataSource source, CompactionPlan plan) {
        var pages = new JdbcCompactionPageAuthority(source);
        var start = CompactionPlanPage.Cursor.start(plan);
        var second = new CompactionPlanPage.Cursor(plan, 1, Optional.of("next"));
        var scope = new CompactionPlan.Scope(Sha256Digests.sha256Hex("layout"),
                Sha256Digests.sha256Hex("unpartitioned"), OptionalInt.empty());
        var firstGroup = new CompactionPlan.Group(0, scope, Sha256Digests.sha256Hex("first inputs"),
                "fixture-input-0", 2, 1024, WORKING_BYTES);
        var secondGroup = new CompactionPlan.Group(1, scope, Sha256Digests.sha256Hex("second inputs"),
                "fixture-input-1", 2, SECOND_INPUT_BYTES, WORKING_BYTES);
        var firstPage = new CompactionPlanPage(start, List.of(firstGroup), Optional.of(second));
        var secondPage = new CompactionPlanPage(second, List.of(secondGroup), Optional.empty());
        var prepared = pages.planPreparation(plan).orElseThrow();
        prepared.append(firstPage);
        prepared.append(secondPage);
        assertThat(prepared.sealed()).isTrue();
        for (var page : List.of(firstPage, secondPage)) {
            var issued = pages.issue(page).issued();
            var attempt = issued.attempts().get(0);
            var receipt = new CompactionStage.Receipt(attempt.identity(),
                    Sha256Digests.sha256Hex("fixture output " + page.cursor().ordinal()),
                    "immutable/stage-" + page.cursor().ordinal(), 1, 512);
            assertThat(pages.settleAfterDrains(issued, List.of(receipt)).settled()).contains(List.of(receipt));
        }
        return visitor -> {
            for (var state : pages.loadWindow(start, 2)) {
                visitor.accept(new CompactionMaintenance.Settlement(state.issued().page(),
                        state.settled().orElseThrow()));
            }
        };
    }

    private static void verifyReservation(DataSource source, AcceptedSourceSnapshot original, ExecutionAnchor owner,
            SourcePublicationReservation reservation) throws SQLException {
        try (var connection = source.getConnection();
                var query = connection.prepareStatement("""
                        SELECT p.state,p.base_version,p.published_version,p.inherited_membership,
                            p.intent_owner_id,p.intent_owner_incarnation,p.intent_owner_token,i.base_membership
                        FROM managed_source_publications p
                        JOIN managed_source_exact_closure_intents i ON p.fingerprint=i.fingerprint
                        WHERE p.execution_id=?
                        """)) {
            query.setString(1, reservation.executionId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("PREPARING");
                assertThat(rows.getLong(2)).isEqualTo(2);
                assertThat(rows.getLong(3)).isEqualTo(3);
                assertThat(rows.getString(4)).isEqualTo(original.membershipId());
                assertThat(rows.getString(5)).isEqualTo(owner.ownerId());
                assertThat(rows.getString(6)).isEqualTo(owner.ownerIncarnation());
                assertThat(rows.getLong(7)).isEqualTo(owner.fencingToken());
                assertThat(rows.getString(8)).isEqualTo(original.membershipId());
                assertThat(rows.next()).isFalse();
            }
            assertThat(count(connection, "SELECT count(*) FROM compaction_pages")).isEqualTo(2);
            assertThat(count(connection, "SELECT count(*) FROM compaction_group_attempts")).isEqualTo(2);
            assertThat(count(connection, "SELECT count(*) FROM compaction_prepared_plan_pages")).isZero();
            assertThat(count(connection, "SELECT count(*) FROM managed_source_exact_closure_receipts")).isEqualTo(4);
        }
    }

    private static long count(Connection connection, String query) throws SQLException {
        try (var statement = connection.createStatement(); var rows = statement.executeQuery(query)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    private static void admitCompaction(DataSource source, CompactionPlan plan, ExecutionAnchor owner,
            String principal) throws Exception {
        var run = plan.run();
        var details = new TreeMap<>(ConnectorMaintenanceRun.admission(KEY.tenant(), run.holder(), run.epoch()));
        var budget = plan.budget();
        details.put("compaction_execution", "WORKER");
        details.put("compaction_owner_id", owner.ownerId());
        details.put("compaction_owner_incarnation", owner.ownerIncarnation());
        details.put("compaction_execution_fence", Long.toString(owner.fencingToken()));
        details.put("compaction_deadline_ms", Long.toString(owner.expiresAt().toEpochMilli()));
        details.put("compaction_groups", Integer.toString(budget.maxGroupsPerPage()));
        details.put("compaction_references", Integer.toString(budget.maxReferenceBytesPerPage()));
        details.put("compaction_input_files", Integer.toString(budget.maxInputFilesPerGroup()));
        details.put("compaction_input_bytes", Long.toString(budget.maxInputBytesPerGroup()));
        details.put("compaction_working_bytes", Long.toString(budget.maxWorkingSetBytesPerGroup()));
        details.put("compaction_output_files", Integer.toString(budget.maxOutputFilesPerGroup()));
        details.put("compaction_output_bytes", Long.toString(budget.maxOutputBytesPerGroup()));
        details.put("compaction_table_sha256", CompactionRunIdentity.tableSha256(plan.table(),
                KEY.table().schema(), KEY.table().table()));
        details.put("compaction_security_sha256", Sha256Digests.sha256Hex(originalSecurity(principal).toByteArray()));
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            details.put("compaction_catalog_sha256",
                    Sha256Digests.sha256Hex(originalCatalogBinding(connection).toByteArray()));
            try (var registry = connection.prepareStatement("""
                    INSERT INTO table_control_registry(table_id,catalog_name,schema_name,table_name,format,
                        format_table_uuid,format_location,ownership_mode,state,provenance,catalog_incarnation_id,
                        catalog_revision,metadata_revision,version_token,owner_principal)
                    VALUES(?,'scope','db','records','LANCE','table-id',?,'MANAGED','ACTIVE','CREATED',
                        'instance',1,1,?,?)
                    """);
                    var name = connection.prepareStatement("""
                            INSERT INTO table_control_name_reservation(catalog_name,schema_name,table_name,table_id)
                            VALUES('scope','db','records',?)
                            """);
                    var lease = connection.prepareStatement("""
                            INSERT INTO distributed_lease(lease_key,holder_id,epoch,acquired_at,expires_at,version)
                            VALUES(?,?,?,clock_timestamp(),clock_timestamp()+interval '5 minutes',1)
                            """);
                    var maintenance = connection.prepareStatement("""
                            INSERT INTO table_control_maintenance_run(run_id,table_id,operation,mode,state,
                                version_before,actor,started_at,details)
                            VALUES(?,?,'COMPACT','MANUAL','RUNNING',?,?,clock_timestamp(),?::jsonb)
                            """)) {
                registry.setObject(1, run.tableId());
                registry.setString(2, ROOT);
                registry.setString(3, run.versionBefore());
                registry.setString(4, principal);
                registry.executeUpdate();
                name.setObject(1, run.tableId());
                name.executeUpdate();
                lease.setString(1, "table-maintenance:" + run.tableId());
                lease.setString(2, run.holder());
                lease.setLong(3, run.epoch());
                lease.executeUpdate();
                maintenance.setObject(1, run.runId());
                maintenance.setObject(2, run.tableId());
                maintenance.setString(3, run.versionBefore());
                maintenance.setString(4, principal);
                maintenance.setString(5, CanonicalJsonMapper.writeValueAsStringUnchecked(details));
                maintenance.executeUpdate();
            }
            connection.commit();
        }
    }

}
