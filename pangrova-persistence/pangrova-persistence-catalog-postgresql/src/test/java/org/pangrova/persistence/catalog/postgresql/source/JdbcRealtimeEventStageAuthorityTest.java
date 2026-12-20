package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.cdc.CdcEventIdentity;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.data.RealtimeCdcEventStage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcTaskIssuanceTransaction;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.Observation;
import org.pangrova.protocol.catalog.RealtimeEventTaskContract;
import org.pangrova.protocol.catalog.RealtimeEventAcknowledgement;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.RealtimeEventOutputCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.rest.task.RealtimeEventCustodyWire;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.CdcSourceRange;
import org.pangrova.protocol.v2.CdcWriteOperation;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.testkit.PostgresCommitWireFault;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original staged object transfer using real local S3 SDK and PostgreSQL; not Native MemWAL acceptance. */
@Isolated
class JdbcRealtimeEventStageAuthorityTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("scope", "instance", 1);
    private static final String REGISTRY_ONLY_INVENTORY =
            "CjIIAhogRdVbleB2e7KyN0ENsyhXMAxZ2xaezSU0lUC4Od3Gd8giDGFpLW5hdGl2ZS1y"
                    + "MigBMhZtZXRhZGF0YS1yZWdpc3RyeS10ZXN0";
    @TempDir Path directory;

    @Test void originalEventFragmentsKeepExactVersionsAndReplayWithoutSecondPut() throws Exception {
        verify(MigratedPostgres.create(), directory);
    }

    @Test
    void lostEventCommitReplyRechecksTheOriginalWorkerBeforeReturningItsVersion() throws Exception {
        var db = (PGSimpleDataSource) MigratedPostgres.create();
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", "");
                var trusted = fixture.trustInIsolatedJvm();
                var stores = new S3ObjectStoreAccessorProvider(
                        StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")))) {
            var base = seed(db, fixture.endpoint());
            var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, ROOT,
                    fixture.endpoint(), "us-east-1", Map.of(), Map.of("path-style-access", "true"));
            var request = issue(db, base, true);
            var peer = WorkerExecutionIdentity.from(request.getAttempt().getWorkerExecutionIdentity());
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
            var authority = new JdbcRealtimeEventStageAuthority(db);
            var source = new CdcSourceIncarnation("fixture", "actual-source-incarnation");
            var accessor = stores.accessor(location.profile());
            try (var session = authority.open(RealtimeEventTaskContract.issued(request, peer, scope))) {
                for (int offset = 10; offset < 12; offset++) {
                    byte[] payload = {(byte) offset};
                    var batch = new RealtimeCdcEventStage.Batch(source, "orders", 0,
                            CdcEventIdentity.shardId(source, "orders", 0), offset, offset + 1, 1, payload);
                    var template = RealtimeEventStageReceipts.template(request, batch);
                    var path = template.getRelativePath();
                    var intent = ReservedObjectTransfer.preflight(accessor, location, path, payload.length, batch.sha256());
                    var slot = session.reserve(RealtimeEventStageReceipts.fragment(template), intent.target()).slot();
                    session.start(slot);
                    var revision = ReservedObjectTransfer.putOriginal(accessor, location, path, slot.target(),
                            new ByteArrayInputStream(payload), "application/octet-stream");
                    var wire = new RealtimeEventCustodyWire(request, slot.original(), slot.target());
                    var evidence = RealtimeEventAcknowledgement.from(peer, wire.acknowledge(slot, revision));
                    loseEventCommitReply(db, evidence, offset == 11);
                    if (offset == 10) {
                        var changed = RealtimeEventAcknowledgement.from(peer,
                                wire.acknowledge(slot, slot.target().acknowledged("another-version")));
                        assertThatThrownBy(() -> authority.retainAcknowledgement(changed))
                                .isInstanceOf(IllegalStateException.class).hasMessageContaining("retained provider version");
                        var observed = ReservedObjectTransfer.recoverAcknowledged(accessor, location, path,
                                new Original(session, slot, authority, request, peer));
                        assertThat(observed.revision()).isEqualTo(revision);
                    }
                }
            }
            assertThat(fixture.requests().stream().filter(req -> "PUT".equals(req.method())).count()).isEqualTo(2);
        }
    }

    private static void loseEventCommitReply(PGSimpleDataSource db, RealtimeEventAcknowledgement evidence,
            boolean replaceWorker) throws Exception {
        try (var fault = new PostgresCommitWireFault(db.getServerNames()[0], db.getPortNumbers()[0])) {
            var relayed = new PGSimpleDataSource();
            relayed.setURL(db.getURL());
            relayed.setServerNames(new String[]{java.net.InetAddress.getLoopbackAddress().getHostAddress()});
            relayed.setPortNumbers(new int[]{fault.port()});
            relayed.setUser(db.getUser());
            relayed.setPassword(db.getPassword());
            relayed.setCurrentSchema(db.getCurrentSchema());
            relayed.setSslMode("disable");
            relayed.setGssEncMode("disable");
            var owner = new JdbcRealtimeEventStageAuthority(relayed);
            var caller = Executors.newSingleThreadExecutor();
            try {
                fault.armCommitResponseLoss();
                var result = caller.submit(() -> owner.retainAcknowledgement(evidence));
                try {
                    assertThat(fault.awaitActualCommit()).isTrue();
                    if (replaceWorker) {
                        try (var connection = db.getConnection(); var change = connection.prepareStatement("""
                                UPDATE worker_registry SET incarnation_id=?
                                WHERE admission_domain_id=? AND incarnation_id=?
                                """)) {
                            change.setString(1, UUID.randomUUID().toString());
                            change.setString(2, evidence.workerAdmissionDomainId());
                            change.setString(3, evidence.workerIncarnationId());
                            assertThat(change.executeUpdate()).isOne();
                        }
                    }
                } finally {
                    fault.allowReconciliation();
                }
                if (replaceWorker) {
                    assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS))
                            .hasRootCauseMessage("No retained original event ACK slot");
                } else {
                    assertThat(result.get(10, TimeUnit.SECONDS)).isEqualTo(evidence.revision());
                }
            } finally {
                caller.shutdownNow();
            }
        }
    }

    @Test
    void ordinarySingleDataVersionThreeNeverAuthorizesRealtimeReadsOrWrites() throws Exception {
        var db = MigratedPostgres.create();
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", "")) {
            var original = seed(db, fixture.endpoint());
            AcceptedSourceSnapshot ordinary;
            try (var c = db.getConnection(); var update = c.createStatement()) {
                c.setAutoCommit(false);
                ordinary = JdbcSourceExactClosuresIntegrationTest.createOrdinaryAcceptedOverwrite(c, original);
                assertThat(update.executeUpdate("""
                        UPDATE managed_source_heads SET revision=4,visible_version=3,row_count=1
                        WHERE table_id='table-id' AND visible_version=2
                        """)).isOne();
                assertThatThrownBy(() -> JdbcRealtimeEventAcceptedSource.retained(c, DEPLOYMENT, ordinary))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("sealed original merge");
                c.commit();
            }
            var key = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
            var selected = new SourceTableState(key, ordinary.tableId(), ROOT, 1, 4, 3, 1,
                    ordinary.schemaSha256(), new byte[]{1});
            var catalog = new JdbcManagedSourceCatalog(db, DEPLOYMENT,
                    ignored -> { throw new AssertionError("Reopening an accepted version cannot issue a write"); },
                    new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence(), models(),
                    (c, principal, scope) -> { throw new AssertionError("A version check cannot authorize a write"); });
            assertThat(catalog.reopenRealtimeMergedBase(selected)).isEmpty();
            var replaced = new SourceTableState(key, ordinary.tableId(), ROOT, 1, 4, 3, 1,
                    ordinary.schemaSha256(), new byte[]{2});
            assertThatThrownBy(() -> catalog.reopenRealtimeMergedBase(replaced))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("CAS conflict");

            var authority = new JdbcRealtimeEventPublicationAuthority(db, models(),
                    (c, principal, scope) -> java.util.Set.of());
            assertThatThrownBy(() -> authority.requireObservation(new Observation(
                    ordinary, "writer", authorization("db", "another"))))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("base changed");
            assertThatThrownBy(() -> authority.requireObservation(new Observation(ordinary, "writer", authorization())))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("sealed original merge");
            assertThatThrownBy(() -> authority.requireObservation(new Observation(original, "writer", authorization())))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("base changed");
        }
    }

    private static CurrentModelAuthority models() {
        return new CurrentModelAuthority() {
            @Override public List<org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot>
                    observe(java.sql.Connection c, String principal, java.util.Set<String> names) {
                assertThat(names).isEmpty();
                return List.of();
            }

            @Override public void requireCurrent(java.sql.Connection c, String principal,
                    List<org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot> models) {
                assertThat(principal).isEqualTo("writer");
                assertThat(models).isEmpty();
            }
        };
    }

    static void verify(DataSource db, Path directory) throws Exception {
        verify(db, directory, false);
    }

    static void verifyContiguous(DataSource db, Path directory) throws Exception {
        verify(db, directory, true);
    }

    private static void verify(DataSource db, Path directory, boolean contiguous) throws Exception {
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", "");
                var trusted = fixture.trustInIsolatedJvm();
                var stores = new S3ObjectStoreAccessorProvider(
                        StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")))) {
            var base = seed(db, fixture.endpoint());
            var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, ROOT,
                    fixture.endpoint(), "us-east-1", Map.of(), Map.of("path-style-access", "true"));
            assertThat(base.exactRevisionScopeSha256()).isEqualTo(location.revisionScopeSha256());
            var request = issue(db, base, contiguous);
            var peer = WorkerExecutionIdentity.from(request.getAttempt().getWorkerExecutionIdentity());
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
            var authority = new JdbcRealtimeEventStageAuthority(db);
            var accessor = stores.accessor(location.profile());
            var source = new CdcSourceIncarnation("fixture", "actual-source-incarnation");
            var payloads = List.of("original staged batch one".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    "original staged batch two".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            var shard = CdcEventIdentity.shardId(source, "orders", 0);
            var revisions = new java.util.ArrayList<ExactObjectRevision>();
            var fragments = new java.util.ArrayList<byte[]>();
            for (int ordinal = 0; ordinal < payloads.size(); ordinal++) {
                byte[] payload = payloads.get(ordinal);
                long offset = 10 + ordinal * (contiguous ? 1 : 3);
                var fragment = new RealtimeCdcEventStage.Batch(source, "orders", 0, shard,
                        offset, offset + 1, 1, payload);
                var template = RealtimeEventStageReceipts.template(request, fragment);
                var path = template.getRelativePath();
                var target = ReservedObjectTransfer.preflight(accessor, location, path, payload.length, fragment.sha256());
                try (var session = authority.open(RealtimeEventTaskContract.issued(request, peer, scope))) {
                    var slot = session.reserve(RealtimeEventStageReceipts.fragment(template), target.target());
                    assertThat(slot.state()).isEqualTo(CatalogWriteObjectState.RESERVED);
                    var verified = ReservedObjectTransfer.submit(accessor, location, path,
                            new Original(session, slot.slot(), authority, request, peer),
                            new ByteArrayInputStream(payload), "application/octet-stream");
                    revisions.add(verified.revision());
                    var receipt = RealtimeEventStageReceipts.completed(request, template, verified.revision());
                    assertThat(ObjectRevisionCodec.decode(receipt.getOriginalRevision())).isEqualTo(verified.revision());
                    fragments.add(receipt.toByteArray());
                }
                try (var reopened = authority.open(RealtimeEventTaskContract.issued(request, peer, scope))) {
                    var slot = reopened.reserve(RealtimeEventStageReceipts.fragment(template), target.target());
                    assertThat(slot.state()).isEqualTo(CatalogWriteObjectState.VERIFIED);
                    assertThat(ReservedObjectTransfer.recoverAcknowledged(accessor, location, path,
                            new Original(reopened, slot.slot(), authority, request, peer)).revision()).isEqualTo(revisions.get(ordinal));
                }
            }
            try (var c = db.getConnection(); var s = c.createStatement(); var rows = s.executeQuery("""
                    SELECT count(*),sum(bytes),count(DISTINCT object_version) FROM write_commit_reserved_objects
                    WHERE realtime_event_slot IS NOT NULL AND state='VERIFIED'
                    """)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(2);
                assertThat(rows.getLong(2)).isEqualTo(payloads.stream().mapToInt(p -> p.length).sum());
                assertThat(rows.getLong(3)).isEqualTo(2);
            }
            try (var c = db.getConnection(); var s = c.createStatement(); var rows = s.executeQuery("""
                    SELECT (SELECT count(*) FROM write_commit_journal),
                           (SELECT count(*) FROM iceberg_object_owners WHERE worker_realtime_event)
                    """)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isZero();
                assertThat(rows.getLong(2)).isEqualTo(1);
            }
            verifyOriginalPublication(db, base, request, fragments, contiguous);
        }
    }

    /** Uses the original durable prepared cohort, exact journal and actual previously staged provider versions. */
    private static void verifyOriginalPublication(DataSource db, AcceptedSourceSnapshot base,
            TaskRequest request, List<byte[]> fragments, boolean contiguous) throws Exception {
        var anchor = new JdbcExecutionAnchorStore(db).current(request.getAttempt().getQueryOrJobId()).orElseThrow();
        var original = RealtimeEventOutputCodec.requireTask(request);
        var receipt = authorization();
        long second = contiguous ? 11 : 13;
        var ranges = List.of(new org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 11),
                new org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange("orders", 0, second, second + 1));
        var observed = new org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence("fixture",
                ranges.stream().map(range -> new org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence.RangeEvidence(
                        range, 1, 0, 1, 1, java.util.Optional.empty(), java.util.Optional.empty())).toList());
        var source = new org.pangrova.connector.api.commit.CdcSourceCommitIdentity("events", "event-checkpoint",
                ranges, java.util.Optional.of(observed), java.util.Optional.empty(),
                java.util.Optional.of(new CdcSourceIncarnation("fixture", "actual-source-incarnation")));
        byte[] binding = request.getCdcIngest().getWrite().toByteArray();
        var mode = org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle.MODE;
        var fingerprint = org.pangrova.persistence.query.api.commit.WriteCommitFingerprint.compute(
                new org.pangrova.persistence.query.api.commit.WriteCommitFingerprint.Intent(anchor.executionId(),
                        "tenant", "scope", "db.records", mode, base.version(), binding, "writer", receipt, null, source),
                fragments);
        var intent = new org.pangrova.persistence.query.api.commit.WriteCommitEntry(anchor.executionId(),
                "scope", "db.records", org.pangrova.persistence.query.api.enums.WriteCommitState.PENDING,
                System.currentTimeMillis(), fragments, mode, fingerprint, "tenant", "writer", receipt,
                base.version(), binding, fingerprint, anchor.ownerId(), anchor.ownerIncarnation(),
                anchor.fencingToken(), null, null, source);
        var journal = new org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal(db);
        assertThat(journal.recordIntent(intent)).isEqualTo(org.pangrova.persistence.query.api.enums.WriteCommitState.PENDING);
        requirePendingBlocksMerge(db, base);
        requirePublicationSharesTheOriginalBase(db, anchor.executionId());
        var joined = org.pangrova.protocol.v2.TaskReport.newBuilder().setAttempt(request.getAttempt())
                .setState(org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                .setExecutionDrainState(org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED)
                .build();
        var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(joined);
        var evidence = new org.pangrova.persistence.query.api.commit.CdcPreparedExecution.JoinedTask(
                request.getAttempt().getTaskId(), Sha256Digests.sha256Hex(request.getAttempt().toByteArray()),
                compact.toByteArray());
        new org.pangrova.persistence.query.postgresql.transaction.JdbcCdcPreparedExecutionStore(db).record(
                new org.pangrova.persistence.query.api.commit.CdcPreparedExecution(intent, List.of(evidence)));
        var context = journal.realtimeEventPublicationContext(intent, anchor.fencingToken());
        assertThat(context.tryBeginPublication()).isTrue();
        var models = models();
        var authority = new JdbcRealtimeEventPublicationAuthority(db, models, (c, principal, scope) -> {
            assertThat(c.getAutoCommit()).isFalse();
            assertThat(principal).isEqualTo("writer");
            assertThat(org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope))
                    .isEqualTo(receipt);
            return java.util.Set.of();
        });
        assertThat(authority.requireObservation(new Observation(base, "writer", receipt))).isEmpty();
        var claim = new org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.Claim(anchor, original, context);
        var verified = authority.requireVerifiedStages(claim);
        assertThat(verified).hasSize(2);
        for (int ordinal = 0; ordinal < verified.size(); ordinal++) {
            assertThat(verified.get(ordinal).stage().encoded()).containsExactly(fragments.get(ordinal));
            assertThat(verified.get(ordinal).originalObjectReadBytes()).isEqualTo(128);
            assertThat(verified.get(ordinal).terminal()).isEmpty();
        }
        assertThat(journal.getEntry(anchor.executionId()).orElseThrow().state())
                .isEqualTo(org.pangrova.persistence.query.api.enums.WriteCommitState.PENDING);

        verifyTerminalReceipt(db, request, claim, authority, verified, journal, intent);
        verifyRetainedHistory(db, base, anchor, models, fingerprint, ranges);
    }

    private static void verifyRetainedHistory(DataSource db, AcceptedSourceSnapshot base,
            org.pangrova.execution.api.ownership.ExecutionAnchor anchor,
            org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority models, String fingerprint,
            List<org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange> ranges) throws Exception {
        var key = new org.pangrova.connector.api.metadata.SourceTableKey("tenant",
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "records"));
        var owner = org.pangrova.connector.api.index.SnapshotPinOwner.forTrainingDataset("b".repeat(64));
        verifyMergePermissions(db, key, models);
        var identity = org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(base);
        // Actual catalog-owned original source pin, not a second staging or read authority.
        var catalog = new JdbcManagedSourceCatalog(db, base.deployment(), ignored -> anchor,
                new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence(), models,
                (connection, principal, scope) -> { throw new AssertionError("History cannot acquire write authority"); });
        assertThat(catalog.pinRetainedSnapshot(key, identity, owner).reference().membershipId())
                .isEqualTo(base.membershipId());
        var selection = new JdbcRetainedRealtimeEventStages.Selection(key, base, owner, fingerprint,
                "events", "event-checkpoint", new CdcSourceIncarnation("fixture", "actual-source-incarnation"));
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            var first = JdbcRetainedRealtimeEventStages.read(connection, selection, "", 1);
            assertThat(first.stages()).hasSize(1);
            assertThat(first.nextStageSha256()).isEqualTo(first.stages().get(0).terminal().stageSha256());
            var second = JdbcRetainedRealtimeEventStages.read(connection, selection, first.nextStageSha256(), 1);
            assertThat(second.stages()).hasSize(1);
            assertThat(second.nextStageSha256()).isEmpty();
            var stages = List.of(first.stages().get(0), second.stages().get(0));
            assertThat(stages).extracting(item -> item.extent().firstOffset())
                    .containsExactlyInAnyOrder(ranges.get(0).startOffset(), ranges.get(1).startOffset());
            assertThat(stages).extracting(item -> item.terminal().shardVersion()).containsExactlyInAnyOrder(2L, 3L);
            var inventory = JdbcRetainedRealtimeEventStages.read(connection, selection, "", 2);
            assertThat(inventory.stages()).containsExactlyElementsOf(stages);
            assertThat(inventory.nextStageSha256()).isEmpty();
            assertThat(stages).extracting(item -> item.terminal().writerEpoch()).containsExactlyInAnyOrder(1L, 2L);
            assertThat(stages).extracting(item -> item.original().versionId()).doesNotHaveDuplicates();
            assertThat(stages).extracting(JdbcRetainedRealtimeEventStages.Stage::originalObjectReadBytes)
                    .containsOnly(128L);
            connection.commit();
        }
        var retained = new org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority.Selection(key, base, owner,
                fingerprint, "events", "event-checkpoint",
                new CdcSourceIncarnation("fixture", "actual-source-incarnation"));
        // This physical APPEND has four ordinary rows. Its retained stages cannot confer the
        // original MemWAL initialization. A real initialized page is verified in IndependentRealtimeEventE2ETest.
        assertThatThrownBy(() -> catalog.readRetainedEventStagePage(retained, "", 2))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("empty original source closure");
        catalog.unpinRetainedSnapshot(key, identity, owner);
    }

    private static void verifyMergePermissions(DataSource db,
            org.pangrova.connector.api.metadata.SourceTableKey key,
            org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority models) throws Exception {
        var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName("scope", "db", "records");
        var columns = java.util.Set.copyOf(RealtimeCdcEventSchema.names());
        var scope = org.pangrova.security.api.authorization.DeferredAuthorizationScope.raw(table, columns, table);
        var grant = org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.encode(scope);
        var partial = org.pangrova.security.api.authorization.DeferredAuthorizationScope.raw(
                table, java.util.Set.of("event_id"), table);
        var subset = org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.encode(partial);
        var checked = new java.util.concurrent.atomic.AtomicInteger();
        var guard = new JdbcCatalogWriteGuard(DEPLOYMENT, models, (connection, principal, current) -> {
            assertThat(principal).isEqualTo("writer");
            assertThat(current.permissions()).isEqualTo(scope.permissions());
            checked.incrementAndGet();
            return java.util.Set.of();
        });
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            assertThatThrownBy(() -> guard.requireRealtimeMergeAuthority(connection, "writer", key, subset))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("complete event schema");
            guard.requireRealtimeMergeAuthority(connection, "writer", key, grant);
            assertThat(checked.get()).isOne();
            connection.rollback();
        }
    }

    private static void verifyTerminalReceipt(DataSource db, TaskRequest request,
            org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.Claim claim,
            JdbcRealtimeEventPublicationAuthority authority,
            List<org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.VerifiedStage> verified,
            org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal journal,
            org.pangrova.persistence.query.api.commit.WriteCommitEntry intent) throws Exception {
        var anchor = claim.owner();
        var original = claim.allocation();
        var base = original.acceptedBase();
        String fingerprint = claim.context().commitFingerprint();
        // The storage fixture supplies exact joined Native terminal facts; this
        // test qualifies the PostgreSQL receipt boundary, not actual SDK execution.
        var peer = WorkerExecutionIdentity.from(request.getAttempt().getWorkerExecutionIdentity());
        String worker;
        try (var c = db.getConnection(); var read = c.prepareStatement("""
                SELECT worker_id FROM worker_registry WHERE admission_domain_id=? AND incarnation_id=?
                """)) {
            read.setString(1, peer.admissionDomainId());
            read.setString(2, peer.incarnationId());
            try (var row = read.executeQuery()) {
                assertThat(row.next()).isTrue();
                worker = row.getString(1);
            }
        }
        for (int ordinal = 0; ordinal < verified.size(); ordinal++) {
            var stage = verified.get(ordinal).stage();
            var nativeObservation = new org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.NativeObservation(
                    anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), worker,
                    peer.admissionDomainId(), peer.incarnationId(), Sha256Digests.sha256Hex(stage.encoded()), 1);
            var terminal = new org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.TerminalReceipt(
                    fingerprint, stage.taskId(), Sha256Digests.sha256Hex(stage.encoded()),
                    stage.original().contentSha256(), original.eventStoreIncarnation(), stage.original().shardHex(),
                    base.version(), 2 + ordinal, 1 + ordinal, 1, nativeObservation);
            authority.recordTerminal(claim, terminal);
            authority.recordTerminal(claim, terminal);
        }
        var terminal = authority.requireVerifiedStages(claim);
        assertThat(terminal).extracting(item -> item.terminal().orElseThrow().shardVersion())
                .containsExactly(2L, 3L);
        assertThat(terminal).extracting(item -> item.terminal().orElseThrow().writerEpoch())
                .containsExactly(1L, 2L);
        // Both shard PUTs can have succeeded before the source checkpoint advances.
        requirePendingBlocksMerge(db, base);
        requireCommitSharesTheOriginalBase(db, anchor.executionId());
        assertThat(journal.committedCdcEventProgress("tenant", "events", "event-checkpoint")).isEmpty();
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThat(journal.recordTerminalOutcome(intent, anchor.fencingToken(),
                    org.pangrova.persistence.query.api.enums.WriteCommitState.COMMITTED)).isTrue();
        }
        try (var c = db.getConnection(); var check = c.prepareStatement("SELECT require_drained_realtime_base(?)")) {
            check.setString(1, base.membershipId());
            assertThat(check.execute()).isTrue();
        }
        assertThat(journal.committedCdcRange("tenant", "events", "event-checkpoint", java.util.Optional.empty(),
                anchor.executionId())).extracting(item -> item.commitFingerprint()).containsExactly(fingerprint);
        // This fixture deliberately uses an ordinary accepted append with four base rows.
        // Even genuine terminal stages cannot make it an initialized realtime generation.
        assertThat(journal.committedCdcEventProgress("tenant", "events", "event-checkpoint")).isEmpty();
        assertThat(journal.committedCdcEventProgress("other", "events", "event-checkpoint")).isEmpty();
        assertThat(journal.committedCdcEventProgress("tenant", "events", "other")).isEmpty();
        try (var c = db.getConnection(); var read = c.prepareStatement("""
                SELECT realtime_event_terminal_cohort(query_id,commit_fingerprint,base_snapshot_id,
                    cdc_event_time_evidence,NULL) AS exact, realtime_merge_base, realtime_merge_predecessor,
                    realtime_merge_stages, realtime_merge_rows, realtime_merge_bytes,
                    (SELECT sum(s.bytes) FROM write_commit_reserved_objects s WHERE s.execution_id=query_id
                        AND s.realtime_event_slot IS NOT NULL) AS original_bytes
                FROM write_commit_receipts
                WHERE query_id=? AND state='COMMITTED'
                """)) {
            read.setString(1, anchor.executionId());
            try (var row = read.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBoolean("exact")).isTrue();
                assertThat(row.getString("realtime_merge_base")).isEqualTo(base.membershipId());
                assertThat(row.getString("realtime_merge_predecessor")).isNull();
                assertThat(row.getLong("realtime_merge_stages")).isEqualTo(2L);
                assertThat(row.getLong("realtime_merge_rows")).isEqualTo(2L);
                assertThat(row.getLong("realtime_merge_bytes")).isEqualTo(row.getLong("original_bytes"));
            }
            try (var update = c.prepareStatement("""
                    UPDATE write_commit_receipts SET realtime_merge_rows=realtime_merge_rows+1 WHERE query_id=?
                    """)) {
                update.setString(1, anchor.executionId());
                assertThatThrownBy(update::executeUpdate).isInstanceOf(java.sql.SQLException.class)
                        .hasMessageContaining("Write commit receipt is immutable");
            }
        }
    }

    private static void requirePendingBlocksMerge(DataSource db, AcceptedSourceSnapshot base) throws Exception {
        // The maintenance guard takes only the original membership. An unrelated stream
        // on this base is equally blocking, while other bases remain independent.
        try (var c = db.getConnection(); var check = c.prepareStatement("SELECT require_drained_realtime_base(?)")) {
            check.setString(1, "0".repeat(64));
            assertThat(check.execute()).isTrue();
            check.setString(1, base.membershipId());
            assertThatThrownBy(check::execute).isInstanceOf(java.sql.SQLException.class)
                    .hasMessageContaining("cannot supersede a pending event");
        }
    }

    private static void requirePublicationSharesTheOriginalBase(DataSource db, String execution) throws Exception {
        try (var maintenance = db.getConnection(); var writer = db.getConnection();
                var head = maintenance.createStatement(); var change = writer.createStatement();
                var claim = writer.prepareStatement("""
                        UPDATE write_commit_journal SET publication_started=true WHERE query_id=? AND state='PENDING'
                        """)) {
            maintenance.setAutoCommit(false);
            writer.setAutoCommit(false);
            claim.setString(1, execution);
            try {
                head.execute("SELECT 1 FROM managed_source_heads WHERE table_name='records' FOR UPDATE");
                change.execute("SET LOCAL lock_timeout='200ms'");
                assertThatThrownBy(claim::executeUpdate).isInstanceOfSatisfying(java.sql.SQLException.class,
                        failure -> assertThat(failure.getSQLState()).isEqualTo("55P03"));
                writer.rollback();
                maintenance.rollback();
                assertThat(change.executeUpdate("""
                        UPDATE managed_source_heads SET visible_version=visible_version+1 WHERE table_name='records'
                        """)).isOne();
                assertThatThrownBy(claim::executeUpdate).isInstanceOf(java.sql.SQLException.class)
                        .hasMessageContaining("Pending realtime event base is no longer current");
            } finally {
                writer.rollback();
                maintenance.rollback();
            }
        }
    }

    private static void requireCommitSharesTheOriginalBase(DataSource db, String execution) throws Exception {
        try (var maintenance = db.getConnection(); var writer = db.getConnection()) {
            maintenance.setAutoCommit(false);
            writer.setAutoCommit(false);
            try (var hold = maintenance.createStatement(); var limit = writer.createStatement();
                    var finish = writer.prepareStatement("""
                            UPDATE write_commit_journal SET state='COMMITTED' WHERE query_id=? AND state='PENDING'
                            """)) {
                try (var rows = hold.executeQuery("""
                        SELECT 1 FROM managed_source_heads WHERE tenant_id='tenant' AND table_name='records' FOR UPDATE
                        """)) {
                    assertThat(rows.next()).isTrue();
                }
                limit.execute("SET LOCAL lock_timeout='200ms'");
                finish.setString(1, execution);
                assertThatThrownBy(finish::executeUpdate).isInstanceOfSatisfying(java.sql.SQLException.class,
                        failure -> assertThat(failure.getSQLState()).isEqualTo("55P03"));
            } finally {
                writer.rollback();
                maintenance.rollback();
            }
        }
        try (var c = db.getConnection(); var read = c.prepareStatement("""
                SELECT state,cdc_commit_ordinal,realtime_merge_base FROM write_commit_receipts WHERE query_id=?
                """)) {
            read.setString(1, execution);
            try (var row = read.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString(1)).isEqualTo("PENDING");
                assertThat(row.getObject(2)).isNull();
                assertThat(row.getString(3)).isNull();
            }
        }
    }

    private static org.pangrova.connector.api.commit.WriteAuthorizationReceipt authorization() {
        return authorization("db", "records");
    }

    private static org.pangrova.connector.api.commit.WriteAuthorizationReceipt authorization(String schema,
            String table) {
        var declaration = new org.pangrova.connector.api.commit.WriteDeclarationSnapshot(
                new org.pangrova.connector.api.metadata.table.QualifiedTableName("scope", schema, table),
                "0".repeat(64), "1".repeat(64), false);
        var permission = new org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission(
                declaration.table(), java.util.Set.of(), org.pangrova.security.api.enums.Privilege.INSERT,
                org.pangrova.security.api.enums.AuthorizedReadMode.NONE,
                org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot.empty());
        var scope = new org.pangrova.security.api.authorization.DeferredAuthorizationScope(List.of(permission),
                java.util.Optional.of(new org.pangrova.security.api.authorization.DeferredAuthorizationScope.DefinitionSnapshot(
                        declaration, List.of())));
        return org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope);
    }

    private static AcceptedSourceSnapshot seed(DataSource db, String endpoint) throws Exception {
        try (var c = db.getConnection(); var s = c.createStatement()) {
            c.setAutoCommit(false);
            s.execute("""
                    INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                    VALUES('scope','CONNECTOR','lance','ACTIVE',
                    '{"warehouse":"s3://bucket/warehouse","native.storage.s3.endpoint":"%s",
                      "native.storage.s3.region":"us-east-1","native.storage.s3.path-style-access":"true",
                      "native.storage.s3.tls-enabled":"true"}','instance',1)
                    """.formatted(endpoint));
            s.execute("INSERT INTO managed_source_schemas VALUES ('scope','instance','tenant','db')");
            s.execute("""
                    INSERT INTO managed_source_heads VALUES('scope','instance','tenant','db','records','table-id',
                    's3://bucket/warehouse/table.lance',1,3,2,4,decode(repeat('ab',32),'hex'),decode('01','hex'))
                    """);
            s.execute("""
                    INSERT INTO tenants(tenant_id,name,status,created_at,updated_at)
                    VALUES('tenant','fixture tenant','ACTIVE',clock_timestamp(),clock_timestamp())
                    """);
            s.execute("INSERT INTO tenant_user_memberships VALUES ('writer','tenant','MEMBER')");
            var base = JdbcSourceExactClosuresIntegrationTest.createOrdinaryAcceptedAppend(c,
                    JdbcSourceNamespace.exactRevisionScope(c, DEPLOYMENT, ROOT));
            UUID controlTable = UUID.randomUUID();
            try (var registry = c.prepareStatement("""
                    INSERT INTO table_control_registry(table_id,catalog_name,schema_name,table_name,format,
                        format_table_uuid,format_location,ownership_mode,state,provenance,catalog_incarnation_id,
                        catalog_revision,metadata_revision,version_token,owner_principal)
                    VALUES(?,'scope','db','records','LANCE','table-id',?,'MANAGED','ACTIVE','CREATED',
                        'instance',1,1,'fixture-accepted','writer')
                    """); var name = c.prepareStatement("""
                    INSERT INTO table_control_name_reservation(catalog_name,schema_name,table_name,table_id)
                    VALUES('scope','db','records',?)
                        """)) {
                registry.setObject(1, controlTable);
                registry.setString(2, ROOT);
                registry.executeUpdate();
                name.setObject(1, controlTable);
                name.executeUpdate();
            }
            s.execute("""
                    INSERT INTO ingestion_stream_state(stream_name,tenant_id,lifecycle_state,target_table,
                        source_properties,source_format,stream_properties,creator_identity,coordinator_id,epoch,
                        created_at,updated_at,checkpoint_id,source_provider)
                    VALUES('events','tenant','RUNNING','scope.db.records','{}','fixture',
                        '{"cdc.target.kind":"EVENT_TABLE"}','writer','coordinator',1,
                        clock_timestamp(),clock_timestamp(),'event-checkpoint','fixture')
                    """);
            s.execute("UPDATE ingestion_stream_state SET source_incarnation='actual-source-incarnation'");
            s.execute("""
                    INSERT INTO ingestion_stream_offsets(stream_name,topic,partition_id,committed_offset,
                        updated_at,initial_position)
                    VALUES('events','orders',0,10,clock_timestamp(),
                        '{"checkpointId":"event-checkpoint","provider":"fixture","origin":"EARLIEST",
                          "beginOffset":10,"endOffset":20,"nextOffset":10}'::jsonb)
                    """);
            c.commit();
            return base;
        }
    }

    private static TaskRequest issue(DataSource db, AcceptedSourceSnapshot base, boolean contiguous) throws Exception {
        var owner = new JdbcExecutionAnchorStore(db)
                .tryAcquire("cdc-events-1", "coordinator", "process", Duration.ofMinutes(5)).orElseThrow();
        var peer = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        String worker = UUID.randomUUID().toString();
        try (var c = db.getConnection(); var register = c.prepareStatement("""
                INSERT INTO worker_registry(worker_id,host,http_port,transport_port,last_heartbeat_ms,
                    registered_at_ms,admission_domain_id,incarnation_id,capability_inventory_proto)
                VALUES (?,'worker',8081,8082,?,?,?,?,?)
                """)) {
            register.setString(1, worker);
            register.setLong(2, System.currentTimeMillis());
            register.setLong(3, System.currentTimeMillis());
            register.setString(4, peer.admissionDomainId());
            register.setString(5, peer.incarnationId());
            register.setString(6, REGISTRY_ONLY_INVENTORY);
            register.executeUpdate();
        }
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("scope").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var allocation = new RealtimeCdcEventAllocation(base, "fixture-observed-memwal", UUID.randomUUID());
        var handle = SerializedConnectorOutputHandle.newBuilder().setTypeUrl("fixture-event-handle").setCodecVersion(1)
                .setPayload(ByteString.copyFromUtf8("fixture allocated event table"))
                .setPayloadChecksum(ProtocolChecksums.sha256(ByteString.copyFromUtf8("fixture allocated event table")))
                .addAllWriteColumnNames(RealtimeCdcEventSchema.names());
        var output = WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                .setCatalog(catalog).setOutputHandle(handle));
        long second = contiguous ? 11 : 13;
        var binding = CdcIngestBinding.newBuilder().setStreamId("events").setTenantId("tenant")
                .setSourceOwnershipEpoch("1").setSourceProvider("fixture")
                .setSourceIncarnation("actual-source-incarnation").setFormatId("fixture")
                .setWrite(output).setCommitIntentId("fixture-event-intent")
                .setCommitIdentitySha256(ProtocolChecksums.sha256(new byte[]{2})).setTargetTableUuid(base.tableId())
                .setBaseSnapshotId(base.version()).addAllowedOperations(CdcWriteOperation.CDC_WRITE_OPERATION_INSERT)
                .setRealtimeOutput(RealtimeEventOutputCodec.encode(allocation, catalog, "scope.db.records",
                        "event-checkpoint", authorization().authorizationScope()))
                .addRanges(CdcSourceRange.newBuilder().setTopic("orders").setPartition(0).setStartOffset(10).setEndOffset(11))
                .addRanges(CdcSourceRange.newBuilder().setTopic("orders").setPartition(0)
                        .setStartOffset(second).setEndOffset(second + 1));
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId("real-event-task")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(owner.fencingToken()).setWorkerExecutionIdentity(peer.toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()));
        var request = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setAttempt(attempt)
                .setTaskKind(TaskKind.TASK_KIND_CDC_INGEST).setCdcIngest(binding)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("event-grant").setCpuSlots(1)
                        .setJvmHeapBytes(64L * 1024 * 1024).setNativeMemoryBytes(64L * 1024 * 1024)
                        .setObjectStoreReadBytes(128).setObjectStoreWriteBytes(128))
                .setDeadlineEpochMs(owner.expiresAt().minusSeconds(1).toEpochMilli()).build();
        var seal = CanonicalTaskAdmissionSeals.create(request);
        var event = new TaskStateEvent(new JournalEventContext(UUID.randomUUID(), System.currentTimeMillis(), owner.ownerId()),
                owner.executionId(), request.getAttempt().getTaskId(), worker, "SCHEDULED", 0, 0,
                new TaskIssuance("worker", 8081, owner.ownerIncarnation(), owner.fencingToken(), seal.toByteArray(),
                        RealtimeEventTaskContract.inventory(request), null,
                        new TaskIssuance.DrainIdentity(Sha256Digests.sha256Hex(seal.getAttempt().toByteArray()), false)));
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            JdbcTaskIssuanceTransaction.append(c, event);
            c.commit();
        }
        return request;
    }

    private record Original(RealtimeEventStageAuthority.Session session, RealtimeEventStageAuthority.Slot slot,
            JdbcRealtimeEventStageAuthority authority, TaskRequest request, WorkerExecutionIdentity peer)
            implements ReservedObjectTransfer.OriginalReservation {
        @Override public ReservedObjectTransfer.Intent intent() {
            return new ReservedObjectTransfer.Intent(slot.target(), slot.original().contentSha256());
        }
        @Override public void requireCurrent() { session.requireCurrent(); }
        @Override public void start() { session.start(slot); }
        @Override public void acknowledge(ExactObjectRevision original) {
            var wire = new RealtimeEventCustodyWire(request, slot.original(), slot.target());
            var acknowledgement = RealtimeEventAcknowledgement.from(peer, wire.acknowledge(slot, original));
            assertThat(authority.retainAcknowledgement(acknowledgement)).isEqualTo(original);
        }
        @Override public ExactObjectRevision acknowledged() { return session.acknowledged(slot); }
        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision original, String observedSha256) {
            var verified = session.confirm(slot, original, observedSha256);
            return new ReservedObjectTransfer.Verified(verified.revision(), verified.sha256());
        }
    }
}
