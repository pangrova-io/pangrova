package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonAppendSelection;
import org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt;
import org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** PostgreSQL original inventory and exact per-slot receipt adoption. SDK payload semantics are tested in connector. */
class JdbcPaimonFixedOutputInventoryTest {
    @Test
    void fixedSetIsDurablyEnrolledAndEachOriginatingSlotAdoptedExactlyOnce() throws Exception {
        exercise(MigratedPostgres.create());
    }

    static void exercise(DataSource db) throws Exception {
        var definition = new CatalogDescriptor("fixed_lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://fixture-bucket/warehouse"), "", Set.of("tenant"));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(definition);
        var deployment = new SourceCatalogDeployment(definition.name(), definition.incarnationId(), 1);
        var root = new PaimonRetainedPublication.Root(deployment, "tenant", UUID.randomUUID(), "main", "db", "events",
                new CatalogObjectMembership.Scope("a".repeat(64), "s3://fixture-bucket/warehouse/events"),
                0, "b".repeat(64));
        UUID revision = UUID.randomUUID();
        String schema = "{}"; // Opaque schema seed for the persistence contract, not SDK evidence.
        var seed = new PaimonInitialSchema(root.schemaFingerprint(), root.scope().tableRoot() + "/schema/schema-0",
                schema, Sha256Digests.sha256Hex(schema));
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            JdbcPaimonInitialSchemas.create(c, root, revision, seed);
            c.commit();
        }
        var owner = new JdbcExecutionAnchorStore(db).tryAcquire(UUID.randomUUID().toString(),
                "node", "process", Duration.ofMinutes(10)).orElseThrow();
        var handle = new byte[]{7, 8, 9};
        var allocation = new PaimonFixedIssuedOutputs(new PaimonIssuedWrite(seal(owner), root, revision,
                -1, Sha256Digests.sha256Hex(handle), "data-pg-00000000-0000-0000-0000-000000000006-"),
                seed.sha256(), 2, 2);
        var selection = new PaimonAppendSelection(root, revision, 0, seed, Optional.empty());
        var admission = new OriginalSdkWriteAdmission.PaimonFixed(allocation, selection);
        var physical = new PhysicalWriteIssuance(allocation.tenant(), allocation.format(), deployment.catalog(),
                deployment.incarnation(), deployment.revision(), allocation.qualifiedTable(),
                allocation.outputHandleSha256(), allocation.baseSnapshot(), allocation.executionId(),
                allocation.generation(), allocation.uri(), allocation.allocationSha256(), allocation.uris());
        var context = JournalEventContext.create(System.currentTimeMillis(), owner.ownerId());
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024))) {
            enroll(journal, context, owner, allocation, physical);
            new JdbcPaimonRetainedPublications(db).requireOriginal(admission);
            verifyInventory(db, context.eventId(), allocation);
            finish(journal, owner, allocation);
            var receipt = PaimonFixedWorkerWriteReceipt.issued(allocation,
                    List.of(bucket(allocation, 0, (byte) 1), bucket(allocation, 1, (byte) 2)));
            byte[] wire = receipt.encode();
            assertThat(PaimonFixedWorkerWriteReceipt.decode(wire).encode()).containsExactly(wire);
            adopt(db, owner, root, revision, handle, receipt, context.eventId());
        }
    }

    @Test
    void emptyOriginalFixedAppendPreservesInitialHeadAndDurableReceipt() throws Exception {
        exerciseEmptyAppend(MigratedPostgres.create());
    }

    static void exerciseEmptyAppend(DataSource db) throws Exception {
        for (var provider : List.of("s3", "oss")) {
            for (var mode : List.of(PaimonFixedWriteMode.APPEND,
                    PaimonFixedWriteMode.PRIMARY_KEY_INSERT)) {
                verifyEmptyAppend(db, provider, mode);
            }
        }
    }

    private static void verifyEmptyAppend(DataSource db, String provider, PaimonFixedWriteMode mode)
            throws Exception {
        String name = "empty_" + provider + "_" + mode.name().toLowerCase(java.util.Locale.ROOT);
        var definition = new CatalogDescriptor(name, CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", provider + "://fixture-bucket/warehouse"), "", Set.of("tenant"));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(definition);
        var deployment = new SourceCatalogDeployment(definition.name(), definition.incarnationId(), 1);
        var root = new PaimonRetainedPublication.Root(deployment, "tenant", UUID.randomUUID(), "main", "db", "events",
                new CatalogObjectMembership.Scope("a".repeat(64), provider + "://fixture-bucket/warehouse/" + name),
                0, "b".repeat(64));
        UUID revision = UUID.randomUUID();
        String schema = "{}"; // Opaque schema seed; the full official SDK fixture separately runs actual writes.
        var seed = new PaimonInitialSchema(root.schemaFingerprint(), root.scope().tableRoot() + "/schema/schema-0",
                schema, Sha256Digests.sha256Hex(schema));
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            JdbcPaimonInitialSchemas.create(c, root, revision, seed);
            c.commit();
        }
        var owner = new JdbcExecutionAnchorStore(db).tryAcquire(UUID.randomUUID().toString(),
                "node", "process", Duration.ofMinutes(10)).orElseThrow();
        var handle = new byte[]{7, 8, 9};
        var allocation = new PaimonFixedIssuedOutputs(new PaimonIssuedWrite(seal(owner), root, revision,
                -1, Sha256Digests.sha256Hex(handle), "data-pg-00000000-0000-0000-0000-000000000006-"),
                seed.sha256(), 2, 2, mode);
        var selection = new PaimonAppendSelection(root, revision, 0, seed, Optional.empty());
        var admission = new OriginalSdkWriteAdmission.PaimonFixed(allocation, selection);
        var physical = new PhysicalWriteIssuance(allocation.tenant(), allocation.format(), deployment.catalog(),
                deployment.incarnation(), deployment.revision(), allocation.qualifiedTable(),
                allocation.outputHandleSha256(), allocation.baseSnapshot(), allocation.executionId(),
                allocation.generation(), allocation.uri(), allocation.allocationSha256(), allocation.uris());
        var context = JournalEventContext.create(System.currentTimeMillis(), owner.ownerId());
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024))) {
            enroll(journal, context, owner, allocation, physical);
            new JdbcPaimonRetainedPublications(db).requireOriginal(admission);
            verifyInventory(db, context.eventId(), allocation);
            finish(journal, owner, allocation);
            var fragments = List.of(PaimonEmptyAppendReceipt.issued(allocation).encode());
            var intent = recordIntent(db, owner, root, handle, fragments);
            var plan = new PaimonStagedObject.Plan(root, revision, 0, intent.commitFingerprint());
            try (var c = db.getConnection()) {
                c.setAutoCommit(false);
                JdbcPaimonWorkerReceipts.requireEmptyAppend(c, intent, plan);
                JdbcWriteCommitJournal.commitOriginalAppendNoChange(c, intent);
                c.commit();
            }
            var terminal = new JdbcWriteCommitJournal(db).getEntry(owner.executionId()).orElseThrow();
            assertThat(terminal.state()).isEqualTo(WriteCommitState.COMMITTED);
            assertThat(terminal.publication()).isNull();
            try (var c = db.getConnection()) {
                var head = JdbcPaimonInitialSchemas.head(c, deployment, root.tenant(), root.tableUuid(), false);
                assertThat(head.revision()).isEqualTo(revision);
                assertThat(head.snapshot()).isZero();
            }
        }
    }

    private static void enroll(JdbcQueryStateJournal journal, JournalEventContext context, ExecutionAnchor owner,
            PaimonFixedIssuedOutputs allocation, PhysicalWriteIssuance physical) {
        var issuance = new TaskIssuance("localhost", 8081, owner.ownerIncarnation(), owner.fencingToken(),
                allocation.original().canonicalSeal(), physical);
        journal.appendTaskIssuancesSync(List.of(new TaskStateEvent(context, owner.executionId(), allocation.taskId(),
                "worker", "SCHEDULED", 1, 0, issuance)));
    }

    private static void finish(JdbcQueryStateJournal journal, ExecutionAnchor owner, PaimonFixedIssuedOutputs allocation) {
        journal.appendTaskEventSync(new TaskStateEvent(JournalEventContext.create(System.currentTimeMillis(),
                owner.ownerId()), owner.executionId(), allocation.taskId(), "worker", "FINISHED", 1, 1, null,
                new TaskStateEvent.ReportAuthority(owner.ownerIncarnation(), owner.fencingToken())));
    }

    private static void verifyInventory(DataSource db, UUID event, PaimonFixedIssuedOutputs allocation)
            throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement(
                "SELECT physical_write_allocation FROM physical_write_issuance_inventory WHERE event_id=?")) {
            query.setObject(1, event);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(JdbcOriginalWorkerIssuance.sameAllocation(row.getString(1), allocation)).isTrue();
            }
        }
    }

    private static PaimonFixedWorkerWriteReceipt.Bucket bucket(PaimonFixedIssuedOutputs allocation, int bucket,
            byte value) {
        String uri = allocation.slot(bucket, 0).uri();
        var exact = new CatalogObjectMembership.ExactReceipt(uri, new ExactObjectRevision(StorageType.S3,
                allocation.scope().namespaceId(), URI.create(uri).getPath().substring(1), "version-" + bucket, 1),
                Sha256Digests.sha256Hex(new byte[]{value}));
        return new PaimonFixedWorkerWriteReceipt.Bucket(bucket,
                List.of(new PaimonFixedWorkerWriteReceipt.Output(0, exact)), new byte[]{value});
    }

    private static void adopt(DataSource db, ExecutionAnchor owner, PaimonRetainedPublication.Root root,
            UUID revision, byte[] handle, PaimonFixedWorkerWriteReceipt receipt, UUID event) throws Exception {
        var intent = recordIntent(db, owner, root, handle, List.of(receipt.encode()));
        String fingerprint = intent.commitFingerprint();
        var plan = new PaimonStagedObject.Plan(root, revision, 0, fingerprint);
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            var batch = JdbcPaimonWorkerReceipts.adoptFixed(c, intent, plan).get(0);
            var replay = JdbcPaimonWorkerReceipts.adoptFixed(c, intent, plan).get(0);
            assertThat(batch.objects()).containsExactlyElementsOf(replay.objects()).hasSize(2);
            assertThat(batch.objects()).extracting(PaimonStagedObject::reservation).doesNotHaveDuplicates();
            c.commit();
        }
        try (var c = db.getConnection(); var query = c.prepareStatement(
                "SELECT issued_slot,state FROM paimon_reserved_append_objects WHERE issued_event=? ORDER BY issued_slot")) {
            query.setObject(1, event);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getInt(1)).isZero();
                assertThat(row.getString(2)).isEqualTo("ACKNOWLEDGED");
                assertThat(row.next()).isTrue();
                assertThat(row.getInt(1)).isEqualTo(2);
                assertThat(row.getString(2)).isEqualTo("ACKNOWLEDGED");
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static WriteCommitEntry recordIntent(DataSource db, ExecutionAnchor owner,
            PaimonRetainedPublication.Root root, byte[] handle, List<byte[]> fragments) {
        var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName(root.deployment().catalog(),
                root.schema(), root.table());
        var auth = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                        new org.pangrova.connector.api.commit.WriteDeclarationSnapshot(table, "a".repeat(64),
                                "b".repeat(64), false), List.of()))));
        var output = WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName(root.deployment().catalog())
                        .setCatalogIncarnationId(root.deployment().incarnation())
                        .setCatalogRevision(root.deployment().revision()).setConnectorProvider("paimon"))
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setPayload(
                        com.google.protobuf.ByteString.copyFrom(handle)).setPayloadChecksum(ProtocolChecksums.sha256(handle))))
                .build().toByteArray();
        String logical = root.schema() + "." + root.table();
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(owner.executionId(),
                root.tenant(), root.deployment().catalog(), logical, "INSERT", -1, output, "alice", auth, null),
                fragments);
        var intent = new WriteCommitEntry(owner.executionId(), root.deployment().catalog(), logical,
                WriteCommitState.PENDING, System.currentTimeMillis(), fragments, "INSERT", fingerprint, root.tenant(),
                "alice", auth, -1, output, fingerprint, owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), null, null, null);
        new JdbcWriteCommitJournal(db).recordIntent(intent);
        return intent;
    }

    private static TaskAdmissionSealRequest seal(ExecutionAnchor owner) {
        return TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder().setTaskId("original-task").setQueryOrJobId(owner.executionId())
                        .setPlanEpoch(1).setFencingToken(1L << 32 | 1L).setControlEpoch(1)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                        .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                                .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                                .setIncarnationId("00000000-0000-0000-0000-000000000002")))
                .setDeadlineEpochMs(System.currentTimeMillis() + 300_000)
                .setCanonicalRequestChecksum(ProtocolChecksums.sha256(new byte[]{1, 2, 3})).build();
    }
}
