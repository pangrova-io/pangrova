package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.LanceOrdinarySlotClient.Call;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Output;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Recorded;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.catalog.enums.LanceOrdinaryFileRole;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Meta ordinary-slot publication contract: one fenced base version, one elected winner cohort
 * and replayable immutable metadata references. No provider or Native call is performed here.
 */
class LanceOrdinaryPublicationContractTest {
    private static final String ROOT = "s3://bucket/sales/orders";
    private static final UUID TABLE_UUID = UUID.fromString("02020202-0202-4202-8202-020202020202");
    private static final byte[] SCHEMA = HexFormat.of().parseHex("ab".repeat(32));
    private static final String SCOPE = "ef".repeat(32);
    private static final String PARENT = "12".repeat(32);
    private static final String CHILD = "cd".repeat(32);
    private static final String PARENT_MANIFEST_PATH = "_pangrova/prepared/" + PARENT + ".manifest";
    private static final byte[] PARENT_MANIFEST_SHA = HexFormat.of().parseHex("34".repeat(32));
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("sales", "orders"));
    private static final Instant NOW = Instant.now();
    private static final ExecutionAnchor ANCHOR = new ExecutionAnchor("query", "coordinator", "process", 3,
            NOW.minusSeconds(10), NOW.plusSeconds(120));
    private static final DdlOwner OWNER = new DdlOwner(ANCHOR, "19".repeat(32), 1);
    private static final Scope QUALITY_SCOPE = new Scope("tenant", "alice", 7, "lake", "inc-lake",
            "sales", "orders", TABLE_UUID);
    private static final Instant DEADLINE = NOW.plusSeconds(60);

    @Test
    void ordinarySlotIdentityBindsItsOriginalWorkerOutputAndPhysicalTarget() throws Exception {
        var output = new Output(LanceOrdinaryFileRole.DATA, 0, 64, "aa".repeat(32));
        var target = new ExactObjectRevision.Target(StorageType.S3, "bb".repeat(32),
                "warehouse/orders/data/task.lance", 64);
        var slot = LanceOrdinarySlotClient.slot("01".repeat(32), "task", "domain", "worker", output, target);
        assertThat(LanceOrdinarySlotClient.slot("01".repeat(32), "task", "domain", "worker", output, target))
                .isEqualTo(slot);
        assertThat(LanceOrdinarySlotClient.slot("01".repeat(32), "another", "domain", "worker", output, target).id())
                .isNotEqualTo(slot.id());
        assertThat(LanceOrdinarySlotClient.slot("01".repeat(32), "task", "other", "worker", output, target).id())
                .isNotEqualTo(slot.id());
        assertThat(LanceOrdinarySlotClient.slot("01".repeat(32), "task", "domain", "other", output, target).id())
                .isNotEqualTo(slot.id());
        assertThat(LanceOrdinarySlotClient.slot("01".repeat(32), "task", "domain", "worker",
                new Output(LanceOrdinaryFileRole.DATA, 1, 64, "aa".repeat(32)), target).id())
                .isNotEqualTo(slot.id());
        assertThat(LanceOrdinarySlotClient.slot("01".repeat(32), "task", "domain", "worker",
                new Output(LanceOrdinaryFileRole.EMPTY_TRANSACTION, 64, "aa".repeat(32)), target).id())
                .isNotEqualTo(slot.id());
        assertThatThrownBy(() -> LanceOrdinarySlotClient.slot("01".repeat(32), "task", "domain", "worker",
                output, new ExactObjectRevision.Target(StorageType.S3, "bb".repeat(32),
                        "warehouse/orders/data/task.lance", 65)))
                .isInstanceOf(IllegalArgumentException.class);

        var actor = new SourceCoordinatorActor(HexFormat.of().parseHex("19".repeat(32)), 1, "coord", "process");
        var workflow = MetaCallDeadline.start(DEADLINE, Duration.ofSeconds(10));
        var call = new Call(actor, "task", "domain", "worker", slot, DEADLINE, workflow);
        for (var arguments : List.of(new String[] {"other", "domain", "worker"},
                new String[] {"task", "other", "worker"}, new String[] {"task", "domain", "other"})) {
            assertThatThrownBy(() -> new Call(actor, arguments[0], arguments[1], arguments[2], slot, DEADLINE,
                    workflow)).isInstanceOf(StatusRuntimeException.class);
        }
        var revision = target.acknowledged("v1");
        assertThat(new Recorded(slot, CatalogWriteObjectState.RESERVED, Optional.empty()).revision()).isEmpty();
        assertThat(new Recorded(slot, CatalogWriteObjectState.ACKNOWLEDGED, Optional.of(revision)).revision())
                .contains(revision);
        assertThatThrownBy(() -> new Recorded(slot, CatalogWriteObjectState.ACKNOWLEDGED, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Recorded(slot, CatalogWriteObjectState.RESERVED, Optional.of(revision)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Recorded(slot, CatalogWriteObjectState.ACKNOWLEDGED,
                Optional.of(new ExactObjectRevision(StorageType.S3, "cc".repeat(32), target.objectKey(),
                        "v1", 64)))).isInstanceOf(IllegalArgumentException.class);

        ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", 1).usePlaintext().build();
        try {
            var client = new LanceOrdinarySlotClient(channel, ReadRoute.getDefaultInstance());
            assertThatThrownBy(() -> client.verify(call, revision, "bb".repeat(32)))
                    .isInstanceOf(StatusRuntimeException.class);
            var otherTarget = new ExactObjectRevision.Target(StorageType.S3, "cc".repeat(32),
                    target.objectKey(), 64);
            assertThatThrownBy(() -> client.acknowledge(call, otherTarget.acknowledged("v1")))
                    .isInstanceOf(StatusRuntimeException.class);
        } finally {
            channel.shutdownNow();
        }
    }

    @Test
    void publicationTransferRequiresTheExactAcceptedQueryBaseAndWinnerCohort() throws Exception {
        var reservation = reservation(3);
        var winner = winner(0, "task-0", 2);
        var publication = publication(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND, reservation, winner);
        var invocation = invocation(publication);
        var deployment = new SourceCatalogDeployment("lake", "inc-lake", 1);
        var worker = new WorkerExecutionIdentity("11111111-1111-4111-8111-111111111111",
                "22222222-2222-4222-8222-222222222222");
        var workflow = MetaCallDeadline.start(DEADLINE, Duration.ofSeconds(10));
        ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", 1).usePlaintext().build();
        try {
            var client = new LanceOrdinarySlotClient(channel, ReadRoute.getDefaultInstance());
            var permit = permit(OWNER, CHILD, QUALITY_SCOPE, 1, 7);
            assertThatCode(() -> transfer(client, permit, invocation, List.of("aa".repeat(32)), "worker-1", worker,
                    deployment, workflow)).doesNotThrowAnyException();

            for (var changed : List.of(
                    permit(OWNER, "ee".repeat(32), QUALITY_SCOPE, 1, 7),
                    permit(new DdlOwner(new ExecutionAnchor("other", "coordinator", "process", 3,
                            NOW.minusSeconds(10), NOW.plusSeconds(120)), "19".repeat(32), 1),
                            CHILD, QUALITY_SCOPE, 1, 7),
                    permit(OWNER, CHILD, QUALITY_SCOPE, 1, 8),
                    permit(OWNER, CHILD, QUALITY_SCOPE, 2, 7),
                    permit(OWNER, CHILD, new Scope("other", "alice", 7, "lake", "inc-lake", "sales",
                            "orders", TABLE_UUID), 1, 7),
                    permit(OWNER, CHILD, new Scope("tenant", "alice", 7, "other", "inc-lake", "sales",
                            "orders", TABLE_UUID), 1, 7),
                    permit(OWNER, CHILD, new Scope("tenant", "alice", 7, "lake", "other", "sales",
                            "orders", TABLE_UUID), 1, 7),
                    permit(OWNER, CHILD, new Scope("tenant", "alice", 7, "lake", "inc-lake", "other",
                            "orders", TABLE_UUID), 1, 7),
                    permit(OWNER, CHILD, new Scope("tenant", "alice", 7, "lake", "inc-lake", "sales",
                            "other", TABLE_UUID), 1, 7))) {
                assertThatThrownBy(() -> transfer(client, changed, invocation, List.of("aa".repeat(32)),
                        "worker-1", worker, deployment, workflow))
                        .isInstanceOf(SecurityException.class)
                        .hasMessageContaining("accepted query");
            }
            for (var seals : List.of(List.<String>of(), List.of("aa".repeat(32), "bb".repeat(32)))) {
                assertThatThrownBy(() -> transfer(client, permit, invocation, seals, "worker-1", worker,
                        deployment, workflow))
                        .isInstanceOf(SecurityException.class)
                        .hasMessageContaining("accepted query");
            }
        } finally {
            channel.shutdownNow();
        }
    }

    @Test
    void appendAndOverwriteRequireExactBaseMembershipAndUniqueWinnerEvidence() {
        var create = publication(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, reservation(0),
                winner(0, "task-0", 2));
        assertThat(create.rows()).isEqualTo(2);
        assertThat(create.appendedRows()).isEqualTo(2);
        assertThat(create.inheritedMembership()).isEmpty();
        assertThat(create.transactionId()).isEqualTo(publication(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE,
                reservation(0), winner(0, "task-0", 2)).transactionId());
        assertThat(create.transactionId()).isNotEqualTo(publication(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE,
                reservation(0, "ee".repeat(32)), winner(0, "task-0", 2)).transactionId());
        assertThat(create.transactionRelativePath()).startsWith("_transactions/0-");

        var append = publication(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND, reservation(3),
                winner(0, "task-0", 2), winner(1, "task-1", 3));
        assertThat(append.appendedRows()).isEqualTo(5);
        assertThat(append.rows()).isEqualTo(15);
        assertThat(append.appendedRows()).isEqualTo(5);
        assertThat(append.inheritedMembership()).isEqualTo(PARENT);
        assertThat(append.transactionRelativePath()).startsWith("_transactions/3-");
        assertThat(append.updatesStableRows()).isFalse();
        var overwrite = publication(LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE, reservation(3),
                winner(0, "task-0", 3));
        assertThat(overwrite.rows()).isEqualTo(3);
        assertThat(overwrite.inheritedMembership()).isEmpty();

        var validReservation = reservation(3);
        var validWinner = winner(0, "task-0", 2);
        assertThatThrownBy(() -> publication(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, validReservation,
                validWinner)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> publication(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND, reservation(0),
                winner(0, "task-0", 2))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceOrdinaryPublication(validReservation, List.of(validWinner), 1,
                Optional.empty(), LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND))
                .isInstanceOf(IllegalArgumentException.class);
        for (var manifest : List.of(
                new ExactReceipt(baseManifest().uri(), baseManifest().revision(), "35".repeat(32)),
                new ExactReceipt(ROOT + "/_pangrova/prepared/other.manifest", baseManifest().revision(),
                        baseManifest().sha256()))) {
            assertThatThrownBy(() -> new LanceOrdinaryPublication(validReservation, List.of(validWinner), 1,
                    Optional.of(manifest), LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("accepted manifest");
        }
        assertThatThrownBy(() -> new LanceOrdinaryPublication(validReservation, List.of(
                winner(0, "task-0", 2), winner(1, "task-0", 2)), 1, Optional.of(baseManifest()),
                LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unique elected cohort");
        assertThatThrownBy(() -> new LanceOrdinaryPublication(validReservation, List.of(
                winner(0, "task-a", 2), winner(0, "task-b", 2)), 1, Optional.of(baseManifest()),
                LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unique elected cohort");
        assertThatThrownBy(() -> new LanceOrdinaryPublication(validReservation, List.of(
                new LanceOrdinaryPublication.Winner(attempt(0, "task-a"), List.of(data(0, 0)),
                        transaction(0), 1, 1),
                new LanceOrdinaryPublication.Winner(attempt(1, "task-b"), List.of(data(1, 0)),
                        transaction(0), 1, 1)), 1, Optional.of(baseManifest()),
                LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("distinct original remote keys");
        var duplicate = transaction(0);
        assertThatThrownBy(() -> new LanceOrdinaryPublication.Winner(attempt(0, "task-0"), List.of(duplicate),
                duplicate, 1, 1)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("actual closed file cohort");

        var observed = ByteString.EMPTY;
        OrdinaryInitialCandidate candidate = OrdinaryPublicationWire.encodeCandidate(
                new byte[] {7}, new byte[] {8}, 2, observed);
        var finalObjects = LanceOrdinaryFinalObjects.Candidate.from(candidate);
        var outputs = finalObjects.outputs(create);
        assertThat(outputs).extracting(LanceOrdinaryFinalObjects.Output::relativePath)
                .containsExactly(create.transactionRelativePath(), create.reservation().manifestRelativePath());
        assertThat(outputs.get(0).sha256()).isEqualTo(
                HexFormat.of().formatHex(ProtocolChecksums.sha256(new byte[] {7}).getDigest().toByteArray()));
        assertThat(finalObjects.outputs(create)).isEqualTo(outputs);
        assertThatThrownBy(() -> LanceOrdinaryFinalObjects.Candidate.from(
                OrdinaryPublicationWire.encodeCandidate(new byte[] {7}, new byte[] {8}, 3, observed))
                .outputs(create)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("candidate rows");
        assertThatThrownBy(() -> LanceOrdinaryFinalObjects.Candidate.from(
                OrdinaryPublicationWire.encodeCandidate(new byte[] {7}, new byte[] {8}, 2, observed,
                        List.of("data/a.lance"))).outputs(create))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Removed DATA objects");
    }

    private static LancePublicationTransfer transfer(LanceOrdinarySlotClient client, WriteQualityRules.Permit permit,
            LanceOrdinaryPublicationInvocation invocation, List<String> seals, String workerId,
            WorkerExecutionIdentity worker, SourceCatalogDeployment deployment, MetaCallDeadline workflow) {
        return new LancePublicationTransfer(client, permit, invocation, null, seals, workerId, worker, deployment,
                DEADLINE, workflow, "99".repeat(32));
    }

    private static WriteQualityRules.Permit permit(DdlOwner owner, String commitFingerprint, Scope scope,
            long catalogRevision, long expectedHeadRevision) {
        return new WriteQualityRules.Permit(new WriteQualityRules.Original(owner, "21".repeat(32), scope,
                catalogRevision, expectedHeadRevision, commitFingerprint), 8, Optional.empty());
    }

    private static LanceOrdinaryPublicationInvocation invocation(LanceOrdinaryPublication publication) {
        var reservation = publication.reservation();
        var issuance = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                "f".repeat(32), 0, "", "https://worker", new byte[32]);
        return new LanceOrdinaryPublicationInvocation(issuance, publication);
    }

    private static SourcePublicationReservation reservation(long version) {
        return reservation(version, CHILD);
    }

    private static SourcePublicationReservation reservation(long version, String fingerprint) {
        return new SourcePublicationReservation(state(version), "query", fingerprint,
                "_pangrova/prepared/" + fingerprint + ".manifest",
                version == 0 ? Optional.empty() : Optional.of(snapshot(version)), SCOPE,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    private static SourceTableState state(long version) {
        return new SourceTableState(KEY, TABLE_UUID.toString(), ROOT, 1, version == 0 ? 1 : 7, version,
                version == 0 ? 0 : 10, SCHEMA, new byte[] {1});
    }

    private static AcceptedSourceSnapshot snapshot(long version) {
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "inc-lake", 1), "tenant",
                TABLE_UUID.toString(), 1, ROOT, version, PARENT_MANIFEST_PATH, PARENT_MANIFEST_SHA, SCHEMA,
                128, "V2", PARENT, 1, SCOPE);
    }

    private static LanceOrdinaryPublication publication(LanceWriteOperation operation,
            SourcePublicationReservation reservation, LanceOrdinaryPublication.Winner... winners) {
        Optional<ExactReceipt> baseManifest = reservation.base().version() == 0
                ? Optional.empty() : Optional.of(baseManifest());
        return new LanceOrdinaryPublication(reservation, List.of(winners), 1, baseManifest, operation);
    }

    private static LanceOrdinaryPublication.Winner winner(int partition, String task, long rows) {
        return winnerAttempt(attempt(partition, task), rows);
    }

    private static LanceOrdinaryPublication.Winner winnerAttempt(TaskAttemptId attempt, long rows) {
        int partition = attempt.getPartitionId();
        return new LanceOrdinaryPublication.Winner(attempt, rows == 0 ? List.of()
                : List.of(data(partition, 0)), transaction(partition), rows, rows == 0 ? 0 : rows * 4);
    }

    private static TaskAttemptId attempt(int partition, String task) {
        return TaskAttemptId.newBuilder().setQueryOrJobId("query").setTaskId(task).setStageId(0)
                .setPartitionId(partition).setPlanEpoch(2).setControlEpoch(3).setFencingToken(4)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("process").setFencingToken(3))
                .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("domain").setIncarnationId("worker")).build();
    }

    private static ExactReceipt baseManifest() {
        return new ExactReceipt(ROOT + "/" + PARENT_MANIFEST_PATH, new ExactObjectRevision(StorageType.S3, SCOPE,
                "sales/orders/" + PARENT_MANIFEST_PATH, "manifest-v1", 128),
                HexFormat.of().formatHex(PARENT_MANIFEST_SHA));
    }

    private static ExactReceipt data(int partition, int ordinal) {
        String path = "data/worker-" + partition + "-" + ordinal + ".lance";
        return new ExactReceipt(ROOT + "/" + path, new ExactObjectRevision(StorageType.S3, SCOPE,
                "sales/orders/" + path, "data-" + partition + "-" + ordinal, 64), "55".repeat(32));
    }

    private static ExactReceipt transaction(int partition) {
        String path = "staging/write/" + partition + "/transaction-" + "66".repeat(32) + ".pb";
        return new ExactReceipt(ROOT + "/" + path, new ExactObjectRevision(StorageType.S3, SCOPE,
                "sales/orders/" + path, "txn-" + partition, 32), "66".repeat(32));
    }

}
