package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRealtimeEventInitializationIntent;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceMutationCandidate;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.ObserveRealtimeEventInitializationResult;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationResult;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class NativeRealtimeEventInitializationCodecTest {
    private static final String ROUTE = Sha256Digests.sha256Hex("route");
    private static final String BASE = Sha256Digests.sha256Hex("empty create");
    private static final String NEXT = Sha256Digests.sha256Hex("event init");
    private static final String TRANSACTION = "8fa7bc7a-c1cf-4fd3-a480-8fadb8dbf988";
    private static final String ORIGINAL_TRANSACTION = "8fa7bc7a-c1cf-4fd3-a480-8fadb8dbf989";
    private static final String MANIFEST_PATH = "_pangrova/prepared/" + BASE + ".manifest";

    /** Ordinary wire projection only; these fixture bytes are not an SDK qualification. */
    @ParameterizedTest
    @EnumSource(value = StorageType.class, names = {"S3", "OSS"})
    void retainsOriginalEmptyCreateAndBothIndependentMetadataReceipts(StorageType provider) throws Exception {
        String root = provider.name().toLowerCase(java.util.Locale.ROOT) + "://bucket/db/t";
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(3)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(bytes("catalog"))).build();
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId("coord")
                .setOwnerIncarnation("instance-1").setFencingToken(7).build();
        var worker = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId("worker-domain")
                .setIncarnationId("worker-incarnation").build();
        var observer = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId("observer-domain")
                .setIncarnationId("observer-incarnation").build();
        var schema = HexFormat.of().parseHex(Sha256Digests.sha256Hex("schema"));
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 1, root, 1, MANIFEST_PATH,
                HexFormat.of().parseHex(Sha256Digests.sha256Hex("manifest")), schema, 8,
                "V2", BASE, 3, ROUTE);
        var scope = new CatalogObjectMembership.Scope(ROUTE, root);
        var members = List.<CatalogObjectMembership.Receipt>of();
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot),
                receipt(provider, root, MANIFEST_PATH, "manifest-version", "manifest"), 0,
                CatalogObjectMembership.retained(scope, members.iterator()).digest(scope));
        var source = NativeDatasetMutationCodec.bind(snapshot, catalog, closure, List.of(),
                LanceMutationIntent.newBuilder().setPublicationIntentId(NEXT).setTransactionUuid(TRANSACTION)
                        .setTimestampEpochNanos(1_800_000_000_000_000_000L).build());
        var baseTxn = receipt(provider, root, "_transactions/0-" + ORIGINAL_TRANSACTION + ".txn", "original-txn-version", "base-txn");
        var request = PrepareRealtimeEventInitializationRequest.newBuilder().setCatalog(catalog)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("user"))
                .setSource(source).setBaseTransaction(NativeDatasetReadReceiptCodec.encodeObject(root, baseTxn))
                .setExecutionId("execution").setExecutionOwner(owner).setControlEpoch(4).setDeadlineEpochMs(2000)
                .setStageBytes(NativeDatasetMutationCodec.MAX_METADATA_BYTES)
                .setTargetWorkerId("worker").setTargetWorker(worker).build();
        var table = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "t")),
                snapshot.tableId(), root, snapshot.generation(), 2, 1, 0, schema, new byte[] {1});
        var target = new SourceTableState(table.key(), table.tableId(), root, table.generation(),
                3, 2, 0, schema, new byte[] {2});
        var intent = new SourceRealtimeEventInitializationIntent(
                "execution", new SourceSnapshot(table, snapshot), target);
        var original = SourceMutationEvidence.Request.event(intent, request);
        original.requireOriginalClosure(closure);
        original.requireOriginalEventTransaction(baseTxn, intent);
        assertThat(SourceMutationEvidence.Request.reopenEvent(intent, original.bytes()).same(original)).isTrue();
        var reservation = new SourcePublicationReservation(table, "execution", NEXT,
                "_pangrova/prepared/" + NEXT + ".manifest", Optional.of(snapshot), ROUTE,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        var candidate = LanceMutationCandidate.newBuilder().setSourceManifestSha256(
                source.getAcceptedSnapshot().getManifestSha256())
                .setCandidateManifestBytes(ByteString.copyFromUtf8("next"))
                .setCandidateManifestSha256(ProtocolChecksums.sha256(bytes("next")))
                .setIntent(source.getIntent()).setTransactionSha256(ProtocolChecksums.sha256(bytes("txn")))
                .setTransactionRelativePath("_transactions/1-" + TRANSACTION + ".txn").build();
        var joined = PrepareRealtimeEventInitializationResult.newBuilder()
                .setTransactionBytes(ByteString.copyFromUtf8("txn"))
                .setManifestSha256(candidate.getSourceManifestSha256()).setNewVersion(2L).setSdkJoined(true)
                .setCandidate(candidate).setEventStoreIncarnation("official-directory").build();
        var issued = new SourceMutationEvidence.Issuance(reservation,
                new SourcePrepareInvocation("execution", NEXT, "a".repeat(32), 0, "", "worker", original.digest()),
                original, Optional.empty(), true);
        var joinedEvidence = SourceMutationEvidence.joinEvent(issued, joined);
        assertThat(original.reopenResponse(joinedEvidence.bytes()).same(joinedEvidence)).isTrue();
        var frozen = issued.joined(joinedEvidence);
        var manifest = receipt(provider, root, reservation.manifestRelativePath(), "next-manifest-version", "next");
        var transaction = receipt(provider, root, candidate.getTransactionRelativePath(), "next-txn-version", "txn");
        assertThat(frozen.frozenEventOutput(SourceMutationOutputKind.MANIFEST).output()
                .verified(manifest.revision(), manifest.sha256())).isEqualTo(manifest);
        assertThat(frozen.frozenEventOutput(SourceMutationOutputKind.TRANSACTION).output()
                .verified(transaction.revision(), transaction.sha256())).isEqualTo(transaction);
        var observe = NativeRealtimeEventInitializationCodec.observe(
                reservation, request, joined, manifest, transaction,
                owner, 4, 3000, "observer", observer);
        var response = ObserveRealtimeEventInitializationResult.newBuilder()
                .setJoinedResponseSha256(observe.getJoinedResponseSha256())
                .setOriginalManifestSha256(candidate.getSourceManifestSha256())
                .setCandidateManifestSha256(candidate.getCandidateManifestSha256())
                .setCandidateTransaction(observe.getCandidateTransaction()).setVersion(2L)
                .setEventStoreIncarnation(joined.getEventStoreIncarnation()).setSdkJoined(true).build();
        NativeRealtimeEventInitializationCodec.requireObservationResult(observe,
                ObserveRealtimeEventInitializationResult.parseFrom(response.toByteArray()));
    }

    private static ExactReceipt receipt(StorageType provider, String root, String relative,
            String version, String content) {
        return new ExactReceipt(root + "/" + relative,
                new ExactObjectRevision(provider, ROUTE, "db/t/" + relative, version, bytes(content).length),
                Sha256Digests.sha256Hex(content));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
