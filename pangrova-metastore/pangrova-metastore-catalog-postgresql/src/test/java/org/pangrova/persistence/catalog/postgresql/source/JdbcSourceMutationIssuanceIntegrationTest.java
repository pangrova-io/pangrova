package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.enums.SourceScalarIndexKind;
import com.google.protobuf.ByteString;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence;
import org.pangrova.protocol.catalog.LanceOfficialIndexProposal;
import org.pangrova.protocol.catalog.LanceOfficialIndexCommandProof;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.catalog.LanceSdkScalarIndexRoster.Fragment;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.NativeDatasetMutationCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.catalog.NativeRowDeletionObservationCodec;
import org.pangrova.protocol.catalog.SourceMutationOutput;
import org.pangrova.protocol.catalog.SourceRowDeletionAuthority;
import org.pangrova.protocol.catalog.SourceExactClosureAck;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceMutationCandidate;
import org.pangrova.protocol.v2.LanceBm25TokenizerProfile;
import org.pangrova.protocol.v2.LanceIvfFlatL2Spec;
import org.pangrova.protocol.v2.LanceOfficialIndexRowDomain;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
import org.pangrova.protocol.v2.LanceUtf8Bm25Spec;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.LanceMutationSource;
import org.pangrova.protocol.v2.LanceObservedMutationManifest;
import org.pangrova.protocol.v2.LanceObservedMutationMember;
import org.pangrova.protocol.v2.LanceObservedSchemaField;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceScalarIndexMemberFact;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareResult;
import org.pangrova.protocol.v2.LanceScalarIndexSdkSegment;
import org.pangrova.protocol.v2.ObserveRowDeletionResult;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionResult;
import org.pangrova.protocol.v2.SchemaEvolutionOperation;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.PostgresCommitWireFault;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

/** Real PostgreSQL migration, ownership and issuance; receipt/SDK bytes are ordinary wire fixtures. */
class JdbcSourceMutationIssuanceIntegrationTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("lake", "instance", 1);
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "db", "records");
    private static final byte[] SCHEMA = HexFormat.of().parseHex("ab".repeat(32));
    private static final SecurityContext SECURITY = SecurityContext.newBuilder().setTenantId("tenant")
            .setPrincipal("writer").build();
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
            .setConnectorProvider("lance").setCatalogIncarnationId("instance").setCatalogRevision(1)
            .setConfigurationFingerprint(ProtocolChecksums.sha256(bytes("catalog"))).build();
    private static final Duration LEASE = Duration.ofMinutes(5);
    private static final ByteString MANIFEST = ByteString.copyFromUtf8("fixture-mutation-manifest");
    private static final ByteString TRANSACTION = ByteString.copyFromUtf8("fixture-mutation-transaction");

    @Test
    void joinedCreateCannotBeReplayedWithAReplacementDataList() throws Exception {
        var fixture = fixture("changed-parent-ack");
        try (var connection = fixture.source().getConnection()) {
            var base = new SourceTableState(KEY, "table-id", ROOT, 1, 1, 0, 0, SCHEMA, new byte[]{1});
            String scope = JdbcSourceNamespace.exactRevisionScope(connection, DEPLOYMENT, ROOT);
            String fingerprint = "1".repeat(64);
            var reservation = new SourcePublicationReservation(base, "initial", fingerprint,
                    "_pangrova/prepared/" + fingerprint + ".manifest", Optional.empty(), scope);
            var retained = JdbcSourcePreparationInvocations.originalOrdinary(connection, reservation).orElseThrow();
            assertThat(retained.removedDataPaths()).isEmpty();
            var original = retained.joined().orElseThrow();
            JdbcSourcePreparationInvocations.acknowledge(connection, reservation, retained.issuance(), original);
            assertThatThrownBy(() -> JdbcSourcePreparationInvocations.acknowledge(connection, reservation,
                    retained.issuance(), original, ByteString.EMPTY, List.of("data/first.lance")))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("replay conflicts");
            try (var update = connection.createStatement()) {
                assertThatThrownBy(() -> update.executeUpdate("""
                        UPDATE managed_source_prepare_invocations SET removed_data_paths=ARRAY['data/first.lance']
                        WHERE execution_id='initial'
                        """)).isInstanceOf(java.sql.SQLException.class).hasMessageContaining("ACK is immutable");
            }
        }
    }

    @Test
    void rowDeletionReopensExactOriginalSelectionAndJoinedBytesAfterOwnerChange() throws Exception {
        var setup = prepareRow("row-deletion");
        var fixture = setup.fixture();
        var issued = setup.issued();
        fixture.moveOwner();
        var retained = fixture.catalog().reopenRowDeletionIntent(setup.intent().executionId(),
                setup.intent().base(), SECURITY.getPrincipal(), setup.authorization()).orElseThrow();
        assertThat(retained.stableRowIds()).containsExactlyElementsOf(setup.intent().stableRowIds());
        assertThat(retained.target().payload()).containsExactly(setup.intent().target().payload());
        var recovered = fixture.catalog().reopenRowDeletion(retained).orElseThrow();
        assertThat(recovered.request()).isEqualTo(issued.request());
        assertThat(recovered.joined()).isEqualTo(issued.joined());
        assertThat(recovered.firstDispatch()).isFalse();
        assertThat(fixture.catalog().load(KEY).orElseThrow().version()).isOne();
        requireStored(fixture.source(), setup.intent().executionId(), "DELETE_ROWS", 1L);
    }

    @Test
    void lostRowOutputCommitReplyReopensOnlyTheOriginalVersionUnderCurrentAuthority() throws Exception {
        var source = (PGSimpleDataSource) MigratedPostgres.create();
        var setup = prepareRow("row-ack-reconciliation", source);
        var fixture = setup.fixture();
        var catalog = fixture.catalog();
        var intent = setup.intent();
        var issued = setup.issued();
        for (var kind : List.of(SourceMutationOutputKind.TRANSACTION, SourceMutationOutputKind.MANIFEST)) {
            var output = SourceMutationOutput.frozenRowDeletion(
                    issued.reservation(), issued.request(), issued.joined().orElseThrow(), kind).output();
            catalog.reserveRowOutput(intent, issued, output);
            catalog.startRowOutput(intent, issued, output);
            var revision = output.target().acknowledged("fixture-" + kind.name());
            boolean retire = kind == SourceMutationOutputKind.MANIFEST;
            try (var wire = new PostgresCommitWireFault(source.getServerNames()[0], source.getPortNumbers()[0])) {
                var relayed = newCatalog(relay(source, wire), fixture.owner());
                var caller = Executors.newSingleThreadExecutor();
                try {
                    wire.armCommitResponseLoss();
                    var ack = caller.submit(() -> relayed.acknowledgeRowOutput(intent, issued, output, revision));
                    try {
                        assertThat(wire.awaitActualCommit()).isTrue();
                        assertThat(catalog.acknowledgedRowOutput(intent, issued, output)).isEqualTo(revision);
                        if (retire) assertThat(fixture.anchors().yield(fixture.owner().get())).isTrue();
                    } finally {
                        wire.allowReconciliation();
                    }
                    if (retire) {
                        assertThatThrownBy(() -> ack.get(10, TimeUnit.SECONDS))
                                .hasCauseInstanceOf(ExecutionOwnerLostException.class);
                    } else {
                        ack.get(10, TimeUnit.SECONDS);
                        assertThatThrownBy(() -> catalog.startRowOutput(intent, issued, output))
                                .isInstanceOf(IllegalStateException.class);
                        assertThatThrownBy(() -> catalog.acknowledgeRowOutput(intent, issued, output,
                                output.target().acknowledged("another-version")))
                                .isInstanceOf(IllegalStateException.class);
                        assertThat(catalog.acknowledgedRowOutput(intent, issued, output)).isEqualTo(revision);
                    }
                } finally {
                    caller.shutdownNow();
                }
            }
        }
    }

    private static PGSimpleDataSource relay(PGSimpleDataSource source, PostgresCommitWireFault wire) {
        var relayed = new PGSimpleDataSource();
        relayed.setURL(source.getURL());
        relayed.setServerNames(new String[]{java.net.InetAddress.getLoopbackAddress().getHostAddress()});
        relayed.setPortNumbers(new int[]{wire.port()});
        relayed.setUser(source.getUser());
        relayed.setPassword(source.getPassword());
        relayed.setCurrentSchema(source.getCurrentSchema());
        relayed.setSslMode("disable");
        relayed.setGssEncMode("disable");
        return relayed;
    }

    @Test
    void observedInlineDeletionPublishesSurvivingOriginalMemberAndReopensIdentically() throws Exception {
        verifyRowPublication(MigratedPostgres.create());
    }

    /** Also exercised against a separately owned real PostgreSQL database with the same migrations. */
    static void verifyRowPublication(DataSource source) throws Exception {
        var setup = prepareRow("row-publication", source);
        var fixture = setup.fixture();
        var issued = setup.issued();
        var catalog = fixture.catalog();
        fixture.moveOwner();
        var intent = catalog.reopenRowDeletionIntent(setup.intent().executionId(),
                setup.intent().base(), SECURITY.getPrincipal(), setup.authorization()).orElseThrow();
        var recovered = catalog.reopenRowDeletion(intent).orElseThrow();
        var manifest = verifyFixtureOutput(catalog, intent, recovered, SourceMutationOutputKind.MANIFEST);
        var transaction = verifyFixtureOutput(catalog, intent, recovered, SourceMutationOutputKind.TRANSACTION);
        var old = catalog.acceptedExactClosure(intent.base().reference()).orElseThrow();
        var baseMembers = members(catalog, intent.base().reference());
        assertThat(baseMembers).hasSize(2);
        assertThat(old.dataObjects()).isEqualTo(2);
        var kept = baseMembers.get(1);
        var request = NativeRowDeletionObservationCodec.bind(issued.reservation(), issued.request(),
                issued.joined().orElseThrow(), manifest, transaction, owner(fixture), 2,
                fixture.owner().get().expiresAt().toEpochMilli());
        var response = ObserveRowDeletionResult.newBuilder()
                .setJoinedResponseSha256(request.getJoinedResponseSha256())
                .setBase(wireManifest(1, 2, request.getPreparation().getSource().getExactReceipts().getManifest(),
                        baseMembers))
                .setCandidate(wireManifest(2, 1, request.getCandidateManifest(), List.of(kept)))
                .setTransaction(request.getCandidateTransaction()).addAllRemovedStableIds(intent.stableRowIds())
                .setSdkJoined(true).build();
        var observation = NativeRowDeletionObservationCodec.qualify(recovered, request, response, catalog);
        // Actual PostgreSQL adoption; the provider/native bytes above are bounded wire test fixtures.
        var published = catalog.adoptRowDeletion(intent, recovered, observation);
        assertThat(catalog.load(KEY).orElseThrow().version()).isEqualTo(2);
        assertThat(published.table().rows()).isOne();
        assertThat(published.reference().schemaSha256()).containsExactly(intent.base().reference().schemaSha256());
        assertThat(members(catalog, published.reference())).containsExactly(kept);
        assertThat(members(catalog, intent.base().reference())).containsExactlyElementsOf(baseMembers);
        var newClosure = catalog.acceptedExactClosure(published.reference()).orElseThrow();
        assertThat(newClosure.dataObjects()).isOne();
        assertThat(newClosure.manifest()).isEqualTo(manifest);
        assertThat(newClosure.dataMembershipSha256()).isEqualTo(observation.proof().retainedMembershipSha256());
        fixture.moveOwner();
        // Use a new catalog instance on the same real database, not an in-memory
        // result or the original writer's cached receipt state.
        catalog = newCatalog(fixture.source(), fixture.owner());
        var replay = catalog.adoptRowDeletion(intent, catalog.reopenRowDeletion(intent).orElseThrow(), observation);
        assertThat(replay.reference().membershipId()).isEqualTo(published.reference().membershipId());
        assertThat(replay.table().rows()).isOne();
        requireObserved(fixture.source(), intent.executionId(), request.toByteArray(), response.toByteArray());
        var append = catalog.reopenOrdinaryAppendBase(replay.table());
        assertThat(append.manifest()).isEqualTo(manifest);
        assertThat(append.snapshot().reference().membershipId()).isEqualTo(replay.reference().membershipId());
        assertThatThrownBy(() -> fixture.catalog().reopenOrdinaryAppendBase(intent.base().table()))
                .isInstanceOf(IllegalStateException.class);
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT ordinary_append_mutation_parent(p),
                    ordinary_append_mutation_parent(jsonb_populate_record(p, '{"state":"PREPARED"}')),
                    ordinary_append_mutation_parent(jsonb_populate_record(p, '{"row_count":2}')),
                    ordinary_append_mutation_parent(jsonb_populate_record(p, '{"manifest_size":1}')),
                    oss_lance_row_parent(p),
                    ordinary_append_mutation_parent(jsonb_populate_record(p,
                        jsonb_build_object('dataset_uri',replace(p.dataset_uri,'s3://','oss://'))))
                FROM managed_source_publications p WHERE p.fingerprint=?
                """)) {
            query.setString(1, replay.reference().membershipId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBoolean(1)).isTrue();
                for (int column = 2; column <= 6; column++) {
                    assertThat(row.getObject(column)).isEqualTo(false);
                }
            }
        }

        // The candidate only references its surviving original physical
        // member. The manifest and complete closure still belong to this
        // exact new publication, not to an inferred latest provider version.
        requireExactRead(catalog, replay.reference(), 1, 1, List.of(kept), newClosure);

        // Empty projection (e.g. partition positions only) retains the exact
        // manifest and complete closure identity without claiming any files.
        requireExactRead(catalog, replay.reference(), 1, 1, List.of(), newClosure);

        // A separately retained original version can still read the whole
        // fragment omitted by the newer version. A single selected member
        // never claims the original two-file complete closure.
        requireExactRead(catalog, intent.base().reference(), 0, 1, List.of(baseMembers.get(0)), old);
        requireExactRead(catalog, intent.base().reference(), 1, 1, List.of(kept), old);
    }

    private static void requireExactRead(JdbcManagedSourceCatalog catalog, AcceptedSourceSnapshot reference,
            long partitionId, long physicalRows, List<ExactReceipt> expected,
            AcceptedSourceClosure complete) {
        var requirements = new NativeDatasetReadReceiptPort.Requirements(SourceRetentionIdentity.from(reference),
                partitionId, physicalRows, expected.stream().map(member ->
                        new NativeDatasetReadReceiptPort.ObjectRequirement(
                                member.uri().substring(reference.datasetUri().length() + 1),
                                member.revision().sizeBytes())).toList());
        var selected = catalog.selectAcceptedExactMembers(reference, requirements.required(reference));
        assertThat(selected.receipts()).containsExactlyElementsOf(expected);
        assertThat(selected.closure()).isEqualTo(complete);
        var wireReference = SourceSnapshotCodec.encode(reference, CATALOG);
        var partition = ScanPartitionDetail.newBuilder().setPartitionId(partitionId).setPhysicalRows(physicalRows)
                .setAcceptedSnapshot(wireReference).setManifestSha256(wireReference.getManifestSha256())
                .setPhysicalSchemaSha256(wireReference.getPhysicalSchemaSha256()).build();
        var bound = NativeDatasetReadReceiptCodec.bind(partition,
                new NativeDatasetReadReceiptPort.Hydrated(reference, requirements, selected));
        assertThat(bound.toBuilder().clearExactReadReceipts().build()).isEqualTo(partition);
        var decoded = NativeDatasetReadReceiptCodec.decode(bound, requirements);
        assertThat(decoded.manifest()).isEqualTo(complete.manifest());
        assertThat(decoded.objects()).containsExactlyElementsOf(expected);
        assertThat(decoded.selectedMembershipSha256()).isEqualTo(selected.selectedMembershipSha256());
        assertThat(decoded.completeDataObjects()).isEqualTo(complete.dataObjects());
        assertThat(decoded.completeMembershipSha256()).isEqualTo(complete.dataMembershipSha256());
        assertThat(NativeDatasetReadReceiptCodec.decodeOriginalSelection(bound)).isEqualTo(decoded);
    }

    private record RowFixture(Fixture fixture, SourceRowDeletionIntent intent,
            SourceRowDeletionAuthority.Issued issued, byte[] authorization) {}

    private static RowFixture prepareRow(String execution) throws Exception {
        return prepareRow(execution, MigratedPostgres.create());
    }

    private static RowFixture prepareRow(String execution, DataSource source) throws Exception {
        var fixture = fixture(execution, source);
        var base = fixture.catalog().snapshot(fixture.catalog().load(KEY).orElseThrow());
        var target = new SourceTableState(KEY, "table-id", ROOT, 1, 3, 2, 1, SCHEMA, new byte[]{2});
        var intent = new SourceRowDeletionIntent(fixture.owner().get().executionId(), base, target, List.of(15L));
        var selected = source(fixture, base.reference());
        var request = PrepareRowDeleteRequest.newBuilder().setCatalog(CATALOG).setSecurity(SECURITY)
                .setDatasetUri(ROOT).setVersion(1).setManifestSha256(selected.getAcceptedSnapshot().getManifestSha256())
                .setSource(selected).setExecutionId(intent.executionId()).setExecutionOwner(owner(fixture))
                .setControlEpoch(1).setDeadlineEpochMs(fixture.owner().get().expiresAt().toEpochMilli())
                .addAllStableRowIds(intent.stableRowIds()).build();
        var declaration = new WriteDeclarationSnapshot(TABLE, "ab".repeat(32), "ab".repeat(32), false);
        var authorization = DeferredAuthorizationScopeCodec.encode(new DeferredAuthorizationScope(List.of(
                new DeferredAuthorizationScope.TablePermission(TABLE, Set.of("label"), Privilege.SELECT,
                        AuthorizedReadMode.RAW_READ, DeferredAuthorizationScope.PolicySnapshot.empty()),
                new DeferredAuthorizationScope.TablePermission(TABLE, Set.of(), Privilege.DELETE,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        assertThat(fixture.catalog().reopenRowDeletionIntent(intent.executionId(), base,
                SECURITY.getPrincipal(), authorization)).isEmpty();
        var issued = fixture.catalog().issueRowDeletion(intent, request, "https://worker.fixture", authorization);
        assertThat(issued.firstDispatch()).isTrue();
        var reopened = fixture.catalog().reopenRowDeletion(intent).orElseThrow();
        assertThat(reopened.firstDispatch()).isFalse();
        assertThat(reopened.invocation().invocationId()).isEqualTo(issued.invocation().invocationId());
        assertThat(reopened.request()).isEqualTo(request);
        var candidate = candidate(selected);
        var result = PrepareRowDeleteResult.newBuilder().setTransactionBytes(TRANSACTION)
                .setManifestSha256(request.getManifestSha256()).setNewVersion(2).setCandidate(candidate)
                .setSdkJoined(true).build();
        var joined = fixture.catalog().joinRowDeletion(intent, issued, result);
        assertThat(joined.joined()).contains(result);
        return new RowFixture(fixture, intent, joined, authorization);
    }

    private static List<ExactReceipt> members(JdbcManagedSourceCatalog catalog, AcceptedSourceSnapshot reference) {
        var members = new ArrayList<ExactReceipt>();
        catalog.visitAcceptedExactMembers(reference, members::add);
        return List.copyOf(members);
    }

    private static ExactReceipt verifyFixtureOutput(JdbcManagedSourceCatalog catalog, SourceRowDeletionIntent intent,
            SourceRowDeletionAuthority.Issued issued, SourceMutationOutputKind kind) {
        var output = SourceMutationOutput.frozenRowDeletion(
                issued.reservation(), issued.request(), issued.joined().orElseThrow(), kind).output();
        catalog.reserveRowOutput(intent, issued, output);
        catalog.startRowOutput(intent, issued, output);
        var revision = output.target().acknowledged("fixture-" + kind.name().toLowerCase(java.util.Locale.ROOT));
        catalog.acknowledgeRowOutput(intent, issued, output, revision);
        assertThat(catalog.acknowledgedRowOutput(intent, issued, output)).isEqualTo(revision);
        return catalog.confirmRowOutput(intent, issued, output, revision, output.sha256());
    }

    private static LanceObservedMutationManifest wireManifest(long version, long rows, LanceReadObjectReceipt manifest,
            List<ExactReceipt> members) {
        return LanceObservedMutationManifest.newBuilder().setVersion(version).setRows(rows)
                .setSchemaSha256(checksum(HexFormat.of().formatHex(SCHEMA)))
                .setFieldCodecSha256(checksum(Sha256Digests.sha256Hex("field codec")))
                .setManifest(manifest)
                .addFields(LanceObservedSchemaField.newBuilder().setFieldId(0).setParentFieldId(-1).setName("label")
                        .setSemanticSha256(checksum(Sha256Digests.sha256Hex("string"))))
                .addAllMembers(members.stream().map(receipt -> LanceObservedMutationMember.newBuilder()
                        .setRelativePath(receipt.uri().substring(ROOT.length() + 1))
                        .setBytes(receipt.revision().sizeBytes()).build()).toList()).build();
    }

    private static Checksum checksum(String hex) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(hex))).build();
    }

    private static void requireObserved(DataSource source, String execution, byte[] request, byte[] response)
            throws Exception {
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT m.row_observation_request,m.row_observation_response,m.row_observation_sha256,
                       s.candidate_observation_sha256,s.data_count,s.data_sha256
                FROM managed_source_mutation_preparations m
                JOIN managed_source_exact_closure_seals s USING(fingerprint) WHERE m.execution_id=?
                """)) {
            query.setString(1, execution);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBytes(1)).containsExactly(request);
                assertThat(row.getBytes(2)).containsExactly(response);
                assertThat(row.getBytes(3)).containsExactly(Sha256Digests.sha256().digest(response));
                assertThat(row.getBytes(4)).containsExactly(row.getBytes(3));
                assertThat(row.getLong(5)).isOne();
                assertThat(row.next()).isFalse();
            }
        }
    }

    @Test
    void scalarIndexRetainsOriginalTypedIssuanceWithoutInventingSdkResult() throws Exception {
        var source = MigratedPostgres.create();
        verifyIndexIssuance(source);
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT ordinary_direct_btree_parent(p),
                    (SELECT count(*) FROM managed_lance_btree_invalidations), oss_lance_observed_btree(p),
                    oss_lance_observed_btree(jsonb_populate_record(p, jsonb_build_object(
                        'dataset_uri', replace(p.dataset_uri, 's3://', 'oss://'), 'state', 'ACCEPTED')))
                FROM managed_source_publications p JOIN managed_source_mutation_intents i USING(execution_id)
                WHERE i.operation='CREATE_SCALAR_INDEX' AND p.state='PREPARING'
                """); var rows = query.executeQuery()) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getBoolean(1)).isFalse();
            assertThat(rows.wasNull()).isFalse();
            assertThat(rows.getLong(2)).isZero();
            assertThat(rows.getObject(3)).isEqualTo(false);
            assertThat(rows.getObject(4)).isEqualTo(false);
            assertThat(rows.next()).isFalse();
        }
    }

    /** Real PG original authority; the previously accepted source uses the existing wire fixture.
     * No Native producer result, provider acknowledgement, observation or visible index is fabricated here. */
    static void verifyIndexIssuance(DataSource source) throws Exception {
        var fixture = fixture("scalar-index", source);
        var catalog = fixture.catalog();
        var base = catalog.snapshot(catalog.load(KEY).orElseThrow());
        assertThatThrownBy(() -> catalog.requireInvalidatedBtree(base, "by_label"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("no such invalidated B-tree");
        var table = base.table();
        var target = new SourceTableState(KEY, table.tableId(), ROOT, table.generation(), table.revision() + 1,
                table.version() + 1, table.rows(), table.schemaSha256(), new byte[]{2});
        var closure = catalog.acceptedExactClosure(base.reference()).orElseThrow();
        var proposal = new LanceScalarIndexProposal(fixture.owner().get().executionId(), "writer", base, target,
                closure, members(catalog, base.reference()), 7, "label", "by_label", SourceScalarIndexKind.BTREE,
                new LanceScalarIndexProposal.Budget(1024, 1024 * 1024, 8, 1024 * 1024));
        var owner = fixture.owner().get();
        var lease = new LanceScalarIndexEvidence.Lease(owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), 1, owner.expiresAt().toEpochMilli());
        var worker = new LanceScalarIndexEvidence.Worker("worker", UUID.randomUUID().toString(),
                UUID.randomUUID().toString());
        var request = LanceScalarIndexEvidence.request(proposal, CATALOG, SECURITY, lease, worker,
                1_000_000);
        byte[] scope = DeferredAuthorizationScopeCodec.encode(DeferredAuthorizationScope.raw(
                TABLE, Set.of("label"), TABLE));
        var issued = catalog.issueIndex(request, "https://worker.fixture", scope);
        assertThat(issued.firstDispatch()).isTrue();
        assertThat(issued.joined()).isEmpty();
        var command = org.pangrova.protocol.v2.RuntimeCommand.newBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setCommandType(org.pangrova.protocol.v2.RuntimeCommandType
                        .RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX)
                .setPayload(com.google.protobuf.Any.pack(request.wire())).build();
        catalog.requireIndexCommandProof(org.pangrova.protocol.catalog.LanceScalarIndexCommandProof.from(
                command, worker));
        fixture.moveOwner();
        var recovered = newCatalog(source, fixture.owner()).reopenIndex(proposal).orElseThrow();
        assertThat(recovered.firstDispatch()).isFalse();
        assertThat(recovered.joined()).isEmpty();
        assertThat(recovered.request().bytes()).containsExactly(request.bytes());
        assertThat(recovered.invocation().invocationId()).isEqualTo(issued.invocation().invocationId());
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT i.operation,i.field_id,i.source_name,i.target_name,p.state,m.request_bytes,
                       m.response_bytes,m.index_observation_request,m.index_observation_response,
                       (SELECT count(*) FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint) slots
                FROM managed_source_mutation_intents i
                JOIN managed_source_mutation_preparations m USING(execution_id)
                JOIN managed_source_publications p USING(fingerprint)
                WHERE i.execution_id=?
                """)) {
            query.setString(1, proposal.executionId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString("operation")).isEqualTo("CREATE_SCALAR_INDEX");
                assertThat(row.getInt("field_id")).isEqualTo(7);
                assertThat(row.getString("source_name")).isEqualTo("label");
                assertThat(row.getString("target_name")).isEqualTo("by_label");
                assertThat(row.getString("state")).isEqualTo("PREPARING");
                assertThat(row.getBytes("request_bytes")).containsExactly(request.bytes());
                assertThat(row.getBytes("response_bytes")).isNull();
                assertThat(row.getBytes("index_observation_request")).isNull();
                assertThat(row.getBytes("index_observation_response")).isNull();
                assertThat(row.getLong("slots")).isZero();
                assertThat(row.next()).isFalse();
            }
        }
        assertThat(catalog.load(KEY).orElseThrow().version()).isOne();
    }

    @Test
    void sdkAssignedIndexRosterSurvivesOriginalOwnerRestart() throws Exception {
        verifySdkIndexIssuance(MigratedPostgres.create());
    }

    @Test
    void sdkResidualIndexRosterSurvivesOriginalOwnerRestart() throws Exception {
        verifySdkIndexIssuance(MigratedPostgres.create(), true);
    }

    /** Uses real PostgreSQL owner/race checks and typed SDK receipt fixtures, not real Native/S3 publication. */
    static void verifySdkIndexIssuance(DataSource source) throws Exception {
        verifySdkIndexIssuance(source, false);
    }

    static void verifySdkIndexIssuance(DataSource source, boolean residual) throws Exception {
        var fixture = fixture(residual ? "scalar-sdk-residual" : "scalar-sdk-index", source, 3);
        UUID control = registerSdkTable(source);
        var catalog = fixture.catalog();
        var base = catalog.snapshot(catalog.load(KEY).orElseThrow());
        var table = base.table();
        var target = new SourceTableState(KEY, table.tableId(), ROOT, table.generation(), table.revision() + 1,
                table.version() + 1, table.rows(), table.schemaSha256(), new byte[]{2});
        var plain = new LanceScalarIndexProposal(fixture.owner().get().executionId(), "writer", base, target,
                catalog.acceptedExactClosure(base.reference()).orElseThrow(), members(catalog, base.reference()),
                7, "label", "by_label", SourceScalarIndexKind.BTREE,
                new LanceScalarIndexProposal.Budget(1024, 1024 * 1024, 8, 1024 * 1024));
        var fragments = List.of(new Fragment(2, 1), new Fragment(3, 1), new Fragment(5, 1));
        var proposal = residual ? plain.withSdkFragments(fragments.subList(0, 2), Optional.of(fragments.get(2)))
                : plain.withSdkFragments(fragments);
        var owner = fixture.owner().get();
        var lease = new LanceScalarIndexEvidence.Lease(owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), 1, owner.expiresAt().toEpochMilli());
        var worker = new LanceScalarIndexEvidence.Worker("worker", UUID.randomUUID().toString(),
                UUID.randomUUID().toString());
        var request = LanceScalarIndexEvidence.request(proposal, CATALOG, SECURITY, lease, worker, 1_000_000);
        byte[] scope = DeferredAuthorizationScopeCodec.encode(DeferredAuthorizationScope.raw(TABLE, Set.of("label"),
                TABLE));
        var issued = catalog.issueIndex(request, "https://worker.fixture", scope);
        var command = org.pangrova.protocol.v2.RuntimeCommand.newBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setCommandType(org.pangrova.protocol.v2.RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX)
                .setPayload(com.google.protobuf.Any.pack(request.wire())).build();
        catalog.requireIndexCommandProof(org.pangrova.protocol.catalog.LanceScalarIndexCommandProof.from(
                command, worker));
        var output = sdkResult(request, 40);
        var joined = catalog.joinIndex(issued, LanceScalarIndexEvidence.prepared(request, output));
        assertThat(joined.joined()).isPresent();
        fixture.moveOwner();
        var restarted = newCatalog(source, fixture.owner());
        var recovered = restarted.reopenIssuedIndex(plain).orElseThrow();
        assertThat(recovered.invocation().invocationId()).isEqualTo(issued.invocation().invocationId());
        assertThat(recovered.request().bytes()).containsExactly(request.bytes());
        assertThat(recovered.request().proposal().sdkResidual()).isEqualTo(proposal.sdkResidual());
        assertThat(recovered.joined().orElseThrow().wire()).isEqualTo(output);
        assertThat(recovered.firstDispatch()).isFalse();
        var different = LanceScalarIndexEvidence.prepared(request, sdkResult(request, 90));
        assertThatThrownBy(() -> restarted.joinIndex(recovered, different)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("original joined SDK output");
        assertThat(restarted.reopenIssuedIndex(plain).orElseThrow().joined().orElseThrow().wire()).isEqualTo(output);
        requireJoinedRoster(source, recovered, output, control);
        var reserved = restarted.reserveIndexOutputs(recovered);
        assertThat(reserved).hasSize(proposal.sdkFragments().size() + 2);
        assertThat(reserved).extracting(value -> value.slot().id()).doesNotHaveDuplicates();
        assertThat(reserved).extracting(value -> value.slot().output())
                .containsExactlyElementsOf(joined.joined().orElseThrow().candidate().outputs());
        assertThat(reserved).allSatisfy(value -> {
            assertThat(value.state()).isEqualTo(org.pangrova.protocol.catalog.enums.CatalogWriteObjectState.RESERVED);
            assertThat(value.revision()).isEmpty();
        });
        var afterReservation = newCatalog(source, fixture.owner());
        var same = afterReservation.reopenIssuedIndex(plain).orElseThrow();
        assertThat(same.invocation().invocationId()).isEqualTo(issued.invocation().invocationId());
        assertThat(same.joined().orElseThrow().wire()).isEqualTo(output);
        assertThat(afterReservation.reserveIndexOutputs(same)).containsExactlyElementsOf(reserved);
        assertThat(restarted.load(KEY).orElseThrow().version()).isOne();
    }

    private static UUID registerSdkTable(DataSource source) throws java.sql.SQLException {
        var table = UUID.randomUUID();
        try (var connection = source.getConnection(); var register = connection.prepareStatement("""
                INSERT INTO table_control_registry(table_id,catalog_name,schema_name,table_name,format,
                    format_table_uuid,format_location,ownership_mode,state,provenance,catalog_incarnation_id,
                    catalog_revision,metadata_revision,version_token,owner_principal)
                VALUES(?,'lake','db','records','LANCE','table-id',?,'MANAGED','ACTIVE','CREATED',
                    'instance',1,1,'fixture-accepted','writer')
                """); var name = connection.prepareStatement("""
                INSERT INTO table_control_name_reservation(catalog_name,schema_name,table_name,table_id)
                VALUES('lake','db','records',?)
                """)) {
            connection.setAutoCommit(false);
            register.setObject(1, table);
            register.setString(2, ROOT);
            assertThat(register.executeUpdate()).isOne();
            name.setObject(1, table);
            assertThat(name.executeUpdate()).isOne();
            connection.commit();
        }
        return table;
    }

    private static void requireJoinedRoster(DataSource source, LanceScalarIndexAuthority.Issued recovered,
            LanceScalarIndexPrepareResult output, UUID control) throws java.sql.SQLException {
        var reservation = recovered.request().reservation();
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT item.key,(item.value->>'bytes')::bigint,item.value->>'sha256'
                FROM managed_source_mutation_preparations p
                CROSS JOIN LATERAL jsonb_each(p.sdk_index_members) item
                WHERE p.execution_id=? ORDER BY item.key
                """); var tamper = connection.prepareStatement("""
                UPDATE managed_source_mutation_preparations
                SET sdk_index_members=sdk_index_members - CAST(? AS text) WHERE execution_id=?
                """)) {
            query.setString(1, reservation.executionId());
            try (var rows = query.executeQuery()) {
                assertThat(output.getIndexMembersCount()).isEqualTo(output.getSdkSegmentsCount());
                for (int i = 0; i < output.getSdkSegmentsCount(); i++) {
                    var expected = output.getIndexMembers(i);
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo("_indices/" + output.getSdkSegments(i).getPhysicalIndexUuid()
                            + "/index.lance").isEqualTo(expected.getRelativePath());
                    assertThat(rows.getLong(2)).isEqualTo(expected.getSizeBytes());
                    assertThat(rows.getString(3)).isEqualTo(HexFormat.of().formatHex(
                            expected.getContentSha256().getDigest().toByteArray()));
                }
                assertThat(rows.next()).isFalse();
            }
            tamper.setString(1, output.getIndexMembers(0).getRelativePath());
            tamper.setString(2, reservation.executionId());
            assertThatThrownBy(tamper::executeUpdate).isInstanceOf(java.sql.SQLException.class)
                    .hasMessageContaining("SDK segment roster is immutable after the original join");
        }
        var member = recovered.joined().orElseThrow().candidate().outputs().get(0);
        String path = member.relativePath();
        byte[] digest = HexFormat.of().parseHex(member.sha256());
        long size = member.target().sizeBytes();
        rejectForeignMember(source, reservation, control, "_indices/" + UUID.randomUUID() + "/index.lance",
                size, digest);
        rejectForeignMember(source, reservation, control, path.replace("index.lance", "extra.lance"), size, digest);
        rejectForeignMember(source, reservation, control, path, size + 1, digest);
        digest[0] ^= 1;
        rejectForeignMember(source, reservation, control, path, size, digest);
    }

    /** Exercise the database guard before any slot exists, so uniqueness cannot mask an admission failure. */
    private static void rejectForeignMember(DataSource source, SourcePublicationReservation reservation,
            UUID control, String path, long size, byte[] digest) throws java.sql.SQLException {
        try (var c = source.getConnection();
                var owner = c.prepareStatement("""
                        INSERT INTO iceberg_object_owners(fingerprint,index_publication_fingerprint) VALUES(?,?)
                        """);
                var member = c.prepareStatement("""
                        INSERT INTO write_commit_reserved_objects
                            (reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,
                             catalog_revision,schema_name,table_name,control_table_id,provider,storage_scope,
                             table_root,uri,object_key,bytes,sha256)
                        VALUES(?,?,?,'tenant','lake','instance',1,'db','records',?,'S3',?,?,?,?,?,?)
                        """)) {
            c.setAutoCommit(false);
            owner.setString(1, reservation.fingerprint());
            owner.setString(2, reservation.fingerprint());
            assertThat(owner.executeUpdate()).isOne();
            member.setObject(1, UUID.randomUUID());
            member.setString(2, reservation.fingerprint());
            member.setString(3, reservation.executionId());
            member.setObject(4, control);
            member.setString(5, reservation.exactRevisionScopeSha256());
            member.setString(6, ROOT);
            member.setString(7, ROOT + "/" + path);
            member.setString(8, "warehouse/table.lance/" + path);
            member.setLong(9, size);
            member.setBytes(10, digest);
            assertThatThrownBy(member::executeUpdate).isInstanceOf(java.sql.SQLException.class)
                    .hasMessageContaining("Index slot differs from its original SDK segment roster");
            c.rollback();
        }
    }

    private static LanceScalarIndexPrepareResult sdkResult(LanceScalarIndexEvidence.Request request, int offset) {
        var proposal = request.proposal();
        var result = LanceScalarIndexPrepareResult.newBuilder().setProposalFingerprint(proposal.fingerprint())
                .setPrepareRequestSha256(ProtocolChecksums.sha256(ByteString.copyFrom(request.bytes())))
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setStableFieldId(proposal.fieldId()).setIndexedRows(proposal.indexedRows()).setSdkJoined(true)
                .setManifestBytes(MANIFEST).setManifestSha256(ProtocolChecksums.sha256(MANIFEST))
                .setTransactionBytes(TRANSACTION).setTransactionSha256(ProtocolChecksums.sha256(TRANSACTION));
        for (var fragment : proposal.sdkFragments()) {
            var id = new UUID(0, offset + fragment.id()).toString();
            result.addSdkSegments(LanceScalarIndexSdkSegment.newBuilder().setFragmentId((int) fragment.id())
                    .setPhysicalIndexUuid(id));
            result.addIndexMembers(LanceScalarIndexMemberFact.newBuilder().setRelativePath("_indices/" + id
                    + "/index.lance").setSizeBytes(3).setContentSha256(ProtocolChecksums.sha256(MANIFEST)));
        }
        return result.build();
    }

    @Test
    void officialVectorIndexRetainsOriginalTypedIssuanceAndReopen() throws Exception {
        var spec = LanceOfficialIndexSpec.newBuilder()
                .setRowDomain(LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID)
                .setVector(LanceIvfFlatL2Spec.newBuilder().setDimensions(4)).build();
        verifyOfficialIndexIssuance(MigratedPostgres.create(), spec, "embedding", "by_embedding");
    }

    @Test
    void officialTextIndexRetainsOriginalTypedIssuanceAndReopen() throws Exception {
        var spec = LanceOfficialIndexSpec.newBuilder()
                .setRowDomain(LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID)
                .setText(LanceUtf8Bm25Spec.newBuilder().setTokenizerProfile(
                        LanceBm25TokenizerProfile.LANCE_BM25_TOKENIZER_PROFILE_SIMPLE_ENGLISH_15)).build();
        verifyOfficialIndexIssuance(MigratedPostgres.create(), spec, "label", "by_label");
    }

    /** Real original PostgreSQL issuance only; no SDK result, provider receipt or visible index is fabricated. */
    static void verifyOfficialIndexIssuance(DataSource source, LanceOfficialIndexSpec spec,
            String field, String indexName) throws Exception {
        var fixture = fixture("official-index", source);
        var catalog = fixture.catalog();
        var base = catalog.snapshot(catalog.load(KEY).orElseThrow());
        var table = base.table();
        var target = new SourceTableState(KEY, table.tableId(), ROOT, table.generation(), table.revision() + 1,
                table.version() + 1, table.rows(), table.schemaSha256(), new byte[]{2});
        var closure = catalog.acceptedExactClosure(base.reference()).orElseThrow();
        var proposal = new LanceOfficialIndexProposal(fixture.owner().get().executionId(), "writer", base, target,
                closure, members(catalog, base.reference()), 7, field, indexName, spec,
                new LanceOfficialIndexProposal.Budget(1024, 1024 * 1024, 8, 1024 * 1024));
        var owner = fixture.owner().get();
        var lease = new LanceOfficialIndexEvidence.Lease(owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), 1, owner.expiresAt().toEpochMilli());
        var worker = new LanceOfficialIndexEvidence.Worker("worker", UUID.randomUUID().toString(),
                UUID.randomUUID().toString());
        var request = LanceOfficialIndexEvidence.request(proposal, CATALOG, SECURITY, lease, worker,
                1_000_000);
        byte[] scope = DeferredAuthorizationScopeCodec.encode(DeferredAuthorizationScope.raw(
                TABLE, Set.of(field), TABLE));
        var issued = catalog.issueIndex(request, "https://worker.fixture", scope);
        assertThat(issued.firstDispatch()).isTrue();
        assertThat(issued.joined()).isEmpty();
        var command = org.pangrova.protocol.v2.RuntimeCommand.newBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setCommandType(org.pangrova.protocol.v2.RuntimeCommandType
                        .RUNTIME_COMMAND_TYPE_PREPARE_LANCE_OFFICIAL_INDEX)
                .setPayload(com.google.protobuf.Any.pack(request.wire())).build();
        catalog.requireIndexCommandProof(LanceOfficialIndexCommandProof.from(
                command, worker));
        fixture.moveOwner();
        var recovered = newCatalog(source, fixture.owner()).reopenIndex(proposal).orElseThrow();
        assertThat(recovered.firstDispatch()).isFalse();
        assertThat(recovered.joined()).isEmpty();
        assertThat(recovered.request().bytes()).containsExactly(request.bytes());
        assertThat(recovered.invocation().invocationId()).isEqualTo(issued.invocation().invocationId());
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT i.operation,i.field_id,i.source_name,i.target_name,p.state,m.request_bytes,
                       m.response_bytes,m.index_observation_request,m.index_observation_response,
                       (SELECT count(*) FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint) slots
                FROM managed_source_mutation_intents i
                JOIN managed_source_mutation_preparations m USING(execution_id)
                JOIN managed_source_publications p USING(fingerprint)
                WHERE i.execution_id=?
                """)) {
            query.setString(1, proposal.executionId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString("operation")).isEqualTo("CREATE_OFFICIAL_INDEX");
                assertThat(row.getInt("field_id")).isEqualTo(7);
                assertThat(row.getString("source_name")).isEqualTo(field);
                assertThat(row.getString("target_name")).isEqualTo(indexName);
                assertThat(row.getString("state")).isEqualTo("PREPARING");
                assertThat(row.getBytes("request_bytes")).containsExactly(request.bytes());
                assertThat(row.getBytes("response_bytes")).isNull();
                assertThat(row.getBytes("index_observation_request")).isNull();
                assertThat(row.getBytes("index_observation_response")).isNull();
                assertThat(row.getLong("slots")).isZero();
                assertThat(row.next()).isFalse();
            }
        }
        assertThat(catalog.load(KEY).orElseThrow().version()).isOne();
    }

    @Test
    void schemaMutationRetainsSameOriginalAuthorityAfterSharedMigration() throws Exception {
        verifySchemaMutation(MigratedPostgres.create());
    }

    static void verifySchemaMutation(DataSource source) throws Exception {
        var fixture = fixture("schema-mutation", source);
        var base = fixture.catalog().snapshot(fixture.catalog().load(KEY).orElseThrow());
        var target = new SourceTableState(KEY, "table-id", ROOT, 1, 3, 2, 2,
                Sha256Digests.sha256().digest(bytes("renamed schema")), new byte[]{2});
        var intent = new SourceSchemaEvolutionIntent(fixture.owner().get().executionId(), base, target,
                new SourceSchemaEvolutionIntent.RenameColumn(7, "label", "category"));
        var selected = source(fixture, base.reference());
        var request = NativeDatasetMutationCodec.bindSchemaChange(
                PrepareSchemaEvolutionRequest.newBuilder().setCatalog(CATALOG).setSecurity(SECURITY)
                        .setDatasetUri(ROOT).setVersion(1)
                        .setManifestSha256(selected.getAcceptedSnapshot().getManifestSha256())
                        .setSource(selected).setExecutionId(intent.executionId()).setExecutionOwner(owner(fixture))
                        .setControlEpoch(1).setDeadlineEpochMs(fixture.owner().get().expiresAt().toEpochMilli()), intent)
                .build();
        byte[] scope = DeferredAuthorizationScopeCodec.encode(DeferredAuthorizationScope.raw(
                TABLE, Set.of("label"), TABLE));
        var issued = fixture.catalog().issueSchemaMutation(intent, request, "https://worker.fixture", scope);
        assertThat(issued.firstDispatch()).isTrue();
        var candidate = candidate(selected);
        var result = PrepareSchemaEvolutionResult.newBuilder().setTransactionBytes(TRANSACTION)
                .setManifestSha256(request.getManifestSha256()).setNewVersion(2).setCandidate(candidate)
                .setSdkJoined(true).build();
        assertThat(fixture.catalog().joinSchemaMutation(intent, issued, result).joined()).contains(result);
        fixture.moveOwner();
        var reopenedCatalog = newCatalog(source, fixture.owner());
        var proposal = reopenedCatalog.reopenSchemaEvolutionIntent(intent.executionId(), base).orElseThrow();
        assertThat(proposal.change()).isEqualTo(intent.change());
        assertThat(proposal.target().payload()).containsExactly(target.payload());
        var recovered = reopenedCatalog.reopenSchemaMutation(proposal).orElseThrow();
        assertThat(recovered.request()).isEqualTo(request);
        assertThat(recovered.joined()).contains(result);
        assertThat(recovered.firstDispatch()).isFalse();
        assertThat(fixture.catalog().load(KEY).orElseThrow().version()).isOne();
        requireStored(fixture.source(), intent.executionId(), "RENAME_COLUMN", null);
    }

    @Test
    void dropProposalReopensFromItsExactOriginalMetadata() throws Exception {
        verifyDropProposal(MigratedPostgres.create());
    }

    static void verifyDropProposal(DataSource source) throws Exception {
        var fixture = fixture("drop-proposal", source);
        var base = fixture.catalog().snapshot(fixture.catalog().load(KEY).orElseThrow());
        var target = new SourceTableState(KEY, "table-id", ROOT, 1, 3, 2, base.table().rows(),
                Sha256Digests.sha256().digest(bytes("ordinary dropped field schema")), new byte[]{2});
        var intent = new SourceSchemaEvolutionIntent(fixture.owner().get().executionId(), base, target,
                new SourceSchemaEvolutionIntent.DropColumn(7, "label"));
        assertThat(fixture.catalog().reopenSchemaEvolutionIntent(intent.executionId(), base)).isEmpty();
        fixture.catalog().recordSchemaEvolutionIntent(intent);
        fixture.moveOwner();
        var reopened = newCatalog(source, fixture.owner());
        var selected = reopened.snapshot(reopened.load(KEY).orElseThrow());
        var proposal = reopened.reopenSchemaEvolutionIntent(intent.executionId(), selected).orElseThrow();
        assertThat(proposal.change()).isEqualTo(intent.change());
        assertThat(proposal.target().schemaSha256()).containsExactly(target.schemaSha256());
        assertThat(proposal.target().payload()).containsExactly(target.payload());
        assertThat(reopened.load(KEY).orElseThrow().version()).isOne();
    }

    @Test
    void nullableFieldReservationReopensExactOriginalMetadataWithoutPublishing() throws Exception {
        verifyNullableFieldReservation(MigratedPostgres.create());
    }

    static void verifyNullableFieldReservation(DataSource source) throws Exception {
        var fixture = fixture("nullable-field-reservation", source);
        var base = fixture.catalog().snapshot(fixture.catalog().load(KEY).orElseThrow());
        byte[] field = new Schema(List.of(Field.nullable("quality", new ArrowType.Int(64, true))))
                .serializeAsMessage();
        // The target fence represents proposed metadata; this test does not claim an SDK allocation proof.
        var target = new SourceTableState(KEY, "table-id", ROOT, 1, 3, 2, base.table().rows(),
                Sha256Digests.sha256().digest(field), new byte[]{2});
        var intent = new SourceSchemaEvolutionIntent(fixture.owner().get().executionId(), base, target,
                new SourceSchemaEvolutionIntent.AddNullableColumn(7, "quality", field));
        var allocation = intent.fieldAllocationId();
        long originalToken = fixture.owner().get().fencingToken();
        fixture.catalog().recordSchemaEvolutionIntent(intent);
        fixture.moveOwner();
        var reopened = newCatalog(source, fixture.owner());
        var originalBase = reopened.snapshot(reopened.load(KEY).orElseThrow());
        var replay = reopened.reopenSchemaEvolutionIntent(intent.executionId(), originalBase).orElseThrow();
        assertThat(replay.change()).isEqualTo(intent.change());
        assertThat(replay.target().payload()).containsExactly(target.payload());
        assertThat(replay.target().schemaSha256()).containsExactly(target.schemaSha256());
        assertThat(replay.fieldAllocationId()).isEqualTo(allocation);
        reopened.recordSchemaEvolutionIntent(replay);
        // Bind the recorded allocation and probe the durable first-dispatch boundary.
        var selected = source(fixture, base.reference());
        var request = NativeDatasetMutationCodec.bindSchemaChange(PrepareSchemaEvolutionRequest.newBuilder()
                .setCatalog(CATALOG).setSecurity(SECURITY).setDatasetUri(ROOT).setVersion(base.reference().version())
                .setManifestSha256(selected.getAcceptedSnapshot().getManifestSha256()).setSource(selected)
                .setExecutionId(replay.executionId()).setExecutionOwner(owner(fixture)).setControlEpoch(1)
                .setDeadlineEpochMs(fixture.owner().get().expiresAt().toEpochMilli()), replay).build();
        var decoded = PrepareSchemaEvolutionRequest.parseFrom(request.toByteArray());
        assertThat(decoded).isEqualTo(request);
        assertThat(decoded.getOperation()).isEqualTo(SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_ADD_NULL_COLUMN);
        assertThat(decoded.getColumnNamesList()).containsExactly("quality");
        assertThat(decoded.getNewFieldSchema().isEmpty()).isTrue();
        assertThat(decoded.getAddNullableField().getAllocatedFieldId()).isEqualTo(7);
        assertThat(decoded.getAddNullableField().getFieldAllocationId()).isEqualTo(allocation);
        assertThat(decoded.getAddNullableField().getArrowFieldSchema().toByteArray()).containsExactly(field);
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT operation,field_id,target_name,field_arrow_schema,field_allocation_id,
                    owner_token,base_membership_id FROM managed_source_mutation_intents WHERE execution_id=?
                """)) {
            query.setString(1, intent.executionId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString(1)).isEqualTo("ADD_NULL_COLUMN");
                assertThat(row.getInt(2)).isEqualTo(7);
                assertThat(row.getString(3)).isEqualTo("quality");
                assertThat(row.getBytes(4)).containsExactly(field);
                assertThat(row.getString(5)).isEqualTo(allocation);
                assertThat(row.getLong(6)).isEqualTo(originalToken);
                assertThat(row.getString(7)).isEqualTo(base.reference().membershipId());
                assertThat(row.next()).isFalse();
            }
            try (var count = connection.prepareStatement("""
                    SELECT count(*) FROM managed_source_mutation_preparations WHERE execution_id=?
                    """)) {
                count.setString(1, intent.executionId());
                try (var row = count.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getLong(1)).isZero();
                }
            }
        }
        byte[] scope = DeferredAuthorizationScopeCodec.encode(DeferredAuthorizationScope.raw(
                TABLE, Set.of("quality"), TABLE));
        var substituted = decoded.toBuilder().setAddNullableField(decoded.getAddNullableField().toBuilder()
                .setFieldAllocationId(Sha256Digests.sha256Hex("another allocation"))).build();
        assertThatThrownBy(() -> reopened.issueSchemaMutation(replay, substituted, "https://worker.fixture", scope))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original intent");
        var issued = reopened.issueSchemaMutation(replay, decoded, "https://worker.fixture", scope);
        assertThat(issued.firstDispatch()).isTrue();
        assertThat(reopened.reopenSchemaMutation(replay).orElseThrow().request()).isEqualTo(decoded);
        try (var connection = source.getConnection(); var update = connection.prepareStatement("""
                UPDATE managed_source_mutation_preparations SET field_allocation_id=NULL WHERE execution_id=?
                """)) {
            update.setString(1, intent.executionId());
            assertThatThrownBy(update::executeUpdate).isInstanceOf(java.sql.SQLException.class)
                    .hasMessageContaining("original field allocation");
        }
        var unchanged = reopened.snapshot(reopened.load(KEY).orElseThrow());
        assertThat(unchanged.reference().membershipId()).isEqualTo(base.reference().membershipId());
        assertThat(unchanged.table().version()).isOne();
        assertThat(unchanged.table().rows()).isEqualTo(base.table().rows());
        assertThat(unchanged.table().schemaSha256()).containsExactly(base.table().schemaSha256());
    }

    private record Fixture(DataSource source, JdbcManagedSourceCatalog catalog, JdbcExecutionAnchorStore anchors,
            AtomicReference<ExecutionAnchor> owner) {
        void moveOwner() {
            var prior = owner.get();
            assertThat(anchors.yield(prior)).isTrue();
            owner.set(anchors.tryAcquire(prior.executionId(), prior.ownerId(), "recovered", LEASE).orElseThrow());
        }
    }

    private static Fixture fixture(String execution) throws Exception {
        return fixture(execution, MigratedPostgres.create());
    }

    private static Fixture fixture(String execution, DataSource source) throws Exception {
        return fixture(execution, source, 2);
    }

    private static Fixture fixture(String execution, DataSource source, int rows) throws Exception {
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            provision(connection, rows);
            acceptBase(connection, rows);
            connection.commit();
        }
        var anchors = new JdbcExecutionAnchorStore(source);
        var owner = new AtomicReference<>(anchors.tryAcquire(execution, "coordinator", "process", LEASE).orElseThrow());
        return new Fixture(source, newCatalog(source, owner), anchors, owner);
    }

    private static JdbcManagedSourceCatalog newCatalog(DataSource source, AtomicReference<ExecutionAnchor> owner) {
        return new JdbcManagedSourceCatalog(source, DEPLOYMENT, ignored -> owner.get(),
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection c, String principal, Set<String> names) {
                        return List.of();
                    }
                    @Override public void requireCurrent(Connection c, String principal, List<ModelSnapshot> values) {
                        assertThat(values).isEmpty();
                    }
                }, (connection, principal, scope) -> {
                    // Permission fixture: the actual PG tenant, definition scope and execution fence remain active.
                    assertThat(principal).isEqualTo("writer");
                    assertThat(scope.permissions()).hasSize(2);
                    return Set.of("fixture");
                });
    }

    private static void provision(Connection connection, int rows) throws Exception {
        try (var s = connection.createStatement()) {
            s.execute("""
                    INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                    VALUES('lake','CONNECTOR','lance','ACTIVE',
                        '{"warehouse":"s3://bucket/warehouse","native.storage.s3.endpoint":"https://s3.fixture",
                          "native.storage.s3.region":"us-east-1","native.storage.s3.path-style-access":"true",
                          "native.storage.s3.tls-enabled":"true"}','instance',1)
                    """);
            s.execute("INSERT INTO managed_source_schemas VALUES ('lake','instance','tenant','db')");
            s.execute("""
                    INSERT INTO managed_source_heads VALUES('lake','instance','tenant','db','records',
                        'table-id','s3://bucket/warehouse/table.lance',1,2,1,%d,
                        decode(repeat('ab',32),'hex'),decode('01','hex'))
                    """.formatted(rows));
            s.execute("""
                    INSERT INTO tenants(tenant_id,name,status,created_at,updated_at)
                    VALUES('tenant','fixture tenant','ACTIVE',clock_timestamp(),clock_timestamp())
                    """);
            s.execute("INSERT INTO tenant_user_memberships VALUES ('writer','tenant','MEMBER')");
        }
    }

    private static void acceptBase(Connection connection, int rows) throws Exception {
        String scope = JdbcSourceNamespace.exactRevisionScope(connection, DEPLOYMENT, ROOT);
        String fingerprint = "1".repeat(64);
        String path = "_pangrova/prepared/" + fingerprint + ".manifest";
        var empty = new SourceTableState(KEY, "table-id", ROOT, 1, 1, 0, 0, SCHEMA, new byte[]{1});
        var reservation = new SourcePublicationReservation(empty, "initial", fingerprint, path, Optional.empty(), scope);
        try (var insert = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,intent_owner_id,
                    intent_owner_incarnation,intent_owner_token,exact_revision_scope_sha256)
                VALUES(?,'initial','lake','instance',1,'tenant','db','records','table-id',
                    's3://bucket/warehouse/table.lance',1,1,0,'PREPARING',?,1,decode(repeat('ab',32),'hex'),
                    'coordinator','process',1,?)
                """)) {
            insert.setString(1, fingerprint);
            insert.setString(2, path);
            insert.setString(3, scope);
            insert.executeUpdate();
        }
        String manifestDigest = Sha256Digests.sha256Hex("manifest");
        var snapshot = new AcceptedSourceSnapshot(DEPLOYMENT, "tenant", "table-id", 1, ROOT, 1, path,
                HexFormat.of().parseHex(manifestDigest), SCHEMA, 7, "V2", fingerprint, 1, scope);
        var objects = List.of(new SourceObjectPage.ObjectReference(path, 7, SourceObjectPurpose.SOURCE),
                new SourceObjectPage.ObjectReference("data/first.lance", 13, SourceObjectPurpose.SOURCE),
                new SourceObjectPage.ObjectReference("data/second.lance", 17, SourceObjectPurpose.SOURCE));
        var digest = SourceObjectPage.digest(objects);
        var publication = new PreparedSourcePublication(snapshot, rows, objects.size(), digest, "");
        JdbcSourceExactClosures.enroll(connection, DEPLOYMENT, reservation);
        var now = Instant.now();
        var invocation = JdbcSourcePreparationInvocations.issue(connection, reservation,
                new ExecutionAnchor("initial", "coordinator", "process", 1, now, now.plusSeconds(60)),
                0, "", "https://worker.fixture", SCHEMA);
        JdbcSourceObjectRegistrar.register(connection, DEPLOYMENT, reservation, publication,
                new SourceObjectPage(0, "", objects, digest, true));
        var manifest = new ExactReceipt(ROOT + "/" + path,
                new ExactObjectRevision(StorageType.S3, scope, "warehouse/table.lance/" + path,
                        "fixture-manifest", 7), manifestDigest);
        var data = new ExactReceipt(ROOT + "/data/first.lance",
                new ExactObjectRevision(StorageType.S3, scope, "warehouse/table.lance/data/first.lance",
                        "fixture-data", 13), Sha256Digests.sha256Hex("fixture data"));
        var second = new ExactReceipt(ROOT + "/data/second.lance",
                new ExactObjectRevision(StorageType.S3, scope, "warehouse/table.lance/data/second.lance",
                        "fixture-data-second", 17), Sha256Digests.sha256Hex("fixture data second"));
        var exact = new CatalogObjectMembership.Scope(scope, ROOT);
        var owned = List.of(data, second);
        var required = owned.stream().map(receipt ->
                new CatalogObjectMembership.Required(receipt.uri(), receipt.revision().sizeBytes())).toList();
        var membership = CatalogObjectMembership.verifyExact(exact, required.iterator(), owned.iterator()).digest(exact);
        JdbcSourcePreparationInvocations.acknowledge(connection, reservation, invocation,
                SourceExactClosureAck.digest(reservation, publication, invocation, manifest, 2, membership));
        JdbcSourceExactClosures.admit(connection, reservation, publication, invocation, manifest, 2, membership,
                required.iterator(), owned.iterator());
        try (var update = connection.prepareStatement(
                "UPDATE managed_source_publications SET state='ACCEPTED',payload=decode('01','hex') WHERE fingerprint=?")) {
            update.setString(1, fingerprint);
            assertThat(update.executeUpdate()).isOne();
        }
    }

    private static LanceMutationSource source(Fixture fixture, AcceptedSourceSnapshot accepted) {
        var intent = LanceMutationIntent.newBuilder().setPublicationIntentId(
                        Sha256Digests.sha256Hex(fixture.owner().get().executionId()))
                .setTransactionUuid(UUID.randomUUID().toString()).setTimestampEpochNanos(1_800_000_000_000_000_000L)
                .build();
        return NativeDatasetMutationCodec.bind(accepted, CATALOG, fixture.catalog(), intent);
    }

    private static LanceMutationCandidate candidate(LanceMutationSource source) {
        return LanceMutationCandidate.newBuilder().setSourceManifestSha256(source.getAcceptedSnapshot().getManifestSha256())
                .setCandidateManifestBytes(MANIFEST).setCandidateManifestSha256(ProtocolChecksums.sha256(MANIFEST))
                .setTransactionSha256(ProtocolChecksums.sha256(TRANSACTION)).setIntent(source.getIntent())
                .setTransactionRelativePath("_transactions/1-" + source.getIntent().getTransactionUuid() + ".txn")
                .build();
    }

    private static ExecutionOwnerIdentity owner(Fixture fixture) {
        var owner = fixture.owner().get();
        return ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()).build();
    }

    private static void requireStored(DataSource source, String execution, String operation, Long targetRows)
            throws Exception {
        try (var c = source.getConnection(); var query = c.prepareStatement("""
                SELECT i.operation,i.target_row_count,m.response_bytes FROM managed_source_mutation_intents i
                JOIN managed_source_mutation_preparations m USING(execution_id) WHERE i.execution_id=?
                """)) {
            query.setString(1, execution);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString("operation")).isEqualTo(operation);
                assertThat(row.getObject("target_row_count", Long.class)).isEqualTo(targetRows);
                assertThat(row.getBytes("response_bytes")).isNotEmpty();
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
