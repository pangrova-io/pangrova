package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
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
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("source-scope", "instance", 1);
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
        var fixture = fixture();
        var reservation = fixture.reservation();
        var authority = fixture.authority();
        var transaction = UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001");
        var grant = new LanceBlobStageEvidence.Expected(transaction, 100L, 65536, 65536);
        var issued = authority.issueBlobStage(reservation, grant, "https://worker.invalid", SCHEMA_BYTES);
        assertThat(issued.firstDispatch()).isTrue();
        assertThat(authority.reopenBlobStage(reservation).orElseThrow().firstDispatch()).isFalse();
        assertThat(authority.reopenBlobInventory(reservation)).isEmpty();

        var evidence = authority.observeBlobStage(reservation, issued.invocation(),
                stageInventory(reservation, transaction));
        for (int ordinal = 0; ordinal < evidence.inventory().getMembersCount(); ordinal++) {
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
        assertThat(authority.load(KEY).orElseThrow().version()).isZero();
        assertThat(count(fixture.source(), "managed_lance_blob_stage_members")).isEqualTo(4);
        assertThat(count(fixture.source(), "managed_source_exact_closure_seals")).isZero();
        // A normal abort retains the original live-stage lease and all acknowledged versions.
        authority.abort(reservation);
        assertThat(authority.reserveCleanup(reservation)).isEmpty();
        assertThat(authority.verifiedBlobStage(reservation).transaction()).isEqualTo(receipts.transaction());
    }

    private static byte[] stageInventory(SourcePublicationReservation reservation, UUID transaction) {
        var members = List.of(
                stageMember(Member.Role.MEDIA, "_blobs/media", "media"),
                stageMember(Member.Role.MANIFEST, reservation.manifestRelativePath(), "manifest"),
                stageMember(Member.Role.TRANSACTION, "_transactions/0-" + transaction + ".txn", "transaction"),
                stageMember(Member.Role.DATA, "data/chunk.lance", "data"));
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
        return LanceBlobStageInventory.newBuilder()
                .setPublicationIntentSha256(ByteString.copyFrom(HexFormat.of().parseHex(reservation.fingerprint())))
                .setTransactionUuid(ByteString.copyFrom(ByteBuffer.allocate(16)
                        .putLong(transaction.getMostSignificantBits()).putLong(transaction.getLeastSignificantBits())
                        .array()))
                .setTimestampNanos(100L).setVersion(1).setRows(2).setBlobFieldId(0)
                .setTotalBytes(members.stream().mapToLong(Member::getSizeBytes).sum())
                .setInventorySha256(ByteString.copyFrom(digest.digest()))
                .setPhysicalSchemaSha256(ByteString.copyFrom(reservation.base().schemaSha256()))
                .setSemanticSchemaSha256(ByteString.copyFrom(SCHEMA_BYTES))
                .addAllMembers(members).build().toByteArray();
    }

    private static Member stageMember(Member.Role role, String path, String text) {
        var bytes = text.getBytes(StandardCharsets.UTF_8);
        return Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(bytes.length)
                .setSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(bytes))).build();
    }

    private static Fixture fixture() throws Exception {
        var source = MigratedPostgres.create();
        provision(source);
        var owner = new JdbcExecutionAnchorStore(source).tryAcquire(EXECUTION, "coordinator", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(DEPLOYMENT.catalog())
                .setConnectorProvider("lance").setCatalogIncarnationId(DEPLOYMENT.incarnation())
                .setCatalogRevision(DEPLOYMENT.revision())
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        byte[] output = WriteOutputBinding.newBuilder().setLance(LanceWriteBinding.newBuilder()
                .setCatalog(catalog).setDatasetUri(ROOT)
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE)
                .setSchemaFenceSha256(checksum(SCHEMA_BYTES))).build().toByteArray();
        var name = new QualifiedTableName(DEPLOYMENT.catalog(), KEY.table().schema(), KEY.table().table());
        var declaration = new WriteDeclarationSnapshot(name, SCHEMA, SCHEMA, false);
        var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(List.of(
                new DeferredAuthorizationScope.TablePermission(name, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        // Durable fixture intent, not SDK write fragment qualification.
        var fragments = List.of(new byte[]{1});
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
        var base = authority.load(KEY).orElseThrow();
        var reservation = authority.reserve(base, entry.fragments(), entry.commitContext());
        return new Fixture(source, authority, reservation, catalog);
    }

    private static void provision(DataSource source) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("""
                    INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                    VALUES('source-scope','CONNECTOR','lance','ACTIVE',
                    '{"warehouse":"s3://bucket/warehouse","native.storage.s3.endpoint":"https://localhost:9000",
                      "native.storage.s3.region":"us-east-1","native.storage.s3.path-style-access":"true",
                      "native.storage.s3.tls-enabled":"true"}','instance',1)
                    """);
            statement.execute("INSERT INTO managed_source_schemas VALUES ('source-scope','instance','tenant','db')");
            statement.execute("""
                    INSERT INTO managed_source_heads VALUES('source-scope','instance','tenant','db','records',
                    'table-id','s3://bucket/warehouse/table.lance',1,1,0,0,decode(repeat('ab',32),'hex'),decode('01','hex'))
                    """);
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
            SourcePublicationReservation reservation, CatalogExecutionBinding catalog) { }
}
