package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.LanceBlobExtentInput.OriginMember;
import com.google.protobuf.ByteString;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobObserverInvocation;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual PostgreSQL transition qualification; opaque extent/observer fixture bytes are not Native evidence. */
class JdbcLanceBlobExtentClosureMigrationTest {
    private static final byte[] RETIREMENT = {41};
    private static final byte[] OBSERVATION = {42};
    private static final byte[] DIGEST = Sha256Digests.sha256().digest(new byte[]{43});
    private static final String PACK_SHA = Sha256Digests.sha256Hex(new byte[]{44});
    private static final long ADDED_BYTES = 123;
    private static final long MAX_NEW_ROWS = 4096;

    @Test
    void freshExtentAppendDoesNotCopyAnyLegacyMembers() throws Exception {
        verifyFresh(MigratedPostgres.create(), false);
    }

    @Test
    void freshOssExtentAppendDoesNotQualifyPhysicalReclamation() throws Exception {
        verifyFresh(MigratedPostgres.create(), true);
    }

    @Test
    void upgradeRetainsOriginalLegacySealThenAdmitsBoundedExtents() throws Exception {
        verifyUpgrade(SharedPostgres.isolatedDataSource());
    }

    static void verifyFresh(DataSource source, boolean oss) throws Exception {
        var legacy = JdbcSourceJoinedPreparationIntegrationTest.createAcceptedLegacyBlobFixture(source, oss);
        verifyExtentChain(source, legacy, oss);
    }

    static void verifyUpgrade(DataSource source) throws Exception {
        var prior = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("429").load();
        prior.migrate();
        var legacy = JdbcSourceJoinedPreparationIntegrationTest.createAcceptedLegacyBlobFixture(source, false);
        long count;
        String digest;
        try (var c = source.getConnection()) {
            count = number(c, "SELECT data_count FROM managed_source_exact_closure_seals WHERE fingerprint=?", legacy);
            digest = text(c, "SELECT data_sha256 FROM managed_source_exact_closure_seals WHERE fingerprint=?", legacy);
        }
        var packed = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("430").load();
        assertThat(packed.migrate().migrationsExecuted).isOne();
        assertThat(packed.info().current().getVersion().getVersion()).isEqualTo("430");
        assertLegacySeal(source, legacy, count, digest);
        for (String target : List.of("431", "432", "433")) {
            var upgrade = Flyway.configure().dataSource(source).locations("classpath:db/migration")
                    .target(target).load();
            assertThat(upgrade.migrate().migrationsExecuted).isOne();
            assertThat(upgrade.info().current().getVersion().getVersion()).isEqualTo(target);
            assertLegacySeal(source, legacy, count, digest);
        }
        var upgraded = Flyway.configure().dataSource(source).locations("classpath:db/migration").load();
        upgraded.validate();
        assertThat(upgraded.migrate().migrationsExecuted).isZero();
        assertLegacySeal(source, legacy, count, digest);
        verifyExtentChain(source, legacy, false);
    }

    @Test
    void legacyMigrationPreservesOriginalCreatingVersions() throws Exception {
        verifyLegacyOrigins(MigratedPostgres.create());
    }

    static void verifyLegacyOrigins(DataSource source) throws Exception {
        JdbcSourceJoinedPreparationIntegrationTest.exerciseOriginalOssAppend(false, source);
        try (var c = source.getConnection()) {
            String latest = text(c, "SELECT fingerprint FROM managed_source_publications "
                    + "WHERE state='ACCEPTED' AND published_version=2");
            String first = text(c, "SELECT fingerprint FROM managed_source_publications "
                    + "WHERE state='ACCEPTED' AND published_version=1");
            var ref = acceptedReference(c, latest);
            var reservation = legacyReservation(c, ref, "9".repeat(64), "extent-migrate-current");
            var previous = legacyReservation(c, acceptedReference(c, first), "8".repeat(64), "extent-migrate-stale");
            c.setAutoCommit(false);
            var probe = probe(c);
            var proof = JdbcLanceBlobExtentParents.originalLegacyOrigins(probe.connection(), reservation);
            assertThat(proof.members()).hasSize(4);
            assertThat(proof.members().stream().map(OriginMember::version))
                    .containsExactlyInAnyOrder(1L, 1L, 2L, 2L);
            assertThat(proof.members().stream().map(OriginMember::membershipId))
                    .containsExactlyInAnyOrder(first, first, latest, latest);
            assertThat(proof.prior().objects()).isEqualTo(4);
            assertThat(proof.prior().packSha256()).isEmpty();
            assertThat(probe.statements()).hasSize(4);
            assertThatThrownBy(() -> JdbcLanceBlobExtentParents.originalLegacyOrigins(c, previous))
                    .isInstanceOf(IllegalStateException.class);
            c.rollback();
        }
    }

    @Test
    void typedExtentHeaderUsesOriginalAcceptedRootAndBoundedReceipt() throws Exception {
        verifyTypedHeader(MigratedPostgres.create());
    }

    static void verifyTypedHeader(DataSource source) throws Exception {
        var legacy = JdbcSourceJoinedPreparationIntegrationTest.createAcceptedLegacyBlobFixture(source, false);
        try (var c = source.getConnection()) {
            var ref = acceptedReference(c, legacy);
            var next = reserve(c, legacy, "f".repeat(64), "typed-extent", 4096);
            var reservation = legacyReservation(c, ref, next.id(), next.execution());
            c.setAutoCommit(false);
            var prior = JdbcLanceBlobExtentParents.originalLegacyOrigins(c, reservation).prior();
            c.commit();
            c.setAutoCommit(true);
            enroll(c, next, 2);
            var root = prepareTyped(c, next, reservation, prior);
            var typedRef = acceptedReference(c, next.id());
            var subsequent = legacyReservation(c, typedRef, "7".repeat(64), "typed-next");
            c.setAutoCommit(false);
            var observed = probe(c);
            var accepted = JdbcLanceBlobExtentParents.accepted(observed.connection(), typedRef);
            assertThat(accepted.prior().objects()).isEqualTo(root.getDataObjects());
            assertThat(accepted.prior().bytes()).isEqualTo(root.getDataBytes());
            assertThat(accepted.prior().packSha256()).isEqualTo(root.getPackSha256());
            assertThat(observed.statements()).hasSize(2).noneMatch(sql -> sql.contains("closure_members"));
            assertThat(JdbcLanceBlobExtentParents.original(c, subsequent)).isEqualTo(accepted);
            assertThatThrownBy(() -> JdbcLanceBlobExtentParents.accepted(c, ref))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> JdbcLanceBlobExtentParents.original(c, reservation))
                    .isInstanceOf(IllegalStateException.class);
            c.rollback();
        }
    }

    private static LanceBlobExtentRoot prepareTyped(Connection c, ExtentCandidate candidate,
            SourcePublicationReservation reservation, LanceBlobExtentStageSeal.PriorExtent prior) throws SQLException {
        return prepareTyped(c, candidate, reservation, prior, ByteString.copyFrom(DIGEST));
    }

    static LanceBlobExtentRoot prepareTyped(Connection c, ExtentCandidate candidate,
            SourcePublicationReservation reservation, LanceBlobExtentStageSeal.PriorExtent prior,
            ByteString memberRoot) throws SQLException {
        return prepareTyped(c, candidate, reservation, prior, memberRoot, PACK_SHA);
    }

    static LanceBlobExtentRoot prepareTyped(Connection c, ExtentCandidate candidate,
            SourcePublicationReservation reservation, LanceBlobExtentStageSeal.PriorExtent prior,
            ByteString memberRoot, String packSha) throws SQLException {
        return prepareTyped(c, candidate, reservation, prior, memberRoot, packSha, true);
    }

    static LanceBlobExtentRoot prepareTyped(Connection c, ExtentCandidate candidate,
            SourcePublicationReservation reservation, LanceBlobExtentStageSeal.PriorExtent prior,
            ByteString memberRoot, String packSha, boolean accept) throws SQLException {
        issue(c, candidate, candidate.producer(), "https://producer.invalid");
        execute(c, """
                INSERT INTO managed_lance_blob_stages(fingerprint,invocation_id,transaction_uuid,timestamp_nanos,
                    stage_bytes,metadata_bytes) VALUES(?,?,?,1,65536,2097152)
                """, candidate.id(), candidate.producer(), candidate.txn());
        var grant = new LanceBlobStageEvidence.Expected(candidate.txn(), 1, 65536, 2097152);
        var slots = List.of(new Slot("MANIFEST", candidate.manifest(), 3, hex(1)),
                new Slot("TRANSACTION", "_transactions/" + prior.version() + "-" + candidate.txn() + ".txn", 2, hex(2)),
                new Slot("DATA", "data/" + candidate.id() + ".lance", ADDED_BYTES, hex(3)));
        var builder = LanceBlobStageInventory.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(ByteString.fromHex(candidate.id()))
                .setTransactionUuid(ByteString.copyFrom(ByteBuffer.allocate(16)
                        .putLong(candidate.txn().getMostSignificantBits()).putLong(candidate.txn().getLeastSignificantBits()).array()))
                .setTimestampNanos(1).setVersion(prior.version() + 1).setRows(candidate.rows())
                .addBlobFieldIds(prior.field()).setPhysicalSchemaSha256(ByteString.copyFrom(reservation.base().schemaSha256()))
                .setSemanticSchemaSha256(prior.semanticSchema()).setProducerExtentRowRootSha256(ByteString.copyFrom(DIGEST))
                .setTotalBytes(5 + ADDED_BYTES);
        slots.forEach(slot -> builder.addMembers(typedSlot(slot)));
        var initial = builder.setInventorySha256(typedInventoryDigest(builder.getMembersList(), false)).build();
        var initialProof = LanceBlobExtentStageSeal.initial(reservation, grant, prior, initial.toByteArray());
        execute(c, "UPDATE managed_lance_blob_stages SET inventory_bytes=?,member_count=3 WHERE fingerprint=?",
                initial.toByteArray(), candidate.id());
        for (int i = 0; i < slots.size(); i++) insertSlot(c, candidate, i, slots.get(i));
        for (int i = 0; i < slots.size(); i++) verifySlot(c, candidate, i, slots.get(i));
        var receipts = new ArrayList<CatalogObjectMembership.ExactReceipt>();
        String uri = reservation.base().datasetUri();
        String prefix = uri.substring(uri.indexOf('/', uri.indexOf("://") + 3) + 1);
        for (int i = 0; i < slots.size(); i++) {
            var slot = slots.get(i);
            receipts.add(new CatalogObjectMembership.ExactReceipt(uri + "/" + slot.path(),
                    new ExactObjectRevision(uri.startsWith("oss://") ? StorageType.OSS : StorageType.S3,
                            reservation.exactRevisionScopeSha256(),
                            prefix + "/" + slot.path(), candidate.execution() + "-version-" + i, slot.bytes()), slot.sha256()));
        }
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(prior.version() + 1)
                .setRows(candidate.rows()).setSourceScopeSha256(prior.stableScope())
                .setPublicationIntentSha256(ByteString.fromHex(candidate.id())).setBlobFieldId(prior.field())
                .setDataObjects(prior.objects() + 1).setDataBytes(prior.bytes() + ADDED_BYTES)
                .setRowRootSha256(ByteString.copyFrom(DIGEST)).setMemberRootSha256(memberRoot)
                .setPackIndexSha256(ByteString.copyFrom(DIGEST)).setPackIndexBytes(20).setPackBytes(100)
                .setPackSha256(ByteString.fromHex(packSha)).setParentPackSha256(prior.packSha256()).build();
        var pack = new Slot("EXTENT_PACK", "_pangrova/blob-extents/" + candidate.id() + "/" + packSha + ".bin",
                100, packSha);
        var finalBuilder = initial.toBuilder().addMembers(typedSlot(pack)).setProducerExtentRoot(root)
                .setOriginalInitialInventorySha256(initialProof.rawSha256())
                .setVerifiedPrefixReceiptsSha256(LanceBlobExtentStageSeal.receiptDigest(
                        LanceBlobExtentStageSeal.request(reservation, initialProof, receipts)))
                .setTotalBytes(initial.getTotalBytes() + pack.bytes());
        var terminal = finalBuilder.setInventorySha256(typedInventoryDigest(finalBuilder.getMembersList(), true)).build();
        assertThat(LanceBlobExtentStageSeal.finalInventory(reservation, grant, initialProof, prior,
                receipts, terminal.toByteArray())).isEqualTo(terminal);
        c.setAutoCommit(false);
        execute(c, "UPDATE managed_lance_blob_stages SET inventory_bytes=?,member_count=4 WHERE fingerprint=?",
                terminal.toByteArray(), candidate.id());
        insertSlot(c, candidate, 3, pack);
        c.commit();
        c.setAutoCommit(true);
        verifySlot(c, candidate, 3, pack);
        retireStage(c, candidate);
        drain(c, candidate.producer(), RETIREMENT);
        issue(c, candidate, candidate.observer(), "https://observer.invalid");
        execute(c, "UPDATE managed_lance_blob_stages SET candidate_observer_invocation_id=? WHERE fingerprint=?",
                candidate.observer(), candidate.id());
        var observation = LanceBlobCandidateObserveResult.newBuilder().setClosureProfileValue(2)
                .setSelectionSha256(ByteString.copyFrom(DIGEST)).setInventorySha256(terminal.getInventorySha256())
                .setPhysicalSchemaSha256(terminal.getPhysicalSchemaSha256()).setSemanticSchemaSha256(prior.semanticSchema())
                .setRows(candidate.rows()).setSdkJoined(true)
                .addFieldRows(LanceBlobCandidateObserveResult.FieldRows.newBuilder()
                        .setFieldId(prior.field()).setExtentRoot(root))
                .setOriginalObserver(LanceBlobObserverInvocation.newBuilder().setInvocationId(candidate.observer())
                        .setRequestSha256(ByteString.copyFrom(DIGEST))
                        .setTargetWorker(WorkerExecutionIdentity.newBuilder().setAdmissionDomainId("fixture-domain")
                                .setIncarnationId("fixture-incarnation"))).build().toByteArray();
        drain(c, candidate.observer(), observation);
        execute(c, """
                UPDATE managed_lance_blob_stages SET candidate_observation_bytes=?,candidate_selection_sha256=?,
                    candidate_observer_endpoint='https://observer.invalid' WHERE fingerprint=?
                """, observation, DIGEST, candidate.id());
        execute(c, """
                UPDATE managed_source_publications SET state='PREPARED',manifest_sha256=decode(?,'hex'),
                    manifest_size=3,naming_scheme='V2',row_count=?,payload=?,object_count=4,registered_count=4,
                    objects_sha256=?,exact_objects_sha256=? WHERE fingerprint=?
                """, hex(1), candidate.rows(), accept ? new byte[]{1} : null, DIGEST, DIGEST, candidate.id());
        execute(c, """
                INSERT INTO managed_source_exact_closure_receipts(fingerprint,relative_path,provider,scope_sha256,
                    object_key,version_id,size_bytes,content_sha256)
                SELECT fingerprint,relative_path,provider,scope_sha256,object_key,version_id,bytes,sha256
                FROM managed_lance_blob_stage_members WHERE fingerprint=? AND role<>'TRANSACTION'
                """, candidate.id());
        seal(c, candidate, root.getDataObjects(), root.getDataBytes(), packSha, observation);
        if (accept) {
            acceptPrepared(c, candidate);
        } else {
            execute(c, "UPDATE managed_source_publications SET state='ABORTED' WHERE fingerprint=?", candidate.id());
        }
        return root;
    }

    private static Member typedSlot(Slot slot) {
        return Member.newBuilder().setRole(Member.Role.valueOf(slot.role())).setRelativePath(slot.path())
                .setSizeBytes(slot.bytes()).setSha256(ByteString.fromHex(slot.sha256())).build();
    }

    private static ByteString typedInventoryDigest(List<Member> members, boolean terminal) {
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

    private static void assertLegacySeal(DataSource source, String legacy, long count, String digest)
            throws SQLException {
        try (var c = source.getConnection()) {
            assertThat(number(c, "SELECT data_count FROM managed_source_exact_closure_seals WHERE fingerprint=?", legacy))
                    .isEqualTo(count);
            assertThat(text(c, "SELECT data_sha256 FROM managed_source_exact_closure_seals WHERE fingerprint=?", legacy))
                    .isEqualTo(digest);
            assertThat(number(c, """
                    SELECT count(*) FROM managed_source_exact_closure_seals
                    WHERE fingerprint=? AND data_bytes IS NULL
                    """, legacy)).isOne();
        }
    }

    private static void verifyExtentChain(DataSource source, String legacy, boolean oss) throws SQLException {
        try (var c = source.getConnection()) {
            verifyStructuralRowBoundary(c);
            var previous = legacyMetrics(c, legacy);
            verifyLegacyClosureReaders(c, legacy, previous, oss);
            assertThat(previous.count()).isEqualTo(2);
            assertThat(number(c, "SELECT count(*) FROM managed_source_exact_closure_members WHERE fingerprint=?", legacy))
                    .isEqualTo(previous.count());
            assertThat(number(c, "SELECT count(*) FROM managed_lance_blob_expirable_members WHERE fingerprint=?", legacy))
                    .isEqualTo(oss ? 0 : 2);
            var create = reserve(c, legacy, "e".repeat(64), "extent-create", 1, true);
            assertThatThrownBy(() -> enroll(c, create, 2)).isInstanceOf(SQLException.class)
                    .hasMessageContaining("Extent CREATE requires its original empty unpublished source head CAS");
            execute(c, "UPDATE managed_source_publications SET state='ABORTED' WHERE fingerprint=?", create.id());
            var first = reserve(c, legacy, "a".repeat(64), "extent-first", MAX_NEW_ROWS);
            enroll(c, first, 2);
            verifyLegacyEnrolledProducer(c, first);
            assertThat(number(c, "SELECT count(*) FROM managed_lance_blob_expirable_members WHERE fingerprint=?", legacy))
                    .isZero();
            prepare(c, first);
            rejectInexactSeals(c, first, previous);
            accept(c, first, previous);
            verifyNewerClosureRejectsAllLegacyReaders(c, first.id());
            var opaqueReference = acceptedReference(c, first.id());
            c.setAutoCommit(false);
            try {
                assertThatThrownBy(() -> JdbcLanceBlobExtentParents.accepted(c, opaqueReference))
                        .isInstanceOf(IllegalStateException.class);
            } finally {
                c.rollback();
                c.setAutoCommit(true);
            }
            assertThat(number(c, "SELECT row_count FROM managed_source_publications WHERE fingerprint=?", first.id()))
                    .isGreaterThan(4096);
            var stale = reserve(c, legacy, "d".repeat(64), "extent-stale", 1);
            assertThatThrownBy(() -> enroll(c, stale, 2)).isInstanceOf(SQLException.class)
                    .hasMessageContaining("Extent APPEND requires its original current accepted base CAS");
            execute(c, "UPDATE managed_source_publications SET state='ABORTED' WHERE fingerprint=?", stale.id());
            var second = reserve(c, first.id(), "b".repeat(64), "extent-second", 3);
            enroll(c, second, 2);
            prepare(c, second);
            var firstMetrics = extentMetrics(c, first.id());
            rejectInexactSeals(c, second, firstMetrics);
            accept(c, second, firstMetrics);
            verifyNewerClosureRejectsAllLegacyReaders(c, second.id());
            assertThat(extentMetrics(c, second.id())).isEqualTo(new ExtentMetrics(
                    previous.count() + 2, previous.bytes() + 2 * ADDED_BYTES, previous.rows() + MAX_NEW_ROWS + 3));
            assertThat(number(c, """
                    SELECT count(*) FROM managed_source_exact_closure_members WHERE fingerprint IN (?,?)
                    """, first.id(), second.id())).isZero();
            assertThat(number(c, """
                    SELECT count(*) FROM managed_source_exact_closure_receipts WHERE fingerprint IN (?,?)
                    """, first.id(), second.id())).isEqualTo(6);
            assertThat(number(c, """
                    SELECT count(*) FROM managed_lance_blob_expirable_members WHERE fingerprint IN (?,?,?)
                    """, legacy, first.id(), second.id())).isZero();
            var downgrade = reserve(c, second.id(), "c".repeat(64), "extent-downgrade", 1);
            assertThatThrownBy(() -> enroll(c, downgrade, 1))
                    .isInstanceOf(SQLException.class).hasMessageContaining("legacy closure");
            assertThat(number(c, """
                    SELECT count(*) FROM managed_source_exact_closure_intents WHERE fingerprint=?
                    """, downgrade.id())).isZero();
            // Independently retain the old un-enrolled acceptance barrier as well.
            execute(c, """
                    UPDATE managed_source_publications SET state='PREPARED',manifest_sha256=decode(?,'hex'),
                        manifest_size=3,naming_scheme='V2',row_count=?,payload=?,exact_objects_sha256=?
                    WHERE fingerprint=?
                    """, hex(1), downgrade.rows(), new byte[]{1}, DIGEST, downgrade.id());
            assertThatThrownBy(() -> execute(c,
                    "UPDATE managed_source_publications SET state='ACCEPTED' WHERE fingerprint=?", downgrade.id()))
                    .isInstanceOf(SQLException.class).hasMessageContaining("legacy consumer");
            assertThat(text(c, "SELECT state FROM managed_source_publications WHERE fingerprint=?", downgrade.id()))
                    .isEqualTo("PREPARED");
        }
    }

    record HeaderProbe(Connection connection, List<String> statements) {}

    /** Record actual statements issued to the real PostgreSQL connection, never a fake result. */
    static HeaderProbe probe(Connection actual) {
        var statements = new ArrayList<String>();
        var connection = (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, arguments) -> {
                    if ("prepareStatement".equals(method.getName()) && arguments != null
                            && arguments.length > 0 && arguments[0] instanceof String sql) {
                        statements.add(sql);
                    }
                    try {
                        return method.invoke(actual, arguments);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
        return new HeaderProbe(connection, statements);
    }

    private static void verifyLegacyClosureReaders(Connection c, String legacy, ExtentMetrics metrics, boolean oss)
            throws SQLException {
        c.setAutoCommit(false);
        try {
            var reference = acceptedReference(c, legacy);
            var closure = JdbcSourceExactClosures.accepted(c, reference).orElseThrow();
            assertThat(JdbcLanceBlobStages.acceptedField(c, reference)).isNotNull();
            if (oss) {
                assertThat(JdbcLanceBlobStages.hasOriginalOssSeal(c, reference, true)).isTrue();
            }
            assertThat(closure.dataObjects()).isEqualTo(metrics.count());
            var objects = new ArrayList<CatalogObjectMembership.ExactReceipt>();
            JdbcSourceExactClosures.visitAcceptedMembers(c, reference, objects::add);
            assertThat(objects).hasSize((int) metrics.count());
            var first = objects.get(0);
            var selected = JdbcSourceExactClosures.selectAcceptedMembers(c, reference,
                    List.of(new CatalogObjectMembership.Required(first.uri(), first.revision().sizeBytes())));
            assertThat(selected.receipts()).containsExactly(first);
            assertThat(JdbcSourceExactClosures.selectAcceptedMembers(c, reference, List.of()).receipts()).isEmpty();
            var reservation = legacyReservation(c, reference, "f".repeat(64), "legacy-reader-fixture");
            JdbcSourceExactClosures.requireLegacyProducer(c, reservation);
            if (!oss) {
                assertThat(JdbcLanceBlobParents.original(c, reservation, legacyWrite(reference)))
                        .isPresent();
            }
        } finally {
            c.rollback();
            c.setAutoCommit(true);
        }
    }

    private static void verifyLegacyEnrolledProducer(Connection c, ExtentCandidate candidate) throws SQLException {
        c.setAutoCommit(false);
        try {
            var parent = acceptedReference(c, candidate.parent());
            var reservation = legacyReservation(c, parent, candidate.id(), candidate.execution());
            var observed = probe(c);
            assertThatThrownBy(() -> JdbcSourceExactClosures.requireLegacyProducer(observed.connection(), reservation))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("typed accepted closure");
            assertThat(observed.statements()).hasSize(1)
                    .allMatch(sql -> !sql.contains("managed_source_exact_closure_members"));
        } finally {
            c.rollback();
            c.setAutoCommit(true);
        }
    }

    private static void verifyNewerClosureRejectsAllLegacyReaders(Connection c, String extent) throws SQLException {
        c.setAutoCommit(false);
        try {
            var reference = acceptedReference(c, extent);
            var observed = probe(c);
            assertThatThrownBy(() -> JdbcSourceExactClosures.accepted(observed.connection(), reference))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("typed accepted closure");
            assertHeaderOnly(observed);
            assertThatThrownBy(() -> JdbcSourceExactClosures.selectAcceptedMembers(
                    observed.connection(), reference, List.of()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("typed accepted closure");
            assertHeaderOnly(observed);
            assertThatThrownBy(() -> JdbcSourceExactClosures.selectAcceptedMembers(observed.connection(), reference,
                    List.of(new CatalogObjectMembership.Required(reference.datasetUri() + "/data/" + extent + ".lance",
                            ADDED_BYTES))))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("typed accepted closure");
            assertHeaderOnly(observed);
            var callbacks = new AtomicInteger();
            assertThatThrownBy(() -> JdbcSourceExactClosures.visitAcceptedMembers(
                    observed.connection(), reference, ignored -> callbacks.incrementAndGet()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("typed accepted closure");
            assertThat(callbacks.get()).isZero();
            assertHeaderOnly(observed);
            assertThatThrownBy(() -> JdbcLanceBlobStages.acceptedField(observed.connection(), reference))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("typed accepted closure");
            assertHeaderOnly(observed);
            if (reference.datasetUri().startsWith("oss://")) {
                assertThatThrownBy(() -> JdbcLanceBlobStages.hasOriginalOssSeal(observed.connection(), reference, true))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("typed accepted closure");
                assertHeaderOnly(observed);
            }
            var reservation = legacyReservation(c, reference, "f".repeat(64), "legacy-parent-fixture");
            assertThatThrownBy(() -> JdbcLanceBlobParents.original(observed.connection(), reservation, legacyWrite(reference)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("typed accepted closure");
            assertHeaderOnly(observed);
            assertThatThrownBy(() -> JdbcSourceExactClosures.requireLegacyProducer(observed.connection(), reservation))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("typed accepted closure");
            assertThat(observed.statements()).hasSize(2)
                    .allMatch(sql -> !sql.contains("managed_source_exact_closure_members"));
        } finally {
            c.rollback();
            c.setAutoCommit(true);
        }
    }

    private static void assertHeaderOnly(HeaderProbe observed) {
        assertThat(observed.statements()).hasSize(1)
                .allMatch(sql -> sql.contains("closure_protocol") && !sql.contains("managed_source_exact_closure_members"));
        observed.statements().clear();
    }

    static AcceptedSourceSnapshot acceptedReference(Connection c, String fingerprint) throws SQLException {
        try (var q = c.prepareStatement("SELECT * FROM managed_source_publications WHERE fingerprint=?")) {
            q.setString(1, fingerprint);
            try (var row = q.executeQuery()) {
                assertThat(row.next()).isTrue();
                return new AcceptedSourceSnapshot(new SourceCatalogDeployment(row.getString("catalog_name"),
                        row.getString("catalog_incarnation"), row.getLong("catalog_revision")), row.getString("tenant_id"),
                        row.getString("table_id"), row.getLong("generation"), row.getString("dataset_uri"),
                        row.getLong("published_version"), row.getString("manifest_relative_path"),
                        row.getBytes("manifest_sha256"), row.getBytes("schema_sha256"), row.getLong("manifest_size"),
                        row.getString("naming_scheme"), fingerprint, row.getLong("catalog_revision"),
                        row.getString("exact_revision_scope_sha256"));
            }
        }
    }

    static SourcePublicationReservation legacyReservation(Connection c, AcceptedSourceSnapshot parent,
            String fingerprint, String execution) throws SQLException {
        try (var q = c.prepareStatement("""
                SELECT p.*,h.revision FROM managed_source_publications p JOIN managed_source_heads h
                    ON h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
                        AND h.tenant_id=p.tenant_id AND h.table_id=p.table_id WHERE p.fingerprint=?
                """)) {
            q.setString(1, parent.membershipId());
            try (var row = q.executeQuery()) {
                assertThat(row.next()).isTrue();
                var key = new SourceTableKey(parent.tenant(), new SchemaTableName(
                        row.getString("schema_name"), row.getString("table_name")));
                var base = new SourceTableState(key, parent.tableId(), parent.datasetUri(), parent.generation(),
                        row.getLong("revision"), parent.version(), row.getLong("row_count"), parent.schemaSha256(),
                        row.getBytes("payload"));
                return new SourcePublicationReservation(base, execution, fingerprint,
                        "_pangrova/prepared/" + fingerprint + ".manifest", Optional.of(parent),
                        parent.exactRevisionScopeSha256(), SourcePublicationReservation.WINNER_CHECKSUM_V3);
            }
        }
    }

    private static byte[] legacyWrite(AcceptedSourceSnapshot parent) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(parent.deployment().catalog())
                .setCatalogIncarnationId(parent.deployment().incarnation()).setCatalogRevision(parent.deployment().revision())
                .setConnectorProvider("lance").setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        return WriteOutputBinding.newBuilder().setLance(LanceWriteBinding.newBuilder()
                .setCatalog(catalog).setDatasetUri(parent.datasetUri()).setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setExpectedReadVersion(parent.version()).setBaseSnapshot(SourceSnapshotCodec.encode(parent, catalog)))
                .build().toByteArray();
    }

    private static void verifyStructuralRowBoundary(Connection c) throws SQLException {
        // The exact production SQL seal predicate, not a manufactured accepted PB-scale history.
        long maximum = 1L << 32;
        assertThat(number(c, "SELECT managed_lance_blob_extent_rows(?,?)::int",
                maximum - MAX_NEW_ROWS, maximum)).isOne();
        assertThat(number(c, "SELECT managed_lance_blob_extent_rows(?,?)::int",
                maximum - 1, maximum + 1)).isZero();
        assertThat(number(c, "SELECT managed_lance_blob_extent_rows(?,?)::int",
                maximum - MAX_NEW_ROWS - 1, maximum)).isZero();
        assertThat(number(c, "SELECT managed_lance_blob_extent_rows(?,?)::int",
                maximum, maximum)).isZero();
        assertThat(number(c, "SELECT managed_lance_blob_extent_rows(?,?)::int",
                Long.MIN_VALUE, Long.MAX_VALUE)).isZero();
    }

    private record ExtentMetrics(long count, long bytes, long rows) { }

    record ExtentCandidate(String id, String parent, String execution, String manifest, long rows,
            UUID txn, String producer, String observer) { }

    private static ExtentMetrics legacyMetrics(Connection c, String fingerprint) throws SQLException {
        long count = number(c, "SELECT data_count FROM managed_source_exact_closure_seals WHERE fingerprint=?", fingerprint);
        long bytes = number(c, """
                SELECT sum(r.size_bytes)::bigint FROM managed_source_exact_closure_members m
                JOIN managed_source_exact_closure_receipts r
                    ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path
                WHERE m.fingerprint=?
                """, fingerprint);
        long rows = number(c, "SELECT row_count FROM managed_source_publications WHERE fingerprint=?", fingerprint);
        return new ExtentMetrics(count, bytes, rows);
    }

    private static ExtentMetrics extentMetrics(Connection c, String fingerprint) throws SQLException {
        try (var q = c.prepareStatement("""
                SELECT s.data_count,s.data_bytes,p.row_count FROM managed_source_exact_closure_seals s
                JOIN managed_source_publications p USING(fingerprint) WHERE s.fingerprint=?
                """)) {
            q.setString(1, fingerprint);
            try (var rows = q.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var result = new ExtentMetrics(rows.getLong(1), rows.getLong(2), rows.getLong(3));
                assertThat(rows.next()).isFalse();
                return result;
            }
        }
    }

    static ExtentCandidate reserve(Connection c, String parent, String id, String execution, long addedRows)
            throws SQLException {
        return reserve(c, parent, id, execution, addedRows, false);
    }

    private static ExtentCandidate reserve(Connection c, String parent, String id, String execution, long addedRows,
            boolean initial) throws SQLException {
        long version = initial ? 1 : number(c,
                "SELECT published_version FROM managed_source_publications WHERE fingerprint=?", parent) + 1;
        long rows = number(c, "SELECT row_count FROM managed_source_publications WHERE fingerprint=?", parent) + addedRows;
        String manifest = "_pangrova/prepared/" + id + ".manifest";
        execute(c, """
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,inherited_membership,
                    intent_owner_id,intent_owner_incarnation,intent_owner_token,
                    exact_revision_scope_sha256,exact_receipt_protocol)
                SELECT ?,?,b.catalog_name,b.catalog_incarnation,b.catalog_revision,b.tenant_id,b.schema_name,
                    b.table_name,b.table_id,b.dataset_uri,b.generation,h.revision,
                    CASE WHEN ? THEN 0 ELSE b.published_version END,'PREPARING',
                    ?,?,b.schema_sha256,CASE WHEN ? THEN NULL ELSE b.fingerprint END,'coordinator','process',1,
                    b.exact_revision_scope_sha256,b.exact_receipt_protocol
                FROM managed_source_publications b JOIN managed_source_heads h
                    ON h.catalog_name=b.catalog_name AND h.catalog_incarnation=b.catalog_incarnation
                        AND h.tenant_id=b.tenant_id AND h.table_id=b.table_id
                WHERE b.fingerprint=?
                """, id, execution, initial, manifest, version, initial, parent);
        return new ExtentCandidate(id, parent, execution, manifest, rows,
                UUID.nameUUIDFromBytes(execution.getBytes(StandardCharsets.UTF_8)),
                Sha256Digests.sha256Hex((execution + "-producer").getBytes(StandardCharsets.UTF_8)).substring(0, 32),
                Sha256Digests.sha256Hex((execution + "-observer").getBytes(StandardCharsets.UTF_8)).substring(0, 32));
    }

    static void enroll(Connection c, ExtentCandidate candidate, int protocol) throws SQLException {
        execute(c, """
                INSERT INTO managed_source_exact_closure_intents(fingerprint,scope_sha256,base_membership,protocol)
                SELECT fingerprint,exact_revision_scope_sha256,inherited_membership,? FROM managed_source_publications
                WHERE fingerprint=?
                """, protocol, candidate.id());
    }

    private record Slot(String role, String path, long bytes, String sha256) { }

    private static void prepare(Connection c, ExtentCandidate candidate) throws SQLException {
        issue(c, candidate, candidate.producer(), "https://producer.invalid");
        execute(c, """
                INSERT INTO managed_lance_blob_stages(fingerprint,invocation_id,transaction_uuid,timestamp_nanos,
                    stage_bytes,metadata_bytes) VALUES(?,?,?,1,65536,65536)
                """, candidate.id(), candidate.producer(), candidate.txn());
        execute(c, """
                UPDATE managed_lance_blob_stages SET inventory_bytes=?,member_count=3 WHERE fingerprint=?
                """, new byte[]{1}, candidate.id());
        String pack = "_pangrova/blob-extents/" + candidate.id() + "/" + PACK_SHA + ".bin";
        String data = "data/" + candidate.id() + ".lance";
        String transaction = "_transactions/" + number(c,
                "SELECT base_version FROM managed_source_publications WHERE fingerprint=?", candidate.id())
                + "-" + candidate.txn() + ".txn";
        var prefix = List.of(new Slot("MANIFEST", candidate.manifest(), 3, hex(1)),
                new Slot("TRANSACTION", transaction, 2, hex(2)),
                new Slot("DATA", data, ADDED_BYTES, hex(3)));
        var packSlot = new Slot("EXTENT_PACK", pack, 100, PACK_SHA);
        assertThatThrownBy(() -> insertSlot(c, candidate, 2, new Slot(
                "SEGMENT_MANIFEST", "_pangrova/blob-segments/" + candidate.id() + "/" + PACK_SHA + ".bin", 100, PACK_SHA)))
                .isInstanceOf(SQLException.class).hasMessageContaining("original sealed inventory");
        assertThatThrownBy(() -> insertSlot(c, candidate, 2, new Slot("EXTENT_PACK", pack + ".wrong", 100, PACK_SHA)))
                .isInstanceOf(SQLException.class).hasMessageContaining("original sealed inventory");
        assertThatThrownBy(() -> insertSlot(c, candidate, 2, new Slot("EXTENT_PACK", pack, 1048577, PACK_SHA)))
                .isInstanceOf(SQLException.class).hasMessageContaining("original sealed inventory");
        insertSlot(c, candidate, 0, prefix.get(0));
        assertThatThrownBy(() -> startSlot(c, candidate, 0)).isInstanceOf(SQLException.class)
                .hasMessageContaining("complete reserved original inventory");
        assertThatThrownBy(() -> freezeFinalInventory(c, candidate, 4)).isInstanceOf(SQLException.class)
                .hasMessageContaining("complete verified original prefix");
        assertThatThrownBy(() -> insertSlot(c, candidate, 2, packSlot)).isInstanceOf(SQLException.class)
                .hasMessageContaining("terminal slot after the verified original prefix");
        for (int i = 1; i < prefix.size(); i++) {
            insertSlot(c, candidate, i, prefix.get(i));
        }
        for (int i = 0; i < prefix.size(); i++) {
            verifySlot(c, candidate, i, prefix.get(i));
        }
        assertThatThrownBy(() -> retireStage(c, candidate)).isInstanceOf(SQLException.class)
                .hasMessageContaining("terminal verified pack");
        assertThatThrownBy(() -> freezeFinalInventory(c, candidate, 5)).isInstanceOf(SQLException.class)
                .hasMessageContaining("complete verified original prefix");
        assertThatThrownBy(() -> freezeFinalInventory(c, candidate, 3)).isInstanceOf(SQLException.class)
                .hasMessageContaining("complete verified original prefix");
        reserveFinalPack(c, candidate, packSlot);
        assertThatThrownBy(() -> retireStage(c, candidate)).isInstanceOf(SQLException.class)
                .hasMessageContaining("every original verified member");
        String secondPack = "_pangrova/blob-extents/" + candidate.id() + "/" + hex(9) + ".bin";
        assertThatThrownBy(() -> insertSlot(c, candidate, 2, new Slot("EXTENT_PACK", secondPack, 100, hex(9))))
                .isInstanceOf(SQLException.class).hasMessageContaining("original sealed inventory");
        verifySlot(c, candidate, 3, packSlot);
        retireStage(c, candidate);
        drain(c, candidate.producer(), RETIREMENT);
        issue(c, candidate, candidate.observer(), "https://observer.invalid");
        execute(c, "UPDATE managed_lance_blob_stages SET candidate_observer_invocation_id=? WHERE fingerprint=?",
                candidate.observer(), candidate.id());
        drain(c, candidate.observer(), OBSERVATION);
        execute(c, """
                UPDATE managed_lance_blob_stages SET candidate_observation_bytes=?,candidate_selection_sha256=?,
                    candidate_observer_endpoint='https://observer.invalid' WHERE fingerprint=?
                """, OBSERVATION, DIGEST, candidate.id());
        execute(c, """
                UPDATE managed_source_publications SET state='PREPARED',manifest_sha256=decode(?,'hex'),
                    manifest_size=3,naming_scheme='V2',row_count=?,payload=?,object_count=4,registered_count=4,
                    objects_sha256=?,exact_objects_sha256=? WHERE fingerprint=?
                """, hex(1), candidate.rows(), new byte[]{1}, DIGEST, DIGEST, candidate.id());
        execute(c, """
                INSERT INTO managed_source_exact_closure_receipts(fingerprint,relative_path,provider,scope_sha256,
                    object_key,version_id,size_bytes,content_sha256)
                SELECT fingerprint,relative_path,provider,scope_sha256,object_key,version_id,bytes,sha256
                FROM managed_lance_blob_stage_members WHERE fingerprint=? AND role<>'TRANSACTION'
                """, candidate.id());
    }

    private static void freezeFinalInventory(Connection c, ExtentCandidate candidate, int count) throws SQLException {
        execute(c, """
                UPDATE managed_lance_blob_stages SET inventory_bytes=?,member_count=? WHERE fingerprint=?
                """, new byte[]{2}, count, candidate.id());
    }

    /** The original stage update and terminal reservation are one transaction. */
    private static void reserveFinalPack(Connection c, ExtentCandidate candidate, Slot pack) throws SQLException {
        c.setAutoCommit(false);
        try {
            freezeFinalInventory(c, candidate, 4);
            var boundary = c.setSavepoint();
            assertThatThrownBy(() -> freezeFinalInventory(c, candidate, 5)).isInstanceOf(SQLException.class)
                    .hasMessageContaining("complete verified original prefix");
            c.rollback(boundary);
            c.releaseSavepoint(boundary);
            boundary = c.setSavepoint();
            assertThatThrownBy(() -> insertSlot(c, candidate, 3,
                    new Slot("DATA", "data/" + candidate.id() + "-extra.lance", 1, hex(4))))
                    .isInstanceOf(SQLException.class).hasMessageContaining("prefix must be reserved before");
            c.rollback(boundary);
            c.releaseSavepoint(boundary);
            insertSlot(c, candidate, 3, pack);
            c.commit();
        } finally {
            c.rollback();
            c.setAutoCommit(true);
        }
    }

    private static void startSlot(Connection c, ExtentCandidate candidate, int ordinal) throws SQLException {
        execute(c, "UPDATE managed_lance_blob_stage_members SET state='STARTED' WHERE fingerprint=? AND ordinal=?",
                candidate.id(), ordinal);
    }

    private static void verifySlot(Connection c, ExtentCandidate candidate, int ordinal, Slot slot) throws SQLException {
        startSlot(c, candidate, ordinal);
        execute(c, """
                UPDATE managed_lance_blob_stage_members SET state='ACKNOWLEDGED',version_id=?
                WHERE fingerprint=? AND ordinal=?
                """, candidate.execution() + "-version-" + ordinal, candidate.id(), ordinal);
        execute(c, "UPDATE managed_lance_blob_stage_members SET state='VERIFIED' WHERE fingerprint=? AND ordinal=?",
                candidate.id(), ordinal);
        execute(c, """
                INSERT INTO managed_source_objects(fingerprint,relative_path,size_bytes,purpose) VALUES(?,?,?,'SOURCE')
                """, candidate.id(), slot.path(), slot.bytes());
    }

    private static void retireStage(Connection c, ExtentCandidate candidate) throws SQLException {
        execute(c, "UPDATE managed_lance_blob_stages SET retirement_bytes=? WHERE fingerprint=?", RETIREMENT,
                candidate.id());
    }

    private static void insertSlot(Connection c, ExtentCandidate candidate, int ordinal, Slot slot) throws SQLException {
        execute(c, """
                INSERT INTO managed_lance_blob_stage_members(fingerprint,ordinal,role,relative_path,provider,
                    scope_sha256,object_key,bytes,sha256)
                SELECT fingerprint,?,?,?,upper(split_part(dataset_uri,'://',1)),exact_revision_scope_sha256,
                    regexp_replace(dataset_uri,'^[a-z0-9]+://[^/]+/','')||'/'||?,?,?
                FROM managed_source_publications WHERE fingerprint=?
                """, ordinal, slot.role(), slot.path(), slot.path(), slot.bytes(), slot.sha256(), candidate.id());
    }

    private static void issue(Connection c, ExtentCandidate candidate, String id, String endpoint) throws SQLException {
        execute(c, """
                INSERT INTO managed_source_prepare_invocations(invocation_id,fingerprint,execution_id,page_index,
                    after_path,worker_endpoint,request_sha256,issued_owner_id,issued_owner_incarnation,
                    issued_owner_token,state,issued_at)
                VALUES(?,?,?,0,'',?,?,'coordinator','process',1,'ISSUED',clock_timestamp())
                """, id, candidate.id(), candidate.execution(), endpoint, DIGEST);
    }

    private static void drain(Connection c, String id, byte[] bytes) throws SQLException {
        execute(c, """
                UPDATE managed_source_prepare_invocations SET state='DRAINED',response_sha256=sha256(?),
                    drained_at=clock_timestamp() WHERE invocation_id=?
                """, bytes, id);
    }

    private static void rejectInexactSeals(Connection c, ExtentCandidate candidate, ExtentMetrics parent)
            throws SQLException {
        assertThatThrownBy(() -> execute(c, """
                INSERT INTO managed_source_exact_closure_members(fingerprint,relative_path,receipt_fingerprint)
                SELECT fingerprint,relative_path,fingerprint FROM managed_source_exact_closure_receipts
                WHERE fingerprint=? AND relative_path LIKE 'data/%'
                """, candidate.id())).isInstanceOf(SQLException.class).hasMessageContaining("no normalized member rows");
        assertThatThrownBy(() -> seal(c, candidate, parent.count() + 1, null, PACK_SHA, OBSERVATION))
                .isInstanceOf(SQLException.class).hasMessageContaining("Extent");
        assertThatThrownBy(() -> seal(c, candidate, parent.count() + 1, parent.bytes() + ADDED_BYTES, hex(3), OBSERVATION))
                .isInstanceOf(SQLException.class).hasMessageContaining("packed receipt");
        assertThatThrownBy(() -> seal(c, candidate, parent.count() + 2, parent.bytes() + ADDED_BYTES, PACK_SHA, OBSERVATION))
                .isInstanceOf(SQLException.class).hasMessageContaining("cumulative facts");
        assertThatThrownBy(() -> seal(c, candidate, parent.count() + 1, parent.bytes() + ADDED_BYTES + 1, PACK_SHA, OBSERVATION))
                .isInstanceOf(SQLException.class).hasMessageContaining("cumulative facts");
        assertThatThrownBy(() -> seal(c, candidate, parent.count() + 1, parent.bytes() + ADDED_BYTES, PACK_SHA, new byte[]{9}))
                .isInstanceOf(SQLException.class).hasMessageContaining("packed receipt");
        assertThat(number(c, "SELECT count(*) FROM managed_source_exact_closure_seals WHERE fingerprint=?", candidate.id()))
                .isZero();
    }

    private static void seal(Connection c, ExtentCandidate candidate, long count, Long bytes, String sha, byte[] observation)
            throws SQLException {
        execute(c, """
                INSERT INTO managed_source_exact_closure_seals(fingerprint,manifest_relative_path,data_count,
                    data_sha256,invocation_id,response_sha256,candidate_observation_sha256,data_bytes)
                VALUES(?,?,?,?,?,sha256(?),sha256(?),?)
                """, candidate.id(), candidate.manifest(), count, sha, candidate.producer(), RETIREMENT, observation, bytes);
    }

    private static void accept(Connection c, ExtentCandidate candidate, ExtentMetrics parent) throws SQLException {
        seal(c, candidate, parent.count() + 1, parent.bytes() + ADDED_BYTES, PACK_SHA, OBSERVATION);
        acceptPrepared(c, candidate);
    }

    private static void acceptPrepared(Connection c, ExtentCandidate candidate) throws SQLException {
        c.setAutoCommit(false);
        try {
            execute(c, "UPDATE managed_source_publications SET state='ACCEPTED' WHERE fingerprint=?", candidate.id());
            execute(c, """
                    UPDATE managed_source_heads h SET visible_version=p.published_version,revision=h.revision+1,
                        row_count=p.row_count,payload=p.payload FROM managed_source_publications p
                    WHERE p.fingerprint=? AND h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
                        AND h.tenant_id=p.tenant_id AND h.table_id=p.table_id
                        AND h.visible_version=p.base_version AND h.revision=p.base_revision
                    """, candidate.id());
            c.commit();
        } finally {
            if (!c.getAutoCommit()) {
                c.rollback();
                c.setAutoCommit(true);
            }
        }
        assertThat(text(c, "SELECT state FROM managed_source_publications WHERE fingerprint=?", candidate.id()))
                .isEqualTo("ACCEPTED");
    }

    private static String hex(int b) {
        return Sha256Digests.sha256Hex(new byte[]{(byte) b});
    }

    private static void execute(Connection c, String sql, Object... args) throws SQLException {
        try (var q = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) q.setObject(i + 1, args[i]);
            assertThat(q.executeUpdate()).isPositive();
        }
    }

    private static long number(Connection c, String sql, Object... args) throws SQLException {
        try (var q = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) q.setObject(i + 1, args[i]);
            try (var row = q.executeQuery()) {
                assertThat(row.next()).isTrue();
                long value = row.getLong(1);
                assertThat(row.wasNull()).isFalse();
                return value;
            }
        }
    }

    private static String text(Connection c, String sql, Object... args) throws SQLException {
        try (var q = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) q.setObject(i + 1, args[i]);
            try (var row = q.executeQuery()) {
                assertThat(row.next()).isTrue();
                return row.getString(1);
            }
        }
    }
}
