package org.pangrova.persistence.catalog.postgresql.source;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.SourceExactClosureAck;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import java.sql.Connection;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Real temporary PostgreSQL lifecycle tests. The bounded receipt strings are explicitly protocol
 * fixtures, not actual remote provider confirmations or a qualified Native producer.
 */
class JdbcSourceExactClosuresIntegrationTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String SCOPE = "56aaf95b6811e83b88dbb1dad273dca29b8f865825ea433be3049c6b9a46804c";
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("scope", "instance", 1);
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
    private static final byte[] SHA = HexFormat.of().parseHex("ab".repeat(32));
    private static final String DATA = "data/chunk.lance";
    private static final CatalogObjectMembership.Scope EXACT = new CatalogObjectMembership.Scope(SCOPE, ROOT);

    @Test
    void originalAckSealsAndNormalizesInheritedReceipts() throws Exception {
        try (var connection = MigratedPostgres.create().getConnection()) {
            connection.setAutoCommit(false);
            var initial = candidate(0, Optional.empty(), "a");
            insertReservation(connection, initial.reservation());
            JdbcSourceExactClosures.enroll(connection, DEPLOYMENT, initial.reservation());
            var first = prepare(connection, initial, true);
            assertThat(JdbcSourceExactClosures.accepted(connection, initial.header().candidate())).isEmpty();
            requireRejectedAcceptance(connection, initial.reservation().fingerprint());
            var data = receipt(DATA, "fixture-data-v1", 13);
            var manifest = manifest(initial);
            var digest = membership(List.of(data));
            assertThatThrownBy(() -> admit(connection, initial, first, manifest, List.of(data), digest))
                    .hasMessageContaining("no original joined producer");
            acknowledge(connection, initial, first, manifest, List.of(data), digest);
            // Ordinary source semantic mismatch must leave no partial positive evidence.
            var wrong = receipt(DATA, "fixture-other-version", 13);
            assertThatThrownBy(() -> admit(connection, initial, first, manifest, List.of(wrong), digest))
                    .hasMessageContaining("differs from original acknowledged seal");
            assertThat(count(connection, "managed_source_exact_closure_receipts")).isZero();
            assertThat(count(connection, "managed_source_exact_closure_members")).isZero();

            admit(connection, initial, first, manifest, List.of(data), digest);
            admit(connection, initial, first, manifest, List.of(data), digest);
            var checkpoint = connection.setSavepoint();
            assertThatThrownBy(() -> issue(connection, initial.reservation()))
                    .hasMessageContaining("cannot issue new preparation");
            connection.rollback(checkpoint);
            acceptFixture(connection, initial.reservation().fingerprint());
            var accepted = initial.header().candidate();
            var seal = JdbcSourceExactClosures.accepted(connection, accepted).orElseThrow();
            assertThat(seal.publication()).isEqualTo(SourceRetentionIdentity.from(accepted));
            assertThat(seal.manifest()).isEqualTo(manifest);
            assertThat(seal.dataObjects()).isOne();
            assertThat(seal.dataMembershipSha256()).isEqualTo(digest);
            var retained = new ArrayList<ExactReceipt>();
            JdbcSourceExactClosures.visitAcceptedMembers(connection, accepted, retained::add);
            assertThat(retained).containsExactly(data);

            var child = candidate(1, Optional.of(accepted), "b");
            insertReservation(connection, child.reservation());
            JdbcSourceExactClosures.enroll(connection, DEPLOYMENT, child.reservation());
            var next = prepare(connection, child, false);
            var nextManifest = manifest(child);
            acknowledge(connection, child, next, nextManifest, List.of(data), digest);
            assertThatThrownBy(() -> admit(connection, child, next, nextManifest, List.of(wrong), digest))
                    .hasMessageContaining("Inherited source receipt differs");
            admit(connection, child, next, nextManifest, List.of(data), digest);
            acceptFixture(connection, child.reservation().fingerprint());
            assertThat(count(connection, "managed_source_exact_closure_receipts")).isEqualTo(3);
            assertThat(count(connection, "managed_source_exact_closure_members")).isEqualTo(2);
            assertThat(JdbcSourceExactClosures.accepted(connection, child.header().candidate()).orElseThrow()
                    .dataMembershipSha256()).isEqualTo(digest);
            connection.commit();
        }
    }

    @Test
    void upgradeDoesNotInventPositiveEvidenceForHistoricalAcceptedOrPending() throws Exception {
        var source = SharedPostgres.isolatedDataSource();
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("190").load().migrate();
        var initial = candidate(0, Optional.empty(), "c");
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            insertReservation(connection, initial.reservation());
            prepare(connection, initial, true);
            acceptFixture(connection, initial.reservation().fingerprint());
            connection.commit();
        }
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(JdbcSourceExactClosures.accepted(connection, initial.header().candidate())).isEmpty();
            assertThat(count(connection, "managed_source_exact_closure_intents")).isZero();
            var child = candidate(1, Optional.of(initial.header().candidate()), "d");
            insertReservation(connection, child.reservation());
            var checkpoint = connection.setSavepoint();
            assertThatThrownBy(() -> JdbcSourceExactClosures.enroll(connection, DEPLOYMENT, child.reservation()))
                    .hasMessageContaining("original accepted base evidence");
            connection.rollback(checkpoint);
            connection.rollback();
        }
    }

    @Test
    void enrollmentCannotFollowAnAlreadyIssuedInvocation() throws Exception {
        try (var connection = MigratedPostgres.create().getConnection()) {
            connection.setAutoCommit(false);
            var initial = candidate(0, Optional.empty(), "e");
            insertReservation(connection, initial.reservation());
            issue(connection, initial.reservation());
            var checkpoint = connection.setSavepoint();
            assertThatThrownBy(() -> JdbcSourceExactClosures.enroll(connection, DEPLOYMENT, initial.reservation()))
                    .hasMessageContaining("original pre-issuance candidate");
            connection.rollback(checkpoint);
            assertThat(count(connection, "managed_source_exact_closure_intents")).isZero();
            connection.rollback();
        }
    }

    @Test
    void ordinaryCreateAppendOverwriteSeparatesReadBaseAndPhysicalAncestry() throws Exception {
        var source = MigratedPostgres.create();
        var migrated = Flyway.configure().dataSource(source).locations("classpath:db/migration").load();
        migrated.validate();
        assertThat(migrated.migrate().migrationsExecuted).isZero();
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            var chain = createAppend(connection);
            overwrite(connection, chain);
            connection.commit();
        }
    }

    @Test
    void selectedFragmentReceiptsPreserveAcceptedAppendAndInheritedIdentity() throws Exception {
        try (var connection = MigratedPostgres.create().getConnection()) {
            connection.setAutoCommit(false);
            assertSelectedFragmentReceipts(connection);
            connection.commit();
        }
    }

    static void assertSelectedFragmentReceipts(Connection connection) throws Exception {
        var chain = createAppend(connection);

        var inherited = JdbcSourceExactClosures.selectAcceptedMembers(
                connection, chain.appended(), required(List.of(chain.firstData())));
        assertThat(inherited.closure()).isEqualTo(chain.appendSeal());
        assertThat(inherited.receipts()).containsExactly(chain.firstData());
        assertThat(inherited.selectedMembershipSha256()).isEqualTo(membership(List.of(chain.firstData())));

        var ordered = JdbcSourceExactClosures.selectAcceptedMembers(connection, chain.appended(),
                required(List.of(chain.addedData(), chain.firstData())));
        assertThat(ordered.closure()).isEqualTo(chain.appendSeal());
        assertThat(ordered.receipts()).containsExactly(chain.firstData(), chain.addedData());
        assertThat(ordered.selectedMembershipSha256()).isEqualTo(chain.appendSeal().dataMembershipSha256());

        // The private Native receipt port consumes the original authority result,
        // rather than reconstructing versions from a current provider observation.
        var requirements = new NativeDatasetReadReceiptPort.Requirements(
                SourceRetentionIdentity.from(chain.appended()), 0, 4,
                List.of(new NativeDatasetReadReceiptPort.ObjectRequirement("data/b-appended.lance", 17),
                        new NativeDatasetReadReceiptPort.ObjectRequirement("data/a-initial.lance", 13)));
        var hydrated = new NativeDatasetReadReceiptPort.Hydrated(chain.appended(), requirements,
                JdbcSourceExactClosures.selectAcceptedMembers(
                        connection, chain.appended(), requirements.required(chain.appended())));
        assertThat(hydrated.selected()).isEqualTo(ordered);
        assertThat(hydrated.requirements().partitionId()).isZero();

        var empty = JdbcSourceExactClosures.selectAcceptedMembers(connection, chain.appended(), List.of());
        assertThat(empty.closure()).isEqualTo(chain.appendSeal());
        assertThat(empty.receipts()).isEmpty();
        assertThat(empty.selectedMembershipSha256()).isEqualTo(membership(List.of()));

        var original = JdbcSourceExactClosures.selectAcceptedMembers(
                connection, chain.initial(), required(List.of(chain.firstData())));
        assertThat(original.closure()).isEqualTo(chain.firstSeal());
        assertThat(original.receipts()).containsExactly(chain.firstData());
        assertThat(original.selectedMembershipSha256()).isEqualTo(inherited.selectedMembershipSha256());
    }

    @Test
    void upgradeRetainsOriginalAcceptedCreateAndAppendWhileAdmittingOverwrite() throws Exception {
        var source = SharedPostgres.isolatedDataSource();
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("232").load().migrate();
        Chain chain;
        Map<String, String> originalSeals;
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            chain = createAppend(connection);
            originalSeals = originalSealWitnesses(connection);
            connection.commit();
        }
        var upgraded = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("233").load();
        assertThat(upgraded.migrate().migrationsExecuted).isOne();
        upgraded.validate();
        assertThat(upgraded.migrate().migrationsExecuted).isZero();
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(originalSealWitnesses(connection)).isEqualTo(originalSeals);
            assertThat(verifyAccepted(connection, chain.initial(), List.of(chain.firstData())))
                    .isEqualTo(chain.firstSeal());
            assertThat(verifyAccepted(connection, chain.appended(), List.of(chain.firstData(), chain.addedData())))
                    .isEqualTo(chain.appendSeal());
            overwrite(connection, chain);
            connection.commit();
        }
    }

    private static Map<String, String> originalSealWitnesses(Connection connection) throws Exception {
        var seals = new TreeMap<String, String>();
        try (var query = connection.prepareStatement("""
                SELECT fingerprint,invocation_id,response_sha256 FROM managed_source_exact_closure_seals
                """); var rows = query.executeQuery()) {
            while (rows.next()) {
                seals.put(rows.getString(1), rows.getString(2) + ":" + HexFormat.of().formatHex(rows.getBytes(3)));
            }
        }
        return seals;
    }

    private record Chain(AcceptedSourceSnapshot initial, AcceptedSourceSnapshot appended,
            ExactReceipt firstData, ExactReceipt addedData, AcceptedSourceClosure firstSeal,
            AcceptedSourceClosure appendSeal) { }

    private static Chain createAppend(Connection connection) throws Exception {
        var firstData = receipt("data/a-initial.lance", "fixture-data-initial", 13);
        var addedData = receipt("data/b-appended.lance", "fixture-data-appended", 17);
        var initial = physicalCandidate(0, Optional.empty(), "1", false, firstData, 0, 2);
        sealFixture(connection, initial, List.of(firstData));
        var firstSeal = verifyAccepted(connection, initial.header().candidate(), List.of(firstData));
        var appended = physicalCandidate(1, Optional.of(initial.header().candidate()), "2", true, addedData, 2, 4);
        sealFixture(connection, appended, List.of(firstData, addedData));
        var appendSeal = verifyAccepted(connection, appended.header().candidate(), List.of(firstData, addedData));
        assertThat(count(connection, "managed_source_exact_closure_receipts")).isEqualTo(4);
        assertThat(count(connection, "managed_source_exact_closure_members")).isEqualTo(3);
        return new Chain(initial.header().candidate(), appended.header().candidate(), firstData, addedData,
                firstSeal, appendSeal);
    }

    private static void overwrite(Connection connection, Chain chain) throws Exception {
        var replacement = receipt("data/c-replaced.lance", "fixture-data-replaced", 19);
        var base = Optional.of(chain.appended());
        // A stale ordinary manifest would still select the prior physical
        // object. This candidate has no original replacement receipt for it.
        var checkpoint = connection.setSavepoint();
        var stale = physicalCandidate(2, base, "4", false, replacement, 4, 2);
        insertReservation(connection, stale.reservation(), stale.header().inheritedMembership());
        JdbcSourceExactClosures.enroll(connection, DEPLOYMENT, stale.reservation());
        var issued = prepare(connection, stale, true);
        var staleMembers = List.of(chain.firstData(), replacement);
        var staleDigest = membership(staleMembers);
        acknowledge(connection, stale, issued, manifest(stale), staleMembers, staleDigest);
        assertThatThrownBy(() -> admit(connection, stale, issued, manifest(stale), staleMembers, staleDigest))
                .hasMessageContaining("Exact source receipt admission failed")
                .hasStackTraceContaining("Exact receipt requires its originally registered physical SOURCE object");
        connection.rollback(checkpoint);

        var overwrite = physicalCandidate(2, base, "3", false, replacement, 4, 1);
        sealFixture(connection, overwrite, List.of(replacement));
        assertThat(verifyAccepted(connection, overwrite.header().candidate(), List.of(replacement))
                .dataObjects()).isOne();
        // The accepted read/CAS base remains exactly the preceding snapshot,
        // but the overwritten snapshot inherits no physical members from it.
        try (var query = connection.prepareStatement("""
                SELECT i.base_membership,p.inherited_membership
                FROM managed_source_exact_closure_intents i
                JOIN managed_source_publications p USING(fingerprint)
                WHERE i.fingerprint=?
                """)) {
            query.setString(1, overwrite.reservation().fingerprint());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString(1)).isEqualTo(chain.appended().membershipId());
                assertThat(row.getString(2)).isNull();
            }
        }
        assertThat(verifyAccepted(connection, chain.initial(), List.of(chain.firstData())))
                .isEqualTo(chain.firstSeal());
        assertThat(verifyAccepted(connection, chain.appended(), List.of(chain.firstData(), chain.addedData())))
                .isEqualTo(chain.appendSeal());
        assertThat(count(connection, "managed_source_exact_closure_receipts")).isEqualTo(6);
        assertThat(count(connection, "managed_source_exact_closure_members")).isEqualTo(4);
    }

    private static void sealFixture(Connection connection, Candidate candidate, List<ExactReceipt> data)
            throws Exception {
        insertReservation(connection, candidate.reservation(), candidate.header().inheritedMembership());
        JdbcSourceExactClosures.enroll(connection, DEPLOYMENT, candidate.reservation());
        var issued = prepare(connection, candidate, true);
        var originalManifest = manifest(candidate);
        String digest = membership(data);
        acknowledge(connection, candidate, issued, originalManifest, data, digest);
        admit(connection, candidate, issued, originalManifest, data, digest);
        acceptFixture(connection, candidate.reservation().fingerprint());
    }

    private static AcceptedSourceClosure verifyAccepted(Connection connection, AcceptedSourceSnapshot publication,
            List<ExactReceipt> expected) throws Exception {
        var seal = JdbcSourceExactClosures.accepted(connection, publication).orElseThrow();
        var actual = new ArrayList<ExactReceipt>();
        JdbcSourceExactClosures.visitAcceptedMembers(connection, publication, actual::add);
        assertThat(actual).containsExactlyElementsOf(expected);
        assertThat(seal.dataMembershipSha256()).isEqualTo(membership(expected));
        assertThat(seal.publication()).isEqualTo(SourceRetentionIdentity.from(publication));
        return seal;
    }

    private static Candidate physicalCandidate(long version, Optional<AcceptedSourceSnapshot> base, String pattern,
            boolean inherit, ExactReceipt ownData, long baseRows, long rows) {
        var draft = candidate(version, base, pattern);
        var original = draft.reservation();
        var previous = original.base();
        var state = new SourceTableState(previous.key(), previous.tableId(), previous.datasetUri(),
                previous.generation(), previous.revision(), previous.version(), baseRows,
                previous.schemaSha256(), previous.payload());
        var reservation = new SourcePublicationReservation(state, original.executionId(), original.fingerprint(),
                original.manifestRelativePath(), base, SCOPE);
        var objects = List.of(draft.objects().get(0), new SourceObjectPage.ObjectReference(
                ownData.uri().substring(ROOT.length() + 1), ownData.revision().sizeBytes(), SourceObjectPurpose.SOURCE));
        String inheritance = inherit ? base.orElseThrow().membershipId() : "";
        return new Candidate(reservation, new PreparedSourcePublication(draft.header().candidate(), rows,
                objects.size(), SourceObjectPage.digest(objects), inheritance), objects);
    }

    private static void requireRejectedAcceptance(Connection connection, String fingerprint) throws Exception {
        var checkpoint = connection.setSavepoint();
        assertThatThrownBy(() -> acceptFixture(connection, fingerprint))
                .hasMessageContaining("without complete original exact closure evidence");
        connection.rollback(checkpoint);
    }

    private static void admit(Connection connection, Candidate candidate, SourcePrepareInvocation invocation,
            ExactReceipt manifest, List<ExactReceipt> data, String digest) throws Exception {
        JdbcSourceExactClosures.admit(connection, candidate.reservation(), candidate.header(), invocation, manifest,
                data.size(), digest, required(data).iterator(), data.iterator());
    }

    private static void acknowledge(Connection connection, Candidate candidate, SourcePrepareInvocation invocation,
            ExactReceipt manifest, List<ExactReceipt> data, String digest) throws Exception {
        JdbcSourcePreparationInvocations.acknowledge(connection, candidate.reservation(), invocation,
                SourceExactClosureAck.digest(candidate.reservation(), candidate.header(), invocation,
                        manifest, data.size(), digest));
    }

    private static String membership(List<ExactReceipt> data) {
        return CatalogObjectMembership.verifyExact(EXACT, required(data).iterator(), data.iterator()).digest(EXACT);
    }

    private static List<Required> required(List<ExactReceipt> data) {
        return data.stream().map(item -> new Required(item.uri(), item.revision().sizeBytes())).toList();
    }

    private record Candidate(SourcePublicationReservation reservation, PreparedSourcePublication header,
            List<SourceObjectPage.ObjectReference> objects) { }

    private static Candidate candidate(long version, Optional<AcceptedSourceSnapshot> parent, String pattern) {
        String fingerprint = pattern.repeat(64);
        var base = new SourceTableState(KEY, "table-id", ROOT, 1, version + 1, version,
                version == 0 ? 0 : 2, SHA, new byte[]{1});
        var reservation = new SourcePublicationReservation(base, "execution-" + pattern, fingerprint,
                "_pangrova/prepared/" + fingerprint + ".manifest", parent, SCOPE);
        var candidate = new AcceptedSourceSnapshot(DEPLOYMENT, "tenant", "table-id", 1, ROOT, version + 1,
                reservation.manifestRelativePath(), digestBytes(reservation.manifestRelativePath()), SHA,
                7, "V2", fingerprint, 1, SCOPE);
        var manifest = new SourceObjectPage.ObjectReference(reservation.manifestRelativePath(), 7,
                SourceObjectPurpose.SOURCE);
        var objects = version == 0 ? List.of(manifest,
                new SourceObjectPage.ObjectReference(DATA, 13, SourceObjectPurpose.SOURCE)) : List.of(manifest);
        var header = new PreparedSourcePublication(candidate, 2, objects.size(), SourceObjectPage.digest(objects),
                parent.map(AcceptedSourceSnapshot::membershipId).orElse(""));
        return new Candidate(reservation, header, objects);
    }

    private static SourcePrepareInvocation prepare(Connection connection, Candidate candidate, boolean hasData)
            throws Exception {
        assertThat(candidate.objects().size()).isEqualTo(hasData ? 2 : 1);
        var invocation = issue(connection, candidate.reservation());
        var objects = candidate.objects();
        var page = new SourceObjectPage(0, "", objects, SourceObjectPage.digest(objects), true);
        JdbcSourceObjectRegistrar.register(connection, DEPLOYMENT, candidate.reservation(), candidate.header(), page);
        return invocation;
    }

    private static SourcePrepareInvocation issue(Connection connection, SourcePublicationReservation reservation)
            throws Exception {
        var now = Instant.now();
        return JdbcSourcePreparationInvocations.issue(connection, reservation,
                new ExecutionAnchor(reservation.executionId(), "coordinator", "process", 1, now, now.plusSeconds(60)),
                0, "", "https://worker.invalid", digestBytes("fixture-request"));
    }

    private static ExactReceipt manifest(Candidate candidate) {
        return receipt(candidate.reservation().manifestRelativePath(), "fixture-manifest-version", 7);
    }

    private static ExactReceipt receipt(String path, String version, long bytes) {
        return new ExactReceipt(ROOT + "/" + path,
                new ExactObjectRevision(StorageType.S3, SCOPE, "warehouse/table.lance/" + path, version, bytes),
                Sha256Digests.sha256Hex(path));
    }

    private static byte[] digestBytes(String value) {
        return HexFormat.of().parseHex(Sha256Digests.sha256Hex(value));
    }

    private static void insertReservation(Connection connection, SourcePublicationReservation reservation)
            throws Exception {
        insertReservation(connection, reservation, reservation.baseSnapshot()
                .map(AcceptedSourceSnapshot::membershipId).orElse(""));
    }

    private static void insertReservation(Connection connection, SourcePublicationReservation reservation,
            String inheritance) throws Exception {
        try (var insert = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,intent_owner_id,
                    intent_owner_incarnation,intent_owner_token,inherited_membership,exact_revision_scope_sha256)
                VALUES(?,?,'scope','instance',1,'tenant','db','records','table-id','s3://bucket/warehouse/table.lance',
                    1,?,?,'PREPARING',?,?,decode(repeat('ab',32),'hex'),'coordinator','process',1,?,?)
                """)) {
            insert.setString(1, reservation.fingerprint());
            insert.setString(2, reservation.executionId());
            insert.setLong(3, reservation.base().revision());
            insert.setLong(4, reservation.base().version());
            insert.setString(5, reservation.manifestRelativePath());
            insert.setLong(6, reservation.base().version() + 1);
            insert.setString(7, inheritance.isEmpty() ? null : inheritance);
            insert.setString(8, SCOPE);
            insert.executeUpdate();
        }
    }

    // Only these disposable fixture publications advance; no production authority or provider operation.
    private static void acceptFixture(Connection connection, String fingerprint) throws Exception {
        try (var update = connection.prepareStatement("UPDATE managed_source_publications "
                + "SET state='ACCEPTED',payload=decode('01','hex') WHERE fingerprint=?")) {
            update.setString(1, fingerprint);
            assertThat(update.executeUpdate()).isOne();
        }
    }

    private static long count(Connection connection, String table) throws Exception {
        try (var query = connection.createStatement(); var row = query.executeQuery("SELECT count(*) FROM " + table)) {
            assertThat(row.next()).isTrue();
            return row.getLong(1);
        }
    }
}
