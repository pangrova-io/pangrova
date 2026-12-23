package org.pangrova.persistence.catalog.postgresql.source;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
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
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.NativeDatasetMutationCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeSchemaMutationObservationCodec;
import org.pangrova.protocol.catalog.SourceExactClosureAck;
import org.pangrova.protocol.catalog.SourceMutationOutput;
import org.pangrova.protocol.catalog.SourceSchemaMutationAuthority;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.LanceObservedMutationManifest;
import org.pangrova.protocol.v2.LanceObservedMutationMember;
import org.pangrova.protocol.v2.LanceObservedSchemaField;
import org.pangrova.protocol.v2.ObserveSchemaMutationResult;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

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
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

/**
 * Real temporary PostgreSQL lifecycle tests. The bounded receipt strings are explicitly protocol
 * fixtures, not actual remote provider confirmations or a qualified Native producer.
 */
@Isolated
class JdbcSourceExactClosuresIntegrationTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String SCOPE = "56aaf95b6811e83b88dbb1dad273dca29b8f865825ea433be3049c6b9a46804c";
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("scope", "instance", 1);
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
    private static final byte[] SHA = HexFormat.of().parseHex("ab".repeat(32));
    private static final String DATA = "data/chunk.lance";
    private static final CatalogObjectMembership.Scope EXACT = new CatalogObjectMembership.Scope(SCOPE, ROOT);

    @Test
    void maintenanceBTreeRequiresTheFullAcceptedRosterAndAnUnusedDirectory() throws Exception {
        var segments = List.of("10000000-0000-0000-0000-000000000001", "80000000-0000-0000-0000-000000000002",
                "f0000000-0000-0000-0000-000000000003");
        String fresh = "90000000-0000-0000-0000-000000000004";
        try (var connection = MigratedPostgres.create().getConnection()) {
            connection.setAutoCommit(false);
            for (int count = 1; count <= segments.size(); count++) {
                var index = segments.subList(0, count).stream()
                        .map(id -> receipt("_indices/" + id + "/page_data.lance", "version-" + id, 7)).toList();
                var fingerprint = acceptIndexFixture(connection, index);
                var anchor = segments.get(0);
                var digest = membership(index);
                assertThat(matchesIndexSource(connection, fingerprint, anchor, digest, fresh)).isEqualTo(count != 2);
                for (var previous : segments.subList(0, count)) {
                    assertThat(matchesIndexSource(connection, fingerprint, anchor, digest, previous)).isFalse();
                }
                assertThat(matchesIndexSource(connection, fingerprint, segments.get(1), digest, fresh)).isFalse();
                var changed = new ArrayList<>(index);
                changed.set(count - 1, receipt(index.get(count - 1).uri().substring(ROOT.length() + 1),
                        "different-version", 7));
                assertThat(matchesIndexSource(connection, fingerprint, anchor, membership(changed), fresh)).isFalse();
                connection.rollback();
            }
        }
    }

    private static String acceptIndexFixture(Connection connection, List<ExactReceipt> index) throws Exception {
        var draft = candidate(0, Optional.empty(), "a");
        var objects = new ArrayList<SourceObjectPage.ObjectReference>();
        for (var member : index) {
            objects.add(new SourceObjectPage.ObjectReference(member.uri().substring(ROOT.length() + 1),
                    member.revision().sizeBytes(), SourceObjectPurpose.SOURCE));
        }
        objects.addAll(draft.objects());
        var data = new ArrayList<>(index);
        data.add(receipt(DATA, "fixture-data-v1", 13));
        var reservation = draft.reservation();
        var header = new PreparedSourcePublication(draft.header().candidate(), 2,
                objects.size(), SourceObjectPage.digest(objects), "");
        var original = new Candidate(reservation, header, objects);
        insertReservation(connection, reservation);
        JdbcSourceExactClosures.enroll(connection, DEPLOYMENT, reservation);
        var issued = issue(connection, reservation);
        var page = new SourceObjectPage(0, "", objects, SourceObjectPage.digest(objects), true);
        JdbcSourceObjectRegistrar.register(connection, DEPLOYMENT, reservation, header, page);
        var manifest = manifest(original);
        var digest = membership(data);
        acknowledge(connection, original, issued, manifest, data, digest);
        admit(connection, original, issued, manifest, data, digest);
        acceptFixture(connection, reservation.fingerprint());
        return reservation.fingerprint();
    }

    private static boolean matchesIndexSource(Connection connection, String fingerprint, String anchor,
            String digest, String successor) throws Exception {
        try (var query = connection.prepareStatement("SELECT lance_maintenance_btree_source_matches(?,?,?,?)")) {
            query.setString(1, fingerprint);
            query.setString(2, anchor);
            query.setString(3, digest);
            query.setString(4, successor);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var matches = rows.getBoolean(1);
                assertThat(rows.wasNull()).isFalse();
                return matches;
            }
        }
    }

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
            chain = createVersionTwo(connection, SCOPE, JdbcSourceExactClosuresIntegrationTest::acknowledgeV233,
                    true, JdbcSourceExactClosuresIntegrationTest::verifyHistoricalAccepted);
            originalSeals = originalSealWitnesses(connection);
            connection.commit();
        }
        var upgraded = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("233").load();
        assertThat(upgraded.migrate().migrationsExecuted).isOne();
        upgraded.validate();
        assertThat(upgraded.migrate().migrationsExecuted).isZero();
        AcceptedSourceSnapshot historicalOverwrite;
        AcceptedSourceClosure historicalOverwriteSeal;
        Map<String, String> v233Seals;
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(originalSealWitnesses(connection)).isEqualTo(originalSeals);
            assertThat(verifyHistoricalAccepted(connection, chain.initial(), List.of(chain.firstData())))
                    .isEqualTo(chain.firstSeal());
            assertThat(verifyHistoricalAccepted(connection, chain.appended(), List.of(chain.firstData(), chain.addedData())))
                    .isEqualTo(chain.appendSeal());
            historicalOverwrite = overwrite(connection, chain, JdbcSourceExactClosuresIntegrationTest::acknowledgeV233,
                    JdbcSourceExactClosuresIntegrationTest::verifyHistoricalAccepted);
            historicalOverwriteSeal = verifyHistoricalAccepted(connection, historicalOverwrite,
                    List.of(receipt("data/c-replaced.lance", "fixture-data-replaced", 19)));
            v233Seals = originalSealWitnesses(connection);
            assertThat(v233Seals).hasSize(3).containsAllEntriesOf(originalSeals);
            assertThat(v233Seals).containsKey(historicalOverwrite.membershipId());
            connection.commit();
        }
        // Only a fully migrated catalog may invoke the current retained-read owner.
        // The old ordinary publications have no Blob terminal witness and stay readable.
        var current = Flyway.configure().dataSource(source).locations("classpath:db/migration").load();
        assertThat(current.migrate().migrationsExecuted).isPositive();
        current.validate();
        assertThat(current.migrate().migrationsExecuted).isZero();
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(verifyAccepted(connection, chain.initial(), List.of(chain.firstData())))
                    .isEqualTo(chain.firstSeal());
            assertThat(verifyAccepted(connection, chain.appended(), List.of(chain.firstData(), chain.addedData())))
                    .isEqualTo(chain.appendSeal());
            assertThat(verifyAccepted(connection, historicalOverwrite,
                    List.of(receipt("data/c-replaced.lance", "fixture-data-replaced", 19))))
                    .isEqualTo(historicalOverwriteSeal);
            assertThat(originalSealWitnesses(connection)).isEqualTo(v233Seals);
            assertThat(count(connection, "managed_lance_blob_retention")).isZero();
            connection.rollback();
        }
    }

    @Test
    void v259RetainsExactSchemaCandidateAndPublishesUnderOneSourceHead() throws Exception {
        assertSchemaMutationV259(MigratedPostgres.create());
    }

    @Test
    void typeChangeRecoversExactlyThreeOutputsAndRetainsOnlyReplacementData() throws Exception {
        assertSchemaMutation(MigratedPostgres.create(), true);
    }

    /** Actual PostgreSQL and AWS SDK HTTPS fixture. Native responses are wire fixtures. */
    static void assertSchemaMutationV259(javax.sql.DataSource source) throws Exception {
        assertSchemaMutation(source, false);
    }

    private static void assertSchemaMutation(javax.sql.DataSource source, boolean rewrite) throws Exception {
        var directory = java.nio.file.Files.createTempDirectory("mutation-outputs");
        try (var provider = new S3VersionedMultipartFixture(directory, "bucket", "");
                var ignored = provider.trustInIsolatedJvm()) {
            assertSchemaMutation(source, provider, rewrite);
        }
    }

    private static void assertSchemaMutation(javax.sql.DataSource source, S3VersionedMultipartFixture provider,
            boolean rewrite) throws Exception {
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, ROOT,
                provider.endpoint(), "us-east-1", Map.of(), Map.of("path-style-access", "true"));
        var chain = seedMutation(source, provider, location.revisionScopeSha256(), rewrite);
        var ownerStore = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(source);
        var duration = java.time.Duration.ofMinutes(5);
        String execution = "schema-mutation-v259";
        var owner = new java.util.concurrent.atomic.AtomicReference<>(ownerStore.tryAcquire(
                execution, "coordinator", "process", duration).orElseThrow());
        var guardChecks = new java.util.concurrent.atomic.AtomicInteger();
        var catalog = mutationCatalog(source, owner, guardChecks);
        var base = catalog.snapshot(catalog.load(KEY).orElseThrow());
        assertThat(base.reference().membershipId()).isEqualTo(chain.appended().membershipId());
        var target = new SourceTableState(KEY, "table-id", ROOT, 1, 4, 3, 4, digestBytes("new-schema"),
                new byte[]{2});
        SourceSchemaEvolutionIntent.Change change = rewrite
                ? new SourceSchemaEvolutionIntent.ChangeColumnType(7, "label",
                        new Schema(List.of(Field.nullable("label", new ArrowType.Int(64, true))))
                                .serializeAsMessage(), 8)
                : new SourceSchemaEvolutionIntent.RenameColumn(7, "label", "category");
        var intent = new SourceSchemaEvolutionIntent(execution, base, target, change);
        String fingerprint = Sha256Digests.sha256Hex("mutation intent");
        var joined = issueMutation(catalog, intent, owner.get(), fingerprint);
        var kinds = rewrite
                ? List.of(SourceMutationOutputKind.TRANSACTION, SourceMutationOutputKind.MANIFEST,
                        SourceMutationOutputKind.DATA)
                : List.of(SourceMutationOutputKind.TRANSACTION, SourceMutationOutputKind.MANIFEST);
        if (rewrite) {
            rejectWrongRewritePath(source, SourceMutationOutput.expected(joined, SourceMutationOutputKind.DATA));
        } else {
            assertThatThrownBy(() -> SourceMutationOutput.expected(joined, SourceMutationOutputKind.DATA))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var outputs = transferMutation(catalog, provider, location, intent, joined, kinds);
        var originalOwner = owner.get();
        assertThat(ownerStore.yield(originalOwner)).isTrue();
        owner.set(ownerStore.tryAcquire(execution, "coordinator", "recovered", duration).orElseThrow());
        assertThat(catalog.reopenSchemaEvolutionIntent(execution, base).orElseThrow().change()).isEqualTo(change);
        var recovered = catalog.reopenSchemaMutation(intent).orElseThrow();
        assertThat(recovered.request()).isEqualTo(joined.request());
        assertThat(recovered.joined()).isEqualTo(joined.joined());
        try (var clientOwner = mutationProvider()) {
            var storage = clientOwner.accessor(location.profile());
            for (var kind : kinds) {
                var output = SourceMutationOutput.expected(recovered, kind);
                var exact = ReservedObjectTransfer.recoverAcknowledged(storage, location, output.relativePath(),
                        new MutationReservation(catalog, intent, recovered, output));
                assertThat(outputs).contains(output.verified(exact.revision(), exact.sha256()));
            }
        }
        assertThat(provider.requests().stream().filter(r -> "PUT".equals(r.method())).count()).isEqualTo(kinds.size());
        assertThat(provider.currentObjects()).hasSize(kinds.size());
        Optional<ExactReceipt> data = rewrite ? Optional.of(outputs.get(2)) : Optional.empty();
        var proof = observeMutation(catalog, intent, recovered, owner.get(), outputs, data);
        var accepted = catalog.adoptSchemaMutation(intent, recovered, proof);
        assertThat(accepted.reference().membershipId()).isEqualTo(fingerprint);
        assertThat(catalog.load(KEY).orElseThrow().schemaSha256()).containsExactly(target.schemaSha256());
        assertThat(catalog.load(KEY).orElseThrow().version()).isEqualTo(3);
        assertThat(catalog.acceptedExactClosure(accepted.reference()).orElseThrow().dataMembershipSha256())
                .isEqualTo(rewrite ? membership(List.of(data.orElseThrow())) : chain.appendSeal().dataMembershipSha256());
        assertThat(catalog.acceptedExactClosure(base.reference()).orElseThrow()).isEqualTo(chain.appendSeal());
        assertThat(catalog.adoptSchemaMutation(intent, recovered, proof).reference().membershipId())
                .isEqualTo(fingerprint);
        assertThat(guardChecks.get()).isGreaterThan(3);
        try (var connection = source.getConnection()) {
            assertThat(count(connection, "managed_source_mutation_preparations")).isOne();
            assertThat(count(connection, "managed_source_mutation_outputs")).isEqualTo(kinds.size());
            try (var query = connection.prepareStatement("""
                    SELECT ordinary_append_mutation_parent(p),object_count
                    FROM managed_source_publications p WHERE fingerprint=?
                    """)) {
                query.setString(1, fingerprint);
                try (var row = query.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getBoolean(1)).isTrue();
                    assertThat(row.getInt(2)).isEqualTo(kinds.size());
                }
            }
        }
    }

    private static Chain seedMutation(javax.sql.DataSource source, S3VersionedMultipartFixture provider,
            String exactScope, boolean rewrite) throws Exception {
        Chain chain;
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.createStatement()) {
                statement.execute("""
                        INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                        VALUES('scope','CONNECTOR','lance','ACTIVE',
                        '{"warehouse":"s3://bucket/warehouse","native.storage.s3.endpoint":"%s",
                          "native.storage.s3.region":"us-east-1","native.storage.s3.path-style-access":"true",
                          "native.storage.s3.tls-enabled":"true"}','instance',1)
                        """.formatted(provider.endpoint()));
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
                statement.execute("INSERT INTO tenant_user_memberships VALUES ('schema-user','tenant','MEMBER')");
            }
            assertThat(JdbcSourceNamespace.exactRevisionScope(connection, DEPLOYMENT, ROOT)).isEqualTo(exactScope);
            chain = createVersionTwo(connection, exactScope, JdbcSourcePreparationInvocations::acknowledge,
                    !rewrite);
            connection.commit();
        }
        return chain;
    }

    private static JdbcManagedSourceCatalog mutationCatalog(javax.sql.DataSource source,
            java.util.concurrent.atomic.AtomicReference<ExecutionAnchor> owner,
            java.util.concurrent.atomic.AtomicInteger guardChecks) {
        return new JdbcManagedSourceCatalog(source, DEPLOYMENT, ignored -> owner.get(),
                new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence(),
                new org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority() {
                    @Override public List<org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot>
                            observe(Connection c, String principal, java.util.Set<String> names) {
                        throw new AssertionError();
                    }
                    @Override public void requireCurrent(Connection c, String principal,
                            List<org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot> models) {
                        throw new AssertionError();
                    }
                }, (connection, principal, scope) -> {
                    assertThat(principal).isEqualTo("schema-user");
                    assertThat(scope.permissions()).hasSize(2);
                    guardChecks.incrementAndGet();
                    return java.util.Set.of("fixture");
                });
    }

    private static SourceSchemaMutationAuthority.Issued issueMutation(JdbcManagedSourceCatalog catalog,
            SourceSchemaEvolutionIntent intent, ExecutionAnchor owner, String fingerprint) throws Exception {
        var base = intent.base();
        var execution = intent.executionId();
        boolean rewrite = intent.change() instanceof SourceSchemaEvolutionIntent.ChangeColumnType;
        var catalogWire = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("scope")
                .setConnectorProvider("lance").setCatalogIncarnationId("instance").setCatalogRevision(1)
                .setConfigurationFingerprint(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(
                        digestBytes("catalog"))).build();
        String transactionUuid = "8fa7bc7a-c1cf-4fd3-a480-8fadb8dbf988";
        var frozenIdentity = org.pangrova.protocol.v2.LanceMutationIntent.newBuilder()
                .setPublicationIntentId(fingerprint).setTransactionUuid(transactionUuid)
                .setTimestampEpochNanos(1_800_000_000_000_000_000L).build();
        var sourceWire = org.pangrova.protocol.catalog.NativeDatasetMutationCodec.bind(
                base.reference(), catalogWire, catalog, frozenIdentity);
        var builder = org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest.newBuilder()
                .setCatalog(catalogWire).setSource(sourceWire).setDatasetUri(ROOT).setVersion(2)
                .setManifestSha256(sourceWire.getAcceptedSnapshot().getManifestSha256())
                .setSecurity(org.pangrova.protocol.v2.SecurityContext.newBuilder().setTenantId("tenant")
                        .setPrincipal("schema-user"))
                .setExecutionId(execution).setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity
                        .newBuilder().setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                        .setFencingToken(owner.fencingToken()))
                .setControlEpoch(1).setDeadlineEpochMs(owner.expiresAt().toEpochMilli());
        var request = NativeDatasetMutationCodec.bindSchemaChange(builder, intent).build();
        var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName("scope", "db", "records");
        var permission = org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.encode(
                org.pangrova.security.api.authorization.DeferredAuthorizationScope.raw(
                        table, java.util.Set.of("label"), table));
        var issued = catalog.issueSchemaMutation(intent, request, "https://worker.fixture", permission);
        assertThat(issued.firstDispatch()).isTrue();
        var prior = catalog.issueSchemaMutation(intent, request, "https://worker.fixture", permission);
        assertThat(prior.invocation().invocationId()).isEqualTo(issued.invocation().invocationId());
        assertThat(prior.firstDispatch()).isFalse();
        assertThat(catalog.reopenSchemaMutation(intent).orElseThrow().request()).isEqualTo(request);
        assertThat(catalog.load(KEY).orElseThrow().version()).isEqualTo(2);

        var manifestBytes = com.google.protobuf.ByteString.copyFromUtf8("fixture candidate manifest");
        var transactionBytes = com.google.protobuf.ByteString.copyFromUtf8("fixture sdk transaction");
        String transactionPath = "_transactions/2-" + transactionUuid + ".txn";
        var candidate = org.pangrova.protocol.v2.LanceMutationCandidate.newBuilder()
                .setSourceManifestSha256(request.getManifestSha256()).setCandidateManifestBytes(manifestBytes)
                .setCandidateManifestSha256(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(
                        manifestBytes.toByteArray())).setIntent(frozenIdentity)
                .setTransactionSha256(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(
                        transactionBytes.toByteArray())).setTransactionRelativePath(transactionPath).build();
        var dataBytes = rewrite ? com.google.protobuf.ByteString.copyFromUtf8("fixture rewritten DATA")
                : com.google.protobuf.ByteString.EMPTY;
        var result = org.pangrova.protocol.v2.PrepareSchemaEvolutionResult.newBuilder().setCandidate(candidate)
                .setRewriteData(dataBytes)
                .setManifestSha256(request.getManifestSha256()).setTransactionBytes(transactionBytes)
                .setNewVersion(3).setSdkJoined(true).build();
        var joined = catalog.joinSchemaMutation(intent, issued, result);
        assertThat(catalog.reopenSchemaMutation(intent).orElseThrow().joined()).contains(result);
        assertThat(catalog.load(KEY).orElseThrow().version()).isEqualTo(2);
        return joined;
    }

    private static List<ExactReceipt> transferMutation(JdbcManagedSourceCatalog catalog,
            S3VersionedMultipartFixture provider, ObjectLocation location, SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued joined, List<SourceMutationOutputKind> kinds) throws Exception {
        var outputs = new ArrayList<ExactReceipt>();
        try (var clientOwner = mutationProvider()) {
            var storage = clientOwner.accessor(location.profile());
            for (var kind : kinds) {
                var frozen = SourceMutationOutput.frozenSchema(joined, kind);
                var output = frozen.output();
                var transfer = outputTransfer(catalog, intent, joined, output, storage, location, frozen.bytes());
                var direct = provider.historicalObject(output.target().objectKey(), transfer.revision().versionId())
                        .orElseThrow();
                assertThat(direct.sha256()).isEqualTo(output.sha256());
                long putCount = provider.requests().stream().filter(r -> "PUT".equals(r.method())).count();
                var recovered = ReservedObjectTransfer.recoverAcknowledged(storage, location, output.relativePath(),
                        new MutationReservation(catalog, intent, joined, output));
                assertThat(recovered).isEqualTo(transfer);
                assertThat(provider.requests().stream().filter(r -> "PUT".equals(r.method())).count())
                        .isEqualTo(putCount);
                outputs.add(output.verified(transfer.revision(), transfer.sha256()));
            }
        }
        return outputs;
    }

    private static org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof observeMutation(
            JdbcManagedSourceCatalog catalog, SourceSchemaEvolutionIntent intent,
            SourceSchemaMutationAuthority.Issued recovered, ExecutionAnchor owner, List<ExactReceipt> outputs,
            Optional<ExactReceipt> data) {
        var request = recovered.request();
        var sourceWire = request.getSource();
        var target = intent.target();
        boolean rewrite = data.isPresent();
        var transaction = outputs.get(0);
        var manifest = outputs.get(1);
        // Explicit Native wire fixture: the provider outputs above are actual SDK-authored exact versions;
        // manifest interpretation is deliberately not claimed as an actual Native runtime observation.
        var current = org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                .setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                .setFencingToken(owner.fencingToken()).build();
        assertThat(recovered.firstDispatch()).isFalse();
        var observation = NativeSchemaMutationObservationCodec.bind(recovered, manifest, transaction, data,
                current, 2, owner.expiresAt().toEpochMilli());
        var fieldCodec = ProtocolChecksums.sha256("fixture-field-codec".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var semantics = ProtocolChecksums.sha256(digestBytes(rewrite ? "int32" : "string"));
        var before = LanceObservedMutationManifest.newBuilder().setVersion(2).setRows(4)
                .setSchemaSha256(sourceWire.getAcceptedSnapshot().getPhysicalSchemaSha256())
                .setManifest(sourceWire.getExactReceipts().getManifest()).setFieldCodecSha256(fieldCodec)
                .addFields(LanceObservedSchemaField.newBuilder().setFieldId(7).setParentFieldId(-1)
                        .setName("label").setSemanticSha256(semantics));
        var after = LanceObservedMutationManifest.newBuilder().setVersion(3).setRows(4)
                .setSchemaSha256(org.pangrova.protocol.v2.Checksum.newBuilder()
                        .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(target.schemaSha256())))
                .setManifest(observation.getCandidateManifest()).setFieldCodecSha256(fieldCodec)
                .addFields(LanceObservedSchemaField.newBuilder().setFieldId(rewrite ? 8 : 7).setParentFieldId(-1)
                        .setName(rewrite ? "label" : "category")
                        .setSemanticSha256(rewrite ? ProtocolChecksums.sha256(digestBytes("int64")) : semantics));
        for (var member : sourceWire.getExactReceipts().getObjectsList()) {
            var selected = LanceObservedMutationMember.newBuilder().setRelativePath(member.getRelativePath())
                    .setBytes(member.getRevision().getSizeBytes());
            before.addMembers(selected);
            if (!rewrite) after.addMembers(selected);
        }
        if (rewrite) {
            var replacement = observation.getCandidateData();
            after.addMembers(LanceObservedMutationMember.newBuilder().setRelativePath(replacement.getRelativePath())
                    .setBytes(replacement.getRevision().getSizeBytes()));
        }
        var observed = ObserveSchemaMutationResult.newBuilder()
                .setJoinedResponseSha256(observation.getJoinedResponseSha256()).setBase(before).setCandidate(after)
                .setTransaction(observation.getCandidateTransaction()).setSdkJoined(true);
        if (rewrite) {
            observed.setChangeColumnType(request.getChangeColumnType());
        } else {
            observed.setRenameField(request.getRenameField());
        }
        return NativeSchemaMutationObservationCodec.proof(intent, recovered, observation, observed.build(), catalog);
    }

    private static void rejectWrongRewritePath(javax.sql.DataSource source, SourceMutationOutput data)
            throws Exception {
        try (var connection = source.getConnection();
                var insert = connection.prepareStatement("""
                        INSERT INTO managed_source_mutation_outputs
                            (fingerprint,kind,relative_path,provider,scope_sha256,object_key,bytes,sha256)
                        VALUES(?,'DATA','data/other.lance','S3',?,'warehouse/table.lance/data/other.lance',?,?)
                        """)) {
            insert.setString(1, data.fingerprint());
            insert.setString(2, data.target().scopeSha256());
            insert.setLong(3, data.target().sizeBytes());
            insert.setString(4, data.sha256());
            assertThatThrownBy(insert::executeUpdate)
                    .hasMessageContaining("Replacement DATA requires its original type allocation and transaction");
        }
    }

    private static S3ObjectStoreAccessorProvider mutationProvider() {
        return new S3ObjectStoreAccessorProvider(
                StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")));
    }

    private static ReservedObjectTransfer.Verified outputTransfer(JdbcManagedSourceCatalog catalog,
            SourceSchemaEvolutionIntent intent, SourceSchemaMutationAuthority.Issued issued,
            SourceMutationOutput output, ObjectStoreAccessor storage, ObjectLocation location,
            com.google.protobuf.ByteString bytes) throws Exception {
        assertThat(ReservedObjectTransfer.preflight(storage, location, output.relativePath(),
                output.target().sizeBytes(), output.sha256()).target()).isEqualTo(output.target());
        assertThat(catalog.reserveSchemaOutput(intent, issued, output).state().name()).isEqualTo("RESERVED");
        try (var input = bytes.newInput()) {
            var verified = ReservedObjectTransfer.submit(storage, location, output.relativePath(),
                    new MutationReservation(catalog, intent, issued, output), input, "application/octet-stream");
            assertThat(catalog.inspectSchemaOutput(intent, issued, output).orElseThrow().state().name())
                    .isEqualTo("VERIFIED");
            return verified;
        }
    }

    private record MutationReservation(JdbcManagedSourceCatalog catalog, SourceSchemaEvolutionIntent change,
            SourceSchemaMutationAuthority.Issued issued, SourceMutationOutput output)
            implements ReservedObjectTransfer.OriginalReservation {
        @Override public ReservedObjectTransfer.Intent intent() {
            return new ReservedObjectTransfer.Intent(output.target(), output.sha256());
        }

        @Override public void requireCurrent() {}

        @Override public void start() {
            catalog.startSchemaOutput(change, issued, output);
        }

        @Override public void acknowledge(ExactObjectRevision original) {
            catalog.acknowledgeSchemaOutput(change, issued, output, original);
        }

        @Override public ExactObjectRevision acknowledged() {
            return catalog.acknowledgedSchemaOutput(change, issued, output);
        }

        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision original, String digest) {
            var receipt = catalog.confirmSchemaOutput(change, issued, output, original, digest);
            return new ReservedObjectTransfer.Verified(receipt.revision(), receipt.sha256());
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
        return createAppend(connection, SCOPE);
    }

    static AcceptedSourceSnapshot createOrdinaryAcceptedAppend(Connection connection, String scope) throws Exception {
        return createAppend(connection, scope).appended();
    }

    static AcceptedSourceSnapshot createOrdinaryAcceptedOverwrite(Connection connection, AcceptedSourceSnapshot base)
            throws Exception {
        var data = receipt("data/ordinary.lance", "fixture-ordinary", 19, base.exactRevisionScopeSha256());
        var overwrite = physicalCandidate(2, Optional.of(base), "3", false, data, 4, 1);
        sealFixture(connection, overwrite, List.of(data), JdbcSourcePreparationInvocations::acknowledge);
        verifyAccepted(connection, overwrite.header().candidate(), List.of(data));
        return overwrite.header().candidate();
    }

    private static Chain createAppend(Connection connection, String scope) throws Exception {
        return createAppend(connection, scope, JdbcSourcePreparationInvocations::acknowledge);
    }

    private static Chain createAppend(Connection connection, String scope, FixtureAcknowledger receipts)
            throws Exception {
        return createVersionTwo(connection, scope, receipts, true);
    }

    private static Chain createVersionTwo(Connection connection, String scope, FixtureAcknowledger receipts,
            boolean append) throws Exception {
        return createVersionTwo(connection, scope, receipts, append,
                JdbcSourceExactClosuresIntegrationTest::verifyAccepted);
    }

    private static Chain createVersionTwo(Connection connection, String scope, FixtureAcknowledger receipts,
            boolean append, FixtureVerifier verifier) throws Exception {
        var firstData = receipt("data/a-initial.lance", "fixture-data-initial", 13, scope);
        var addedData = receipt("data/b-appended.lance", "fixture-data-appended", 17, scope);
        var initial = physicalCandidate(0, Optional.empty(), "1", false, firstData, 0, 2);
        sealFixture(connection, initial, List.of(firstData), receipts);
        var firstSeal = verifier.verify(connection, initial.header().candidate(), List.of(firstData));
        var appended = physicalCandidate(1, Optional.of(initial.header().candidate()), "2", append, addedData, 2, 4);
        var members = append ? List.of(firstData, addedData) : List.of(addedData);
        sealFixture(connection, appended, members, receipts);
        var appendSeal = verifier.verify(connection, appended.header().candidate(), members);
        assertThat(count(connection, "managed_source_exact_closure_receipts")).isEqualTo(4);
        assertThat(count(connection, "managed_source_exact_closure_members")).isEqualTo(append ? 3 : 2);
        return new Chain(initial.header().candidate(), appended.header().candidate(), firstData, addedData,
                firstSeal, appendSeal);
    }

    private static void overwrite(Connection connection, Chain chain) throws Exception {
        overwrite(connection, chain, JdbcSourcePreparationInvocations::acknowledge);
    }

    private static void overwrite(Connection connection, Chain chain, FixtureAcknowledger receipts)
            throws Exception {
        overwrite(connection, chain, receipts, JdbcSourceExactClosuresIntegrationTest::verifyAccepted);
    }

    private static AcceptedSourceSnapshot overwrite(Connection connection, Chain chain, FixtureAcknowledger receipts,
            FixtureVerifier verifier) throws Exception {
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
        acknowledge(connection, stale, issued, manifest(stale), staleMembers, staleDigest, receipts);
        assertThatThrownBy(() -> admit(connection, stale, issued, manifest(stale), staleMembers, staleDigest))
                .hasMessageContaining("Exact source receipt admission failed")
                .hasStackTraceContaining("Exact receipt requires its originally registered physical SOURCE object");
        connection.rollback(checkpoint);

        var overwrite = physicalCandidate(2, base, "3", false, replacement, 4, 1);
        sealFixture(connection, overwrite, List.of(replacement), receipts);
        assertThat(verifier.verify(connection, overwrite.header().candidate(), List.of(replacement))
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
        assertThat(verifier.verify(connection, chain.initial(), List.of(chain.firstData())))
                .isEqualTo(chain.firstSeal());
        assertThat(verifier.verify(connection, chain.appended(), List.of(chain.firstData(), chain.addedData())))
                .isEqualTo(chain.appendSeal());
        assertThat(count(connection, "managed_source_exact_closure_receipts")).isEqualTo(6);
        assertThat(count(connection, "managed_source_exact_closure_members")).isEqualTo(4);
        return overwrite.header().candidate();
    }

    private static void sealFixture(Connection connection, Candidate candidate, List<ExactReceipt> data,
            FixtureAcknowledger receipts) throws Exception {
        insertReservation(connection, candidate.reservation(), candidate.header().inheritedMembership());
        JdbcSourceExactClosures.enroll(connection, DEPLOYMENT, candidate.reservation());
        var issued = prepare(connection, candidate, true);
        var originalManifest = manifest(candidate);
        String digest = membership(data);
        acknowledge(connection, candidate, issued, originalManifest, data, digest, receipts);
        admit(connection, candidate, issued, originalManifest, data, digest);
        acceptFixture(connection, candidate.reservation().fingerprint());
    }

    @FunctionalInterface
    private interface FixtureVerifier {
        AcceptedSourceClosure verify(Connection connection, AcceptedSourceSnapshot publication,
                List<ExactReceipt> expected) throws Exception;
    }

    // V232/V233 predate the V388 retained-read owner. Inspect original persisted
    // evidence in the historical schema; never use this verifier in production.
    private static AcceptedSourceClosure verifyHistoricalAccepted(Connection connection,
            AcceptedSourceSnapshot publication, List<ExactReceipt> expected) throws Exception {
        AcceptedSourceClosure seal;
        try (var query = connection.prepareStatement("""
                SELECT s.data_count,s.data_sha256,r.* FROM managed_source_publications p
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_source_exact_closure_receipts r ON r.fingerprint=s.fingerprint
                    AND r.relative_path=s.manifest_relative_path
                WHERE p.fingerprint=? AND p.state='ACCEPTED'
                """)) {
            query.setString(1, publication.membershipId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                var actual = historicalReceipt(row, publication.datasetUri());
                assertThat(actual).isEqualTo(receipt(publication.manifestRelativePath(),
                        "fixture-manifest-version", publication.manifestSize(), publication.exactRevisionScopeSha256()));
                seal = new AcceptedSourceClosure(SourceRetentionIdentity.from(publication), actual,
                        row.getLong("data_count"), row.getString("data_sha256"));
                assertThat(row.next()).isFalse();
            }
        }
        var actual = new ArrayList<ExactReceipt>();
        try (var query = connection.prepareStatement("""
                SELECT r.* FROM managed_source_exact_closure_members m
                JOIN managed_source_exact_closure_receipts r
                    ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path
                WHERE m.fingerprint=? ORDER BY m.relative_path COLLATE "C"
                """)) {
            query.setString(1, publication.membershipId());
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    actual.add(historicalReceipt(rows, publication.datasetUri()));
                }
            }
        }
        assertThat(actual).containsExactlyElementsOf(expected);
        assertThat(seal.dataObjects()).isEqualTo(actual.size());
        assertThat(seal.dataMembershipSha256()).isEqualTo(membership(expected));
        return seal;
    }

    private static ExactReceipt historicalReceipt(java.sql.ResultSet row, String root) throws java.sql.SQLException {
        return new ExactReceipt(root + "/" + row.getString("relative_path"),
                new ExactObjectRevision(StorageType.valueOf(row.getString("provider")), row.getString("scope_sha256"),
                        row.getString("object_key"), row.getString("version_id"), row.getLong("size_bytes")),
                row.getString("content_sha256"));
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
        var scope = ownData.revision().scopeSha256();
        var draft = candidate(version, base, pattern, scope);
        var original = draft.reservation();
        var previous = original.base();
        var state = new SourceTableState(previous.key(), previous.tableId(), previous.datasetUri(),
                previous.generation(), previous.revision(), previous.version(), baseRows,
                previous.schemaSha256(), previous.payload());
        var reservation = new SourcePublicationReservation(state, original.executionId(), original.fingerprint(),
                original.manifestRelativePath(), base, scope);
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
        acknowledge(connection, candidate, invocation, manifest, data, digest,
                JdbcSourcePreparationInvocations::acknowledge);
    }

    private static void acknowledge(Connection connection, Candidate candidate, SourcePrepareInvocation invocation,
            ExactReceipt manifest, List<ExactReceipt> data, String digest, FixtureAcknowledger receipts)
            throws Exception {
        receipts.acknowledge(connection, candidate.reservation(), invocation,
                SourceExactClosureAck.digest(candidate.reservation(), candidate.header(), invocation,
                        manifest, data.size(), digest));
    }

    @FunctionalInterface
    private interface FixtureAcknowledger {
        void acknowledge(Connection connection, SourcePublicationReservation original,
                SourcePrepareInvocation invocation, byte[] digest) throws Exception;
    }

    // Seed already-issued producer evidence using the schema under test, without weakening production SQL.
    private static void acknowledgeV233(Connection connection, SourcePublicationReservation original,
            SourcePrepareInvocation invocation, byte[] digest) throws Exception {
        try (var update = connection.prepareStatement("""
                UPDATE managed_source_prepare_invocations
                SET state='DRAINED',response_sha256=?,drained_at=clock_timestamp()
                WHERE invocation_id=? AND fingerprint=? AND execution_id=? AND request_sha256=? AND state='ISSUED'
                """)) {
            update.setBytes(1, digest);
            update.setString(2, invocation.invocationId());
            update.setString(3, original.fingerprint());
            update.setString(4, original.executionId());
            update.setBytes(5, invocation.requestSha256());
            assertThat(update.executeUpdate()).isEqualTo(1);
        }
    }

    private static String membership(List<ExactReceipt> data) {
        var scope = data.isEmpty() ? EXACT
                : new CatalogObjectMembership.Scope(data.get(0).revision().scopeSha256(), ROOT);
        return CatalogObjectMembership.verifyExact(scope, required(data).iterator(), data.iterator()).digest(scope);
    }

    private static List<Required> required(List<ExactReceipt> data) {
        return data.stream().map(item -> new Required(item.uri(), item.revision().sizeBytes())).toList();
    }

    private record Candidate(SourcePublicationReservation reservation, PreparedSourcePublication header,
            List<SourceObjectPage.ObjectReference> objects) { }

    private static Candidate candidate(long version, Optional<AcceptedSourceSnapshot> parent, String pattern) {
        return candidate(version, parent, pattern, SCOPE);
    }

    private static Candidate candidate(long version, Optional<AcceptedSourceSnapshot> parent, String pattern,
            String scope) {
        String fingerprint = pattern.repeat(64);
        var base = new SourceTableState(KEY, "table-id", ROOT, 1, version + 1, version,
                version == 0 ? 0 : 2, SHA, new byte[]{1});
        var reservation = new SourcePublicationReservation(base, "execution-" + pattern, fingerprint,
                "_pangrova/prepared/" + fingerprint + ".manifest", parent, scope);
        var candidate = new AcceptedSourceSnapshot(DEPLOYMENT, "tenant", "table-id", 1, ROOT, version + 1,
                reservation.manifestRelativePath(), digestBytes(reservation.manifestRelativePath()), SHA,
                7, "V2", fingerprint, 1, scope);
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
        return receipt(candidate.reservation().manifestRelativePath(), "fixture-manifest-version", 7,
                candidate.reservation().exactRevisionScopeSha256());
    }

    private static ExactReceipt receipt(String path, String version, long bytes) {
        return receipt(path, version, bytes, SCOPE);
    }

    private static ExactReceipt receipt(String path, String version, long bytes, String scope) {
        return new ExactReceipt(ROOT + "/" + path,
                new ExactObjectRevision(StorageType.S3, scope, "warehouse/table.lance/" + path, version, bytes),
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
            insert.setString(8, reservation.exactRevisionScopeSha256());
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
