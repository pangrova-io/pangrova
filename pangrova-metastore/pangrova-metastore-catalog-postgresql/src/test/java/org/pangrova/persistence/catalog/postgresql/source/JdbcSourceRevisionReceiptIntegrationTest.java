package org.pangrova.persistence.catalog.postgresql.source;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCleanupAbsenceProof;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PG registration/sealing/reading with actual immutable receipt shape (no cloud mutation). */
class JdbcSourceRevisionReceiptIntegrationTest {
    private static final String ROOT = "s3://bucket/warehouse/table.lance";
    private static final String SCOPE = "56aaf95b6811e83b88dbb1dad273dca29b8f865825ea433be3049c6b9a46804c";
    private static final String FINGERPRINT = "a".repeat(64);
    private static final String LEGACY = "a3739abc71557998bab5aa5ba26870b75c7234eee10f01d4cce7c2097fe1a1e1";
    private static final byte[] SHA = HexFormat.of().parseHex("ab".repeat(32));

    @Test
    void frozenScopeAndTypedSidecarSurvivePublicationWithoutGrantingPhysicalCleanup() throws Exception {
        exercise(MigratedPostgres.create());
    }

    static void exercise(DataSource source) throws Exception {
        var deployment = new SourceCatalogDeployment("source-scope", "source-instance", 1);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
        seedFrozenScope(source, deployment, key);
        var reader = authority(source, deployment);
        var accepted = reader.load(key).orElseThrow();
        assertThat(reader.snapshot(accepted).reference().exactRevisionScopeSha256()).isEqualTo(SCOPE);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE catalog_definitions SET revision=2,properties=jsonb_set(properties,"
                    + "'{native.storage.s3.endpoint}',to_jsonb('https://other:9000'::text)) WHERE name='source-scope'");
        }
        var changed = authority(source, new SourceCatalogDeployment(deployment.catalog(), deployment.incarnation(), 2));
        assertThatThrownBy(() -> changed.snapshot(changed.load(key).orElseThrow()))
                .hasMessageContaining("original scope");
    }

    @Test
    void mediaRequiresTheEntireAcceptedSnapshotBeforeResolvingAnyRetainedObject() throws Exception {
        var source = MigratedPostgres.create();
        var deployment = new SourceCatalogDeployment("source-scope", "source-instance", 1);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
        seedFrozenScope(source, deployment, key);
        var reader = authority(source, deployment);
        var accepted = reader.snapshot(reader.load(key).orElseThrow()).reference();
        var changed = new AcceptedSourceSnapshot(deployment, accepted.tenant(), accepted.tableId(),
                accepted.generation() + 1, accepted.datasetUri(), accepted.version(), accepted.manifestRelativePath(),
                accepted.manifestSha256(), accepted.schemaSha256(), accepted.manifestSize(), accepted.namingScheme(),
                accepted.membershipId(), accepted.acceptedOriginRevision(), accepted.exactRevisionScopeSha256());
        var identity = SourceRetentionIdentity.from(accepted);
        assertThat(SourceRetentionIdentity.from(changed)).isEqualTo(identity);
        var anchors = new JdbcExecutionAnchorStore(source);
        var owner = anchors.tryAcquire(UUID.randomUUID().toString(), "media-owner", "original",
                java.time.Duration.ofMinutes(1)).orElseThrow();
        try {
            var forged = new StageFileSnapshotAuthority.Selection(key, changed, owner, "attachment",
                    UUID.randomUUID(), "a".repeat(64), "b".repeat(64), 20, "application/octet-stream");
            assertThatThrownBy(() -> reader.pinRetainedStageFile(forged))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact accepted snapshot");
            assertThatThrownBy(() -> reader.validateRetainedSnapshot(key, identity, forged.pin()))
                    .hasMessageContaining("no active pin");
            reader.pinRetainedSnapshot(key, identity, forged.pin());
            assertThatThrownBy(() -> reader.requireRetainedStageFile(forged))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact accepted snapshot");
            assertThatThrownBy(() -> reader.retainedBlobField(key, forged.pin(), changed))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact accepted snapshot");
            var absent = new StageFileSnapshotAuthority.Selection(key, accepted, owner, forged.field(),
                    forged.publicationId(), forged.locatorSha256(), forged.contentSha256(), forged.bytes(),
                    forged.mimeType());
            assertThatThrownBy(() -> reader.requireRetainedStageFile(absent))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("no matching Stage FILE root");
        } finally {
            assertThat(anchors.release(owner)).isTrue();
        }
    }

    @Test
    void originalGenerationRetirementRequiresExactV168Tombstone() throws Exception {
        exerciseGenerationRetirement(MigratedPostgres.create());
    }

    static void exerciseGenerationRetirement(DataSource source) throws Exception {
        var deployment = new SourceCatalogDeployment("source-scope", "source-instance", 1);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
        seedFrozenScope(source, deployment, key);
        var reader = authority(source, deployment);
        var original = reader.load(key).orElseThrow();
        var identity = SourceRetentionIdentity.from(reader.snapshot(original).reference());
        var owner = SnapshotPinOwner.forMaterializationGeneration(UUID.randomUUID(), UUID.randomUUID());
        var receipt = new RetainedGenerationOutput.Receipt(key.table(), original.version(), FINGERPRINT,
                HexFormat.of().formatHex(SHA), owner);

        reader.pinRetainedSnapshot(key, identity, owner);
        assertThat(reader.generationOutputRetirement(key, receipt)).isEmpty();
        reader.drop(original);
        var active = reader.generationOutputRetirement(key, receipt).orElseThrow();
        assertThat(active.released()).isFalse();
        assertThat(active.snapshot().table().tableId()).isEqualTo(original.tableId());

        // Release commits independently: simulate losing the outer GC acknowledgement by reopening the DAO.
        reader.unpinRetainedSnapshot(key, identity, owner);
        var replay = authority(source, deployment);
        assertThat(replay.retainedGenerationOutput(key, receipt)).isEmpty();
        var tombstone = replay.generationOutputRetirement(key, receipt).orElseThrow();
        assertThat(tombstone.released()).isTrue();
        assertThat(SourceRetentionIdentity.from(tombstone.snapshot().reference())).isEqualTo(identity);
        var otherOwner = new RetainedGenerationOutput.Receipt(key.table(), receipt.version(), receipt.fingerprint(),
                receipt.manifestSha256(), SnapshotPinOwner.forMaterializationGeneration(
                        UUID.randomUUID(), UUID.randomUUID()));
        assertThat(replay.generationOutputRetirement(key, otherOwner)).isEmpty();

        var replacement = new SourceTableState(key, "replacement-id", ROOT + "-recreated",
                1, 1, 0, 0, SHA, new byte[]{1});
        replay.create(replacement);
        assertThat(replay.generationOutputRetirement(key, receipt)).isEmpty();
        var replacementHead = replay.load(key).orElseThrow();
        assertThat(replacementHead.tableId()).isEqualTo(replacement.tableId());
        replay.drop(replacementHead);
        assertThat(replay.generationOutputRetirement(key, receipt)).isPresent();

        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE catalog_definitions SET revision=2 WHERE name='source-scope'");
        }
        assertThatThrownBy(() -> replay.generationOutputRetirement(key, receipt))
                .isInstanceOf(SecurityException.class);
        var revisedDeployment = new SourceCatalogDeployment(deployment.catalog(), deployment.incarnation(), 2);
        assertThat(authority(source, revisedDeployment).generationOutputRetirement(key, receipt)).isEmpty();
    }

    private static void seedFrozenScope(DataSource source, SourceCatalogDeployment deployment, SourceTableKey key)
            throws Exception {
        var base = new SourceTableState(key, "table-id", ROOT, 1, 1, 0, 0, SHA, new byte[]{1});
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            provision(connection);
            String scope = JdbcSourceNamespace.exactRevisionScope(connection, deployment, ROOT);
            assertThat(scope).isEqualTo(SCOPE);
            var reservation = new SourcePublicationReservation(base, "execution", FINGERPRINT,
                    "_pangrova/prepared/" + FINGERPRINT + ".manifest", Optional.empty(), scope);
            insertReservation(connection, reservation);
            var objects = List.of(new SourceObjectPage.ObjectReference(reservation.manifestRelativePath(), 7,
                            SourceObjectPurpose.SOURCE),
                    new SourceObjectPage.ObjectReference("_pangrova/staged/winner.txn", 11,
                            SourceObjectPurpose.WINNER_SIDECAR, "winner-version"),
                    new SourceObjectPage.ObjectReference("data/chunk.lance", 13, SourceObjectPurpose.SOURCE));
            assertThat(HexFormat.of().formatHex(SourceObjectPage.digest(objects))).isEqualTo(LEGACY);
            var candidate = new AcceptedSourceSnapshot(deployment, "tenant", "table-id", 1, ROOT, 1,
                    reservation.manifestRelativePath(), SHA, SHA, 7, "V2", FINGERPRINT, 1, scope);
            var header = new PreparedSourcePublication(candidate, 2, objects.size(), SourceObjectPage.digest(objects), "");
            var first = new SourceObjectPage(0, "", objects.subList(0, 2),
                    SourceObjectPage.digest(objects.subList(0, 2)), false);
            var last = new SourceObjectPage(1, first.lastPath(), objects.subList(2, 3),
                    SourceObjectPage.digest(objects.subList(2, 3)), true);
            JdbcSourceObjectRegistrar.register(connection, deployment, reservation, header, first);
            JdbcSourceObjectRegistrar.register(connection, deployment, reservation, header, first);
            JdbcSourceObjectRegistrar.register(connection, deployment, reservation, header, last);
            JdbcSourceObjectRegistrar.requireHeader(connection, reservation, header, true);
            verifyReceipts(connection);
            var save = connection.setSavepoint();
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE managed_source_objects SET exact_revision_scope_sha256=repeat('b',64)"
                        + " WHERE purpose='WINNER_SIDECAR'");
            }
            assertThatThrownBy(() -> JdbcSourceObjectRegistrar.requireHeader(connection, reservation, header, true))
                    .hasMessageContaining("typed receipt differs");
            connection.rollback(save);
            assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, false)).isEmpty();
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE managed_source_publications SET state='ACCEPTED',payload=decode('01','hex')");
                statement.executeUpdate("UPDATE managed_source_heads SET visible_version=1,revision=2,row_count=2");
            }
            assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true)).isEmpty();
            try (var query = connection.createStatement(); var rows = query.executeQuery(
                    "SELECT reason FROM managed_source_cleanup_holds WHERE purpose='WINNER_SIDECAR'")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("TYPED_RECLAIM_QUALIFICATION_REQUIRED");
            }
            connection.commit();
        }
    }

    @Test
    void typedWinnerCleanupRequiresItsSealedPageAndOriginalAcknowledgement() throws Exception {
        exerciseWinnerCleanup(MigratedPostgres.create());
    }

    static void exerciseWinnerCleanup(DataSource source) throws Exception {
        exerciseWinnerCleanup(source, false);
    }

    private static CompletedCleanup exerciseWinnerCleanup(DataSource source, boolean historical) throws Exception {
        var deployment = new SourceCatalogDeployment("source-scope", "source-instance", 1);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
        var base = new SourceTableState(key, "table-id", ROOT, 1, 1, 0, 0, SHA, new byte[]{1});
        String checksum = "c".repeat(64);
        String sidecar = "_pangrova/staged/transaction-" + checksum + ".pb";
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            provision(connection);
            var reservation = new SourcePublicationReservation(base, "execution", FINGERPRINT,
                    "_pangrova/prepared/" + FINGERPRINT + ".manifest", Optional.empty(), SCOPE,
                    SourcePublicationReservation.WINNER_CHECKSUM_V3);
            insertReservation(connection, reservation);
            String unknownSidecar = "_pangrova/staged/transaction-" + "d".repeat(64) + ".pb";
            var objects = List.of(new SourceObjectPage.ObjectReference(reservation.manifestRelativePath(), 7,
                            SourceObjectPurpose.SOURCE),
                    new SourceObjectPage.ObjectReference(sidecar, 11, SourceObjectPurpose.WINNER_SIDECAR,
                            "winner-version", checksum),
                    new SourceObjectPage.ObjectReference(unknownSidecar, 12, SourceObjectPurpose.WINNER_SIDECAR),
                    new SourceObjectPage.ObjectReference("data/chunk.lance", 13, SourceObjectPurpose.SOURCE));
            var candidate = new AcceptedSourceSnapshot(deployment, "tenant", "table-id", 1, ROOT, 1,
                    reservation.manifestRelativePath(), SHA, SHA, 7, "V2", FINGERPRINT, 1, SCOPE);
            var header = new PreparedSourcePublication(candidate, 2, objects.size(), SourceObjectPage.digest(objects), "");
            var page = new SourceObjectPage(0, "", objects, SourceObjectPage.digest(objects), true);
            var missing = List.of(objects.get(0), new SourceObjectPage.ObjectReference(sidecar, 11,
                    SourceObjectPurpose.WINNER_SIDECAR, "winner-version"), objects.get(2), objects.get(3));
            var rejected = new SourceObjectPage(0, "", missing, page.sha256(), true);
            var save = connection.setSavepoint();
            assertThatThrownBy(() -> JdbcSourceObjectRegistrar.register(connection, deployment, reservation,
                            header, rejected)).hasMessageContaining("frozen source receipt protocol");
            connection.rollback(save);
            JdbcSourceObjectRegistrar.register(connection, deployment, reservation, header, page);
            JdbcSourceObjectRegistrar.register(connection, deployment, reservation, header, page);
            JdbcSourceObjectRegistrar.requireHeader(connection, reservation, header, true);
            // Even a complete receipt cannot be deleted until all actual preparation invocations have joined.
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE managed_source_publications SET state='ACCEPTED',payload=decode('01','hex')");
                statement.executeUpdate("INSERT INTO managed_source_prepare_invocations VALUES("
                        + "repeat('b',32),repeat('a',64),'execution',0,'','worker',decode(repeat('ab',32),'hex'),"
                        + "'coordinator','process',1,'ISSUED',NULL,clock_timestamp(),NULL)");
            }
            assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true)).isEmpty();
            assertThat(holdReason(connection, sidecar)).contains("SOURCE_PREPARATION_NOT_DRAINED");
            assertThat(holdReason(connection, unknownSidecar)).contains("MISSING_STORAGE_GENERATION");
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE managed_source_prepare_invocations SET state='DRAINED',"
                        + "response_sha256=decode(repeat('ab',32),'hex'),drained_at=clock_timestamp()");
            }
            if (!historical) {
                DatasetMediaCleanupAssertions.verifyInitialCleanupRequiresNoMediaHold(
                        connection, reservation, objects.get(1));
            }
            var batch = JdbcSourceObjectCleanup.reserve(connection, reservation, true).orElseThrow();
            assertThat(batch.objects()).containsExactly(objects.get(1));
            assertThat(holdReason(connection, sidecar)).contains("EXACT_RECLAIM_ACK_PENDING");
            assertThat(batch.exactRevisions()).singleElement().satisfies(revision -> {
                assertThat(revision.versionId()).isEqualTo("winner-version");
                assertThat(revision.scopeSha256()).isEqualTo(SCOPE);
                assertThat(revision.objectKey()).isEqualTo("warehouse/table.lance/" + sidecar);
            });
            assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true).orElseThrow().cleanupId())
                    .isEqualTo(batch.cleanupId());
            if (!historical) {
                var competingPublication = connection.setSavepoint();
                try {
                    verifyCleanupReplayRequiresUnsharedPath(connection, reservation, batch);
                    DatasetMediaCleanupAssertions.verifyCleanupReplayRequiresNoMediaHold(connection, reservation, batch);
                } finally {
                    connection.rollback(competingPublication);
                }
            }
            var stripped = new SourceCleanupBatch(batch.executionId(), batch.fingerprint(), batch.cleanupId(),
                    batch.datasetUri(), List.of(missing.get(1)), batch.sha256());
            assertThatThrownBy(() -> JdbcSourceObjectCleanup.complete(connection, reservation, stripped))
                    .hasMessageContaining("original winner receipt");
            save = connection.setSavepoint();
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE managed_source_object_pages SET exact_revision_sha256=decode(repeat('ef',32),'hex')");
            }
            assertThatThrownBy(() -> JdbcSourceObjectCleanup.reserve(connection, reservation, true))
                    .hasMessageContaining("original winner byte proof");
            connection.rollback(save);
            var proof = syntheticProof(batch, ExactObjectReclaimObservation.AFTER_DELETE_REQUEST, ExactObjectAbsenceReason.NO_SUCH_VERSION);
            if (historical) {
                // Actual V185 schema allowed the old echo-only completion.
                JdbcSourceObjectCleanup.markDeleted(connection, reservation, batch);
            } else {
                verifyAbsenceProof(connection, reservation, batch, proof);
            }
            assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true)).isEmpty();
            assertThat(holdReason(connection, sidecar)).isEmpty();
            assertThat(holdReason(connection, unknownSidecar)).contains("MISSING_STORAGE_GENERATION");
            try (var statement = connection.createStatement(); var result = statement.executeQuery(
                    "SELECT purpose,deleted_at IS NOT NULL FROM managed_source_objects ORDER BY relative_path")) {
                assertThat(result.next()).isTrue();
                assertThat(result.getBoolean(2)).isFalse();
                assertThat(result.next()).isTrue();
                assertThat(result.getString(1)).isEqualTo("WINNER_SIDECAR");
                assertThat(result.getBoolean(2)).isTrue();
                assertThat(result.next()).isTrue();
                assertThat(result.getBoolean(2)).isFalse();
                assertThat(result.next()).isTrue();
                assertThat(result.getBoolean(2)).isFalse();
                assertThat(result.next()).isFalse();
            }
            connection.commit();
            return new CompletedCleanup(reservation, batch, proof);
        }
    }

    private record CompletedCleanup(SourcePublicationReservation reservation, SourceCleanupBatch batch,
            SourceCleanupAbsenceProof proof) {}

    private static SourceCleanupAbsenceProof syntheticProof(SourceCleanupBatch batch, ExactObjectReclaimObservation observation,
            ExactObjectAbsenceReason reason) {
        // DB-only fixture, no claim of an actual provider observation or business deletion.
        return SourceCleanupAbsenceProof.of(batch, java.util.stream.IntStream.range(0, batch.objects().size())
                .mapToObj(index -> new ExactObjectReclaimEvidence(batch.exactRevisions().get(index),
                        batch.objects().get(index).winnerChecksumSha256(), observation, reason)).toList());
    }

    private static void verifyCleanupReplayRequiresUnsharedPath(Connection connection,
            SourcePublicationReservation reservation, SourceCleanupBatch batch) throws Exception {
        String siblingFingerprint = "b".repeat(64);
        // The registrar already excludes another owner of the same logical table. An independent
        // table incarnation may still reference the same literal warehouse path.
        var siblingBase = new SourceTableState(reservation.base().key(), "recreated-table-id", ROOT,
                1, 1, 0, 0, SHA, new byte[]{1});
        var sibling = new SourcePublicationReservation(siblingBase, "sibling", siblingFingerprint,
                "_pangrova/prepared/" + siblingFingerprint + ".manifest", Optional.empty(), SCOPE,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        insertReservation(connection, sibling);
        // Model a sibling that reached durable preparation under the earlier unguarded
        // registrar, before all writers were upgraded. The replay check still protects it.
        try (var seed = connection.prepareStatement("""
                INSERT INTO managed_source_objects(fingerprint,relative_path,size_bytes,purpose,s3_version_id,
                    exact_revision_provider,exact_revision_scope_sha256,exact_revision_key,exact_revision_version,
                    winner_write_sha256)
                SELECT ?,relative_path,size_bytes,purpose,s3_version_id,exact_revision_provider,
                    exact_revision_scope_sha256,exact_revision_key,exact_revision_version,winner_write_sha256
                FROM managed_source_objects WHERE fingerprint=? AND cleanup_id=?
                """)) {
            seed.setString(1, siblingFingerprint);
            seed.setString(2, reservation.fingerprint());
            seed.setString(3, batch.cleanupId());
            assertThat(seed.executeUpdate()).isOne();
        }
        assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true)).isEmpty();

        try (var abort = connection.prepareStatement(
                "UPDATE managed_source_publications SET state='ABORTED' WHERE fingerprint=?")) {
            abort.setString(1, siblingFingerprint);
            assertThat(abort.executeUpdate()).isOne();
        }
        assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true).orElseThrow().cleanupId())
                .isEqualTo(batch.cleanupId());
    }

    @Test
    void cleanupWinningFenceRejectsTheSameAndUnknownVersionButNotAnExactReplacement() throws Exception {
        exerciseCleanupRegistrationFence(MigratedPostgres.create(), true, true);
    }

    @Test
    void cleanupRollbackReleasesItsRegistrationFence() throws Exception {
        exerciseCleanupRegistrationFence(MigratedPostgres.create(), true, false);
    }

    @Test
    void registrationWinningFenceBlocksCleanupUntilTheOwnerRetires() throws Exception {
        exerciseCleanupRegistrationFence(MigratedPostgres.create(), false, true);
    }

    @Test
    void registrationRollbackDoesNotLeaveAnInventedCleanupHold() throws Exception {
        exerciseCleanupRegistrationFence(MigratedPostgres.create(), false, false);
    }

    static void exerciseCleanupRegistrationFence(DataSource source, boolean cleanupFirst, boolean commitFirst)
            throws Exception {
        var fixture = seedCleanupRegistrationCompetition(source);
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var first = source.getConnection(); var second = source.getConnection()) {
            first.setAutoCommit(false);
            second.setAutoCommit(false);
            int contender = second.unwrap(org.postgresql.PGConnection.class).getBackendPID();
            java.util.concurrent.Future<?> outcome;
            if (cleanupFirst) {
                var claim = JdbcSourceObjectCleanup.reserve(first, fixture.retiring(), true).orElseThrow();
                outcome = executor.submit(() -> {
                    if (commitFirst) {
                        assertRegistrationHeld(second, fixture.incoming(), "shared-version");
                    } else {
                        registerCompetingSidecar(second, fixture.incoming(), "shared-version");
                    }
                    return null;
                });
                completeAfterContenderWaits(first, contender, commitFirst);
                outcome.get(5, java.util.concurrent.TimeUnit.SECONDS);
                if (commitFirst) {
                    assertRegistrationHeld(second, fixture.incoming(), "");
                    assertRegistrationHeld(second, fixture.incoming(), "untyped-version", false);
                    registerCompetingSidecar(second, fixture.incoming(), "separate-version");
                    JdbcSourceObjectCleanup.complete(first, fixture.retiring(), claim, Optional.of(syntheticProof(
                            claim, ExactObjectReclaimObservation.AFTER_DELETE_REQUEST,
                            ExactObjectAbsenceReason.NO_SUCH_VERSION)));
                    first.commit();
                    second.rollback();
                    assertRegistrationHeld(second, fixture.incoming(), "shared-version");
                }
            } else {
                registerCompetingSidecar(first, fixture.incoming(), "shared-version");
                outcome = executor.submit(() -> {
                    var claim = JdbcSourceObjectCleanup.reserve(second, fixture.retiring(), true);
                    assertThat(claim.isPresent()).isEqualTo(!commitFirst);
                    return null;
                });
                completeAfterContenderWaits(first, contender, commitFirst);
                outcome.get(5, java.util.concurrent.TimeUnit.SECONDS);
                if (commitFirst) {
                    try (var abort = first.prepareStatement(
                            "UPDATE managed_source_publications SET state='ABORTED' WHERE fingerprint=?")) {
                        abort.setString(1, fixture.incoming().fingerprint());
                        assertThat(abort.executeUpdate()).isOne();
                    }
                    first.commit();
                    assertThat(JdbcSourceObjectCleanup.reserve(second, fixture.retiring(), true)).isPresent();
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void cleanupRejectsAnUnversionedParentRootAliasButDoesNotBlockDisjointSiblingRoots() throws Exception {
        exerciseOverlappingSourceRegistrationFence(MigratedPostgres.create(), true);
    }

    @Test
    void parentRootAliasRegistrationPreventsTypedCleanupOfTheSameProviderKey() throws Exception {
        exerciseOverlappingSourceRegistrationFence(MigratedPostgres.create(), false);
    }

    static void exerciseOverlappingSourceRegistrationFence(DataSource source, boolean cleanupFirst)
            throws Exception {
        var fixture = seedCleanupRegistrationCompetition(source, "s3://bucket/warehouse/");
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var first = source.getConnection(); var second = source.getConnection()) {
            first.setAutoCommit(false);
            second.setAutoCommit(false);
            int contender = second.unwrap(org.postgresql.PGConnection.class).getBackendPID();
            java.util.concurrent.Future<?> outcome;
            if (cleanupFirst) {
                assertThat(JdbcSourceObjectCleanup.reserve(first, fixture.retiring(), true)).isPresent();
                verifyDisjointSourceRootDoesNotWait(source, fixture.incoming());
                outcome = executor.submit(() -> {
                    assertThatThrownBy(() -> registerOverlappingSource(second, fixture.incoming()))
                            .hasMessageContaining("Source object version is held by exact cleanup");
                    return null;
                });
            } else {
                registerOverlappingSource(first, fixture.incoming());
                outcome = executor.submit(() -> {
                    assertThat(JdbcSourceObjectCleanup.reserve(second, fixture.retiring(), true)).isEmpty();
                    return null;
                });
            }
            completeAfterContenderWaits(first, contender, true);
            outcome.get(5, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private static void verifyDisjointSourceRootDoesNotWait(DataSource source, SourcePublicationReservation incoming)
            throws SQLException {
        var table = incoming.base();
        var sibling = new SourceTableState(table.key(), table.tableId(), "s3://bucket/warehouse/peer.lance",
                1, 1, 0, 0, SHA, new byte[]{1});
        var reservation = competingReservation(sibling, incoming.executionId(), incoming.fingerprint(),
                incoming.exactRevisionScopeSha256());
        try (var unrelated = source.getConnection()) {
            unrelated.setAutoCommit(false);
            try (var timeout = unrelated.createStatement()) {
                timeout.execute("SET LOCAL lock_timeout='500ms'");
            }
            JdbcSourceCleanupRegistrationFence.lock(unrelated, reservation);
            unrelated.rollback();
        }
    }

    private static void registerOverlappingSource(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        var deployment = new SourceCatalogDeployment("source-scope", "source-instance", 1);
        var objects = List.of(new SourceObjectPage.ObjectReference(reservation.manifestRelativePath(), 7,
                        SourceObjectPurpose.SOURCE),
                new SourceObjectPage.ObjectReference("table.lance/_pangrova/staged/transaction-"
                        + "c".repeat(64) + ".pb", 11, SourceObjectPurpose.SOURCE));
        byte[] digest = SourceObjectPage.digest(objects);
        var base = reservation.base();
        var candidate = new AcceptedSourceSnapshot(deployment, "tenant", base.tableId(), 1, base.datasetUri(), 1,
                reservation.manifestRelativePath(), SHA, SHA, 7, "V2", reservation.fingerprint(), 1,
                reservation.exactRevisionScopeSha256());
        var header = new PreparedSourcePublication(candidate, 2, objects.size(), digest, "");
        JdbcSourceObjectRegistrar.register(connection, deployment, reservation, header,
                new SourceObjectPage(0, "", objects, digest, true));
    }

    private record CleanupCompetition(SourcePublicationReservation retiring, SourcePublicationReservation incoming) {}

    private static CleanupCompetition seedCleanupRegistrationCompetition(DataSource source) throws Exception {
        return seedCleanupRegistrationCompetition(source, ROOT);
    }

    private static CleanupCompetition seedCleanupRegistrationCompetition(DataSource source, String incomingUri)
            throws Exception {
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
        var base = new SourceTableState(key, "table-id", ROOT, 1, 1, 0, 0, SHA, new byte[]{1});
        var alias = new SourceTableState(key, "recreated-table-id", incomingUri, 1, 1, 0, 0, SHA, new byte[]{1});
        var retiring = competingReservation(base, "retiring", FINGERPRINT, SCOPE);
        // A different route profile digest cannot bypass a fence for the same literal URI.
        var incoming = competingReservation(alias, "incoming", "b".repeat(64), "e".repeat(64));
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            provision(connection);
            insertReservation(connection, retiring);
            insertReservation(connection, incoming);
            registerCompetingSidecar(connection, retiring, "shared-version");
            try (var publish = connection.prepareStatement(
                    "UPDATE managed_source_publications SET state='ACCEPTED',payload=decode('01','hex')"
                            + " WHERE fingerprint=?")) {
                publish.setString(1, retiring.fingerprint());
                assertThat(publish.executeUpdate()).isOne();
            }
            connection.commit();
        }
        return new CleanupCompetition(retiring, incoming);
    }

    private static SourcePublicationReservation competingReservation(SourceTableState base, String execution,
            String fingerprint, String scope) {
        return new SourcePublicationReservation(base, execution, fingerprint,
                "_pangrova/prepared/" + fingerprint + ".manifest", Optional.empty(), scope,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    private static void registerCompetingSidecar(Connection connection, SourcePublicationReservation reservation,
            String version) throws SQLException {
        registerCompetingSidecar(connection, reservation, version, true);
    }

    private static void registerCompetingSidecar(Connection connection, SourcePublicationReservation reservation,
            String version, boolean typed) throws SQLException {
        var deployment = new SourceCatalogDeployment("source-scope", "source-instance", 1);
        String checksum = "c".repeat(64);
        var objects = List.of(new SourceObjectPage.ObjectReference(reservation.manifestRelativePath(), 7,
                        SourceObjectPurpose.SOURCE),
                new SourceObjectPage.ObjectReference("_pangrova/staged/transaction-" + checksum + ".pb", 11,
                        SourceObjectPurpose.WINNER_SIDECAR, version, version.isEmpty() || !typed ? "" : checksum));
        byte[] digest = SourceObjectPage.digest(objects);
        var candidate = new AcceptedSourceSnapshot(deployment, "tenant", reservation.base().tableId(), 1, ROOT, 1,
                reservation.manifestRelativePath(), SHA, SHA, 7, "V2", reservation.fingerprint(), 1,
                reservation.exactRevisionScopeSha256());
        var header = new PreparedSourcePublication(candidate, 2, objects.size(), digest, "");
        JdbcSourceObjectRegistrar.register(connection, deployment, reservation, header,
                new SourceObjectPage(0, "", objects, digest, true));
    }

    private static void assertRegistrationHeld(Connection connection, SourcePublicationReservation reservation,
            String version) throws SQLException {
        assertRegistrationHeld(connection, reservation, version, true);
    }

    private static void assertRegistrationHeld(Connection connection, SourcePublicationReservation reservation,
            String version, boolean typed) throws SQLException {
        var pending = connection.setSavepoint();
        try {
            assertThatThrownBy(() -> registerCompetingSidecar(connection, reservation, version, typed))
                    .hasMessageContaining("Source object version is held by exact cleanup");
        } finally {
            connection.rollback(pending);
        }
    }

    private static void completeAfterContenderWaits(Connection first, int contender, boolean commit)
            throws SQLException {
        try (var probe = first.prepareStatement("SELECT cardinality(pg_blocking_pids(?))>0")) {
            probe.setInt(1, contender);
            org.awaitility.Awaitility.await("registration and cleanup wait on the same location fence")
                    .pollInSameThread().atMost(java.time.Duration.ofSeconds(5))
                    .until(() -> {
                        try (var observed = probe.executeQuery()) {
                            return observed.next() && observed.getBoolean(1);
                        }
                    });
        } finally {
            if (commit) first.commit();
            else first.rollback();
        }
    }

    private static void verifyAbsenceProof(Connection connection, SourcePublicationReservation reservation,
            SourceCleanupBatch batch, SourceCleanupAbsenceProof proof) throws Exception {
        assertThatThrownBy(() -> JdbcSourceObjectCleanup.complete(connection, reservation, batch))
                .hasMessageContaining("joined provider absence");
        var first = batch.exactRevisions().get(0);
        var wrong = new ExactObjectRevision(first.provider(), first.scopeSha256(), first.objectKey(),
                "different-version", first.sizeBytes());
        var substitute = new SourceCleanupAbsenceProof(batch.exactReceiptSha256(), List.of(
                new ExactObjectReclaimEvidence(wrong, proof.observations().get(0).checksumSha256(),
                        ExactObjectReclaimObservation.AFTER_DELETE_REQUEST, ExactObjectAbsenceReason.NO_SUCH_VERSION)));
        assertThatThrownBy(() -> JdbcSourceObjectCleanup.complete(connection, reservation, batch,
                Optional.of(substitute))).hasMessageContaining("substitutes a retired revision");
        var save = connection.setSavepoint();
        assertThatThrownBy(() -> {
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE managed_source_objects SET deleted_at=clock_timestamp() "
                        + "WHERE cleanup_id IS NOT NULL");
            }
        }).hasMessageContaining("complete provider absence proof");
        connection.rollback(save);
        JdbcSourceObjectCleanup.complete(connection, reservation, batch, Optional.of(proof));
        var retry = syntheticProof(batch, ExactObjectReclaimObservation.ALREADY_ABSENT, ExactObjectAbsenceReason.NO_SUCH_KEY);
        JdbcSourceObjectCleanup.complete(connection, reservation, batch, Optional.of(retry));
        try (var statement = connection.createStatement(); var result = statement.executeQuery(
                "SELECT p.absence_sha256,m.observation,m.absence_reason,m.version_id "
                        + "FROM managed_source_complete_absence_proofs p "
                        + "JOIN managed_source_cleanup_absence_members m USING(cleanup_id)")) {
            assertThat(result.next()).isTrue();
            assertThat(result.getString(1)).isEqualTo(proof.sha256());
            assertThat(result.getString(2)).isEqualTo("AFTER_DELETE_REQUEST");
            assertThat(result.getString(3)).isEqualTo("NO_SUCH_VERSION");
            assertThat(result.getString(4)).isEqualTo(first.versionId());
            assertThat(result.next()).isFalse();
        }
        save = connection.setSavepoint();
        assertThatThrownBy(() -> {
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE managed_source_cleanup_absence_members SET version_id='replacement'");
            }
        }).hasMessageContaining("immutable");
        connection.rollback(save);
        save = connection.setSavepoint();
        assertThatThrownBy(() -> {
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE managed_source_objects SET deleted_at=NULL WHERE cleanup_id IS NOT NULL");
            }
        }).hasMessageContaining("immutable");
        connection.rollback(save);
    }

    @Test
    void upgradeDoesNotFabricateAbsenceForPreviouslyCompletedTypedBatch() throws Exception {
        exerciseUpgradeAbsence(SharedPostgres.isolatedDataSource());
    }

    static void exerciseUpgradeAbsence(DataSource source) throws Exception {
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("185").load().migrate();
        var historical = exerciseWinnerCleanup(source, true);
        var migrate = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("186").load();
        assertThat(migrate.migrate().migrationsExecuted).isOne();
        assertThat(migrate.validateWithResult().validationSuccessful).isTrue();
        assertThat(migrate.migrate().migrationsExecuted).isZero();
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThatThrownBy(() -> JdbcSourceObjectCleanup.complete(connection, historical.reservation(),
                    historical.batch(), Optional.of(historical.proof())))
                    .hasMessageContaining("lacks qualified provider absence proof");
            var save = connection.setSavepoint();
            assertThatThrownBy(() -> {
                try (var statement = connection.createStatement()) {
                    statement.executeUpdate("UPDATE managed_source_cleanup_batches SET state='DELETING',deleted_at=NULL");
                }
            }).hasMessageContaining("immutable");
            connection.rollback(save);
            try (var statement = connection.createStatement(); var result = statement.executeQuery(
                    "SELECT (SELECT count(*) FROM managed_source_cleanup_absence_proofs),"
                            + "(SELECT count(*) FROM managed_source_cleanup_batches WHERE state='DELETED')")) {
                assertThat(result.next()).isTrue();
                assertThat(result.getLong(1)).isZero();
                assertThat(result.getLong(2)).isOne();
            }
            connection.rollback();
        }
    }

    private static Optional<String> holdReason(Connection connection, String path) throws Exception {
        try (var statement = connection.prepareStatement(
                "SELECT reason FROM managed_source_cleanup_holds WHERE relative_path=?")) {
            statement.setString(1, path);
            try (var result = statement.executeQuery()) {
                return result.next() ? Optional.of(result.getString(1)) : Optional.empty();
            }
        }
    }

    private static void provision(Connection connection) throws Exception {
        try (var statement = connection.createStatement()) {
            statement.execute("""
                    INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                    VALUES('source-scope','CONNECTOR','lance','ACTIVE',
                    '{"warehouse":"s3://bucket/warehouse","native.storage.s3.endpoint":"https://localhost:9000",
                      "native.storage.s3.region":"us-east-1","native.storage.s3.path-style-access":"true",
                      "native.storage.s3.tls-enabled":"true"}','source-instance',1)
                    """);
            statement.execute("INSERT INTO managed_source_schemas VALUES ('source-scope','source-instance','tenant','db')");
            statement.execute("""
                    INSERT INTO managed_source_heads VALUES('source-scope','source-instance','tenant','db','records',
                    'table-id','s3://bucket/warehouse/table.lance',1,1,0,0,decode(repeat('ab',32),'hex'),decode('01','hex'))
                    """);
        }
    }

    private static void insertReservation(Connection connection, SourcePublicationReservation reservation)
            throws Exception {
        try (var statement = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,intent_owner_id,
                    intent_owner_incarnation,intent_owner_token,exact_revision_scope_sha256,exact_receipt_protocol)
                VALUES(?,?,'source-scope','source-instance',1,'tenant','db','records',?,
                    ?,1,1,0,'PREPARING',?,1,decode(repeat('ab',32),'hex'),
                    'coordinator','process',1,?,?)
                """)) {
            statement.setString(1, reservation.fingerprint());
            statement.setString(2, reservation.executionId());
            statement.setString(3, reservation.base().tableId());
            statement.setString(4, reservation.base().datasetUri());
            statement.setString(5, reservation.manifestRelativePath());
            statement.setString(6, reservation.exactRevisionScopeSha256());
            statement.setObject(7, reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3
                    ? reservation.receiptProtocol() : null);
            statement.executeUpdate();
        }
    }

    private static void verifyReceipts(Connection connection) throws Exception {
        try (var statement = connection.createStatement(); var rows = statement.executeQuery("""
                SELECT relative_path,exact_revision_provider,exact_revision_scope_sha256,
                    exact_revision_key,exact_revision_version FROM managed_source_objects ORDER BY relative_path
                """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(2)).isNull();
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(2)).isEqualTo("S3");
            assertThat(rows.getString(3)).isEqualTo(SCOPE);
            assertThat(rows.getString(4)).isEqualTo("warehouse/table.lance/_pangrova/staged/winner.txn");
            assertThat(rows.getString(5)).isEqualTo("winner-version");
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(2)).isNull();
            assertThat(rows.next()).isFalse();
        }
        try (var statement = connection.createStatement(); var rows = statement.executeQuery(
                "SELECT objects_sha256,exact_objects_sha256 FROM managed_source_publications")) {
            assertThat(rows.next()).isTrue();
            assertThat(HexFormat.of().formatHex(rows.getBytes(1))).isEqualTo(LEGACY);
            assertThat(rows.getBytes(2)).hasSize(32);
            assertThat(Arrays.equals(rows.getBytes(1), rows.getBytes(2))).isFalse();
        }
    }

    private static JdbcManagedSourceCatalog authority(DataSource source, SourceCatalogDeployment deployment) {
        return new JdbcManagedSourceCatalog(source, deployment, ignored -> { throw new AssertionError(); },
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) { throw new AssertionError(); }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) { throw new AssertionError(); }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
    }
}
