package org.pangrova.testing.integration.control.file;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.metadata.file.StageExactOssFixture.ResponseKind;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.file.ReadOnlyObjectStoreAccessor;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.worker.copy.CopyPreparation;
import org.pangrova.worker.copy.StageExactSourcePublisher;

import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Worker source spool, issued PostgreSQL authority and official OSS TLS; no public route or child claim. */
class StageWorkerExactPublicationIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);

    @TempDir Path directory;

    @Test
    void actualWorkerSingleUsesOriginalSourceVersionAndExactPublication() throws Exception {
        verifyPublication(MigratedPostgres.create(), new byte[]{11, 22, 33}, false);
    }

    @Test
    void actualWorkerEmptySourceRequiresHistoricalStatAndOriginalZeroLengthAck() throws Exception {
        verifyPublication(MigratedPostgres.create(), new byte[0], false);
    }

    @Test
    void actualWorkerMultipartStreamsSameScopeAndBudgetToOriginalCompleteReceipt() throws Exception {
        var bytes = new byte[8 * 1024 * 1024 + 137];
        Arrays.fill(bytes, 0, 8 * 1024 * 1024, (byte) 19);
        Arrays.fill(bytes, 8 * 1024 * 1024, bytes.length, (byte) 29);
        verifyPublication(MigratedPostgres.create(), bytes, true);
    }

    @Test
    void actualWorkerMultipartCrossesManagedReadWindowWithExactPhysicalVersion() throws Exception {
        verifyMultipartAcrossManagedReadWindow(MigratedPostgres.create());
    }

    void verifyMultipartAcrossManagedReadWindow(DataSource db) throws Exception {
        int managedWindow = 64 * 1024 * 1024;
        byte[] content = new byte[managedWindow + 137];
        // Unequal markers on each side rule out aliasing the final window to the first.
        content[0] = 11;
        content[managedWindow - 1] = 22;
        content[managedWindow] = 33;
        content[content.length - 1] = 44;
        verifyPublication(db, content, true);
    }

    private void verifyPublication(DataSource db, byte[] bytes, boolean multipart) throws Exception {
        try (var http = new StageExactOssFixture(directory);
                var uploader = http.provider(); var destinationProvider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var original = originalSource(uploader.accessor(incoming.profile()), incoming, bytes);
            var issued = StageOriginalLateReceiptIntegrationTest.openIssuedOriginal(db, destination,
                    incoming.profile().name(), original.source(), original.content(), 120_000);
            var attempt = issued.attempt();
            var budget = budget(issued);
            var publisher = publisher(bytes.length);
            var scope = attempt.manifest().copyScope(attempt.request().sourceSha256());
            var accessor = destinationProvider.accessor(destination.profile());
            var single = attempt.store().exactPublication(attempt.request(), USER, attempt.owner());
            var large = attempt.store().exactMultipartPublication(attempt.request(), USER, attempt.owner());
            if (!multipart) {
                int requests = http.requestCount();
                assertThatThrownBy(() -> publisher.publish(new StageExactSourcePublisher.Source(
                        () -> { throw new AssertionError("Unqualified destination acquired the source"); },
                        incoming, scope, null, attempt.receipt().mimeType()), new StageExactSourcePublisher.Destination(
                            () -> ReadOnlyObjectStoreAccessor.of(accessor), destination, single, large), budget))
                        .isInstanceOf(AccessDeniedException.class);
                assertThatThrownBy(() -> publisher.publish(new StageExactSourcePublisher.Source(
                        () -> { throw new AssertionError("Unadmitted MIME acquired the source"); },
                        incoming, scope, null, "image/png"), new StageExactSourcePublisher.Destination(
                            () -> accessor, destination, single, large), budget)).isInstanceOf(AccessDeniedException.class);
                assertThat(http.requestCount()).isEqualTo(requests);
                assertThat(count(db, "stage_import_exact_publication_reservations")).isZero();
            }
            var sourceOwner = http.provider();
            budget.ownSourceClient(sourceOwner);
            StageExactPublication.Selection selected;
            try {
                selected = publisher.publish(new StageExactSourcePublisher.Source(
                        () -> sourceOwner.accessor(incoming.profile()), incoming, scope, null,
                        attempt.receipt().mimeType()), new StageExactSourcePublisher.Destination(
                            () -> accessor, destination, single, large), budget);
            } finally {
                assertThat(budget.cleanupSourceClient()).isTrue();
            }
            assertThat(selected.object()).isEqualTo(original.content());
            assertThat(selected.revision().scopeSha256()).isEqualTo(destination.revisionScopeSha256());
            assertThat(budget.usage().getObjectStoreReadBytes()).isEqualTo(2L * bytes.length);
            assertThat(budget.usage().getObjectStoreWriteBytes()).isEqualTo(bytes.length);
            assertThat(budget.usage().getSpillBytes()).isEqualTo(bytes.length);
            assertThat(budget.resourcesReleased()).isTrue();
            requireDraftsEmpty();
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "stage_import_exact_publication_verifications")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
            assertThat(count(db, "stage_import_exact_receipt_issuances")).isPositive();
            if (multipart) {
                assertThat(http.multipartInitiations()).isOne();
                assertThat(http.multipartParts()).isEqualTo(
                        StageExactMultipartPublication.Plan.of(bytes.length).partCount());
                assertThat(http.multipartCompletions()).isOne();
            }
            assertThat(http.largestSourceRangeBytes()).isEqualTo(Math.min(bytes.length, 8L * 1024 * 1024));
            long managedWindow = multipart ? 64L * 1024 * 1024 : 1024L * 1024;
            assertThat(http.largestManagedRangeBytes()).isEqualTo(Math.min(bytes.length, managedWindow));
            assertThat((long) http.managedReads())
                    .isEqualTo(bytes.length == 0 ? 1 : 2 + (bytes.length - 1) / managedWindow);
            var state = attempt.store().read(attempt.manifest().importId(), attempt.manifest().sha256(),
                    USER, attempt.owner());
            assertThat(state.prepared()).containsExactly(attempt.receipt());
            assertThat(state.verified()).isEmpty();
            assertThat(state.joinedSources()).isEmpty();
            assertThat(state.writeBinding()).isEmpty();
            assertThat(state.published()).isEmpty();
        }
    }

    @Test
    void actualWorkerLateOriginalAckRetainsEvidenceWithoutSelectingOrLeakingDraft() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory);
                var uploader = http.provider(); var destinationProvider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var original = originalSource(uploader.accessor(incoming.profile()), incoming, new byte[]{1, 2, 3});
            var issued = StageOriginalLateReceiptIntegrationTest.openIssuedOriginal(db, destination,
                    incoming.profile().name(), original.source(), original.content(), 120_000);
            var attempt = issued.attempt();
            var budget = budget(issued);
            var sourceOwner = http.provider();
            budget.ownSourceClient(sourceOwner);
            var source = new StageExactSourcePublisher.Source(() -> sourceOwner.accessor(incoming.profile()),
                    incoming, attempt.manifest().copyScope(attempt.request().sourceSha256()), null,
                    attempt.receipt().mimeType());
            var target = new StageExactSourcePublisher.Destination(
                    () -> destinationProvider.accessor(destination.profile()), destination, attempt.store().exactPublication(attempt.request(), USER, attempt.owner()),
                    attempt.store().exactMultipartPublication(attempt.request(), USER, attempt.owner()));
            var gate = http.pauseManaged(ResponseKind.PUT);
            var executor = Executors.newSingleThreadExecutor();
            try {
                var result = executor.submit(() -> publisher(3).publish(source, target, budget));
                assertThat(gate.awaitEntered(15)).isTrue();
                assertThat(new JdbcExecutionAnchorStore(db).yield(attempt.owner())).isTrue();
                gate.release();
                assertThatThrownBy(() -> result.get(15, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(ExecutionOwnerLostException.class);
                assertThat(count(db, "stage_import_exact_late_observations")).isOne();
                assertThat(count(db, "stage_import_exact_publication_acks")).isZero();
                assertThat(count(db, "stage_import_exact_publication_verifications")).isZero();
                assertThat(count(db, "managed_file_exact_publication_selection")).isZero();
                assertThat(http.managedReads()).isZero();
                assertThat(budget.usage().getObjectStoreReadBytes()).isEqualTo(3);
                assertThat(budget.usage().getObjectStoreWriteBytes()).isEqualTo(3);
            } finally {
                gate.release();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
                assertThat(budget.cleanupSourceClient()).isTrue();
            }
            assertThat(budget.resourcesReleased()).isTrue();
            requireDraftsEmpty();
        }
    }

    private StageExactSourcePublisher publisher(long maxBytes) {
        return new StageExactSourcePublisher(directory.resolve("worker-drafts"), Math.max(1, maxBytes),
                Duration.ofMinutes(2), Set.of("application/octet-stream"));
    }

    private static CopyPreparation budget(StageOriginalLateReceiptIntegrationTest.IssuedAttempt issued) {
        return new CopyPreparation(issued.grant(), issued.attempt().request().attempt().deadlineEpochMs(),
                Clock.systemUTC());
    }

    private void requireDraftsEmpty() throws Exception {
        try (var files = Files.list(directory.resolve("worker-drafts"))) {
            assertThat(files.toList()).isEmpty();
        }
    }

    private static Original originalSource(ObjectStoreAccessor accessor, ObjectLocation incoming, byte[] bytes)
            throws Exception {
        // A genuine original physical version, then ordinary replacement; only the Worker
        // component streams the historical source into its owned draft.
        String name = "media/source-file.bin";
        var original = accessor.putReservedRevision(incoming, name, new ByteArrayInputStream(bytes), bytes.length, null);
        accessor.putReservedRevision(incoming, name, new ByteArrayInputStream(new byte[bytes.length]), bytes.length, null);
        var stat = accessor.statRevision(incoming, original);
        return new Original(new StageImportManifest.Source(name, original.versionId(), stat.etag(), bytes.length),
                new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(bytes), bytes.length));
    }

    private static long count(DataSource source, String table) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT count(*) FROM " + table)) {
            if (!rows.next()) throw new AssertionError("missing count");
            return rows.getLong(1);
        }
    }

    private record Original(StageImportManifest.Source source, BlobObjectId content) {}
}
