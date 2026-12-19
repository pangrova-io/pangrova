package org.pangrova.connector.lance;

import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.testing.testkit.ContainerTestBase;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual PG issuance and drain receipts, including historical cleanup batches without object generations. */
class ManagedLanceCleanupIntegrationTest extends ContainerTestBase {
    @TempDir Path directory;

    @Test
    void committedPathInventoriesRetainSidecarsAndReadableSdkHistory() throws Exception {
        var fixture = fixture();
        var first = write(fixture, "create", 0, 7, 9); var accepted = first.accept();
        assertInvocationState(fixture, accepted.getMembershipId(), "DRAINED", 1);
        first.sdk().cleanup(first.allocation().executionId());
        assertRoles(first);
        assertDeletedCount(fixture, accepted.getMembershipId(), 0);
        first.sdk().cleanup(first.allocation().executionId());
        assertDeletedCount(fixture, accepted.getMembershipId(), 0);
        var appended = write(fixture, "append", 1, 11); var second = appended.accept();
        appended.sdk().cleanup(appended.allocation().executionId());
        assertRoles(appended); assertRoles(first);
        try (var allocator = new RootAllocator()) {
            assertThat(first.sdk().read(accepted, allocator)).containsExactly(List.of(7), List.of(9));
            assertThat(appended.sdk().read(second, allocator)).containsExactly(List.of(7), List.of(9), List.of(11));
        }
        assertThat(fixture.reference(accepted.getDatasetUri(), 1)).isEqualTo(accepted);
        assertThat(fixture.reference(accepted.getDatasetUri(), 0)).isEqualTo(second);
    }

    @Test
    void abortedPathInventoryRetainsUnreferencedObjectsEvenAfterSdkJoins() throws Exception {
        var fixture = fixture(); var prepared = write(fixture, "aborted", 0, 17);
        for (var page : prepared.pages()) fixture.registerObjects(prepared.allocation().executionId(), page);
        var candidate = prepared.pages().get(0).getPublication().getCandidate();
        var receipt = fixture.abort(prepared.allocation().executionId());
        assertThat(receipt.commitFingerprint()).isEqualTo(candidate.getMembershipId());
        assertInvocationState(fixture, candidate.getMembershipId(), "DRAINED", 1);
        prepared.sdk().cleanup(prepared.allocation().executionId());
        for (var page : prepared.pages()) for (var object : page.getObjectPage().getObjectsList()) {
            assertThat(Files.size(Path.of(candidate.getDatasetUri()).resolve(object.getRelativePath()))).isEqualTo(object.getSizeBytes());
        }
        assertDeletedCount(fixture, candidate.getMembershipId(), 0);
        prepared.sdk().cleanup(prepared.allocation().executionId());
        assertDeletedCount(fixture, candidate.getMembershipId(), 0);
        assertThat(fixture.journal().getEntry(prepared.allocation().executionId()).orElseThrow().state()).isEqualTo(WriteCommitState.ABORTED);
        assertThatThrownBy(() -> fixture.reference(candidate.getDatasetUri(), 0)).hasMessageContaining("No accepted source");
        assertThatThrownBy(() -> prepared.accept()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void malformedJoinNonceOrUnjoinedSdkResponseCannotRegisterObjectsOrAuthorizeCleanup() throws Exception {
        var fixture = fixture(); var prepared = write(fixture, "unjoined", 0, 19);
        var page = prepared.pages().get(0); var execution = prepared.allocation().executionId();
        assertThatThrownBy(() -> fixture.registerObjects(execution, page.toBuilder().setSdkJoined(false).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("did not actually join");
        assertThatThrownBy(() -> fixture.registerObjects(execution, page.toBuilder().setInvocationId("0".repeat(32)).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("no matching durable issuance");
        assertInvocationState(fixture, page.getCommitFingerprint(), "ISSUED", 1);
        assertThat(fixture.cleanupRequest(execution)).isEmpty();
        for (var object : page.getObjectPage().getObjectsList()) {
            assertThat(Files.size(Path.of(page.getPublication().getCandidate().getDatasetUri()).resolve(object.getRelativePath())))
                    .isEqualTo(object.getSizeBytes());
        }
        prepared.accept(); assertInvocationState(fixture, page.getCommitFingerprint(), "DRAINED", 1);
        prepared.sdk().cleanup(execution); assertRoles(prepared);
    }

    @Test
    void lostPreparedReplyNeverManufacturesDurableDrainOrDeletion() throws Exception {
        var fixture = fixture(); var prepared = write(fixture, "unknown", 0, 23);
        var candidate = prepared.pages().get(0).getPublication().getCandidate();
        assertInvocationState(fixture, candidate.getMembershipId(), "ISSUED", 1);
        fixture.abort(prepared.allocation().executionId());
        prepared.sdk().cleanup(prepared.allocation().executionId());
        assertInvocationState(fixture, candidate.getMembershipId(), "ISSUED", 1);
        assertDeletedCount(fixture, candidate.getMembershipId(), 0);
        for (var page : prepared.pages()) for (var object : page.getObjectPage().getObjectsList()) {
            assertThat(Files.size(Path.of(candidate.getDatasetUri()).resolve(object.getRelativePath()))).isEqualTo(object.getSizeBytes());
        }
        assertThat(fixture.cleanupRequest(prepared.allocation().executionId())).isEmpty();
    }

    @Test
    void historicalDeletingBatchCannotRemoveASameLengthReplacementOrRecordDeletion() throws Exception {
        var fixture = fixture();
        var prepared = write(fixture, "old-delete", 0, 29);
        var accepted = prepared.accept();
        String execution = prepared.allocation().executionId();
        var sidecar = prepared.pages().stream().flatMap(page -> page.getObjectPage().getObjectsList().stream())
                .filter(object -> object.getPurpose() == org.pangrova.protocol.v2.SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_WINNER_SIDECAR)
                .findFirst().orElseThrow();
        var references = List.of(new SourceObjectPage.ObjectReference(
                sidecar.getRelativePath(), sidecar.getSizeBytes(), SourceObjectPurpose.WINNER_SIDECAR));
        var batch = new SourceCleanupBatch(execution, accepted.getMembershipId(), "a".repeat(32),
                accepted.getDatasetUri(), references, SourceObjectPage.digest(references));
        try (var connection = fixture.dataSource().getConnection()) {
            connection.setAutoCommit(false);
            try (var insert = connection.prepareStatement("INSERT INTO managed_source_cleanup_batches "
                    + "(cleanup_id,fingerprint,objects_sha256,object_count,state,reserved_at)"
                    + " VALUES (?,?,?,1,'DELETING',clock_timestamp())");
                 var mark = connection.prepareStatement("UPDATE managed_source_objects SET cleanup_id=? "
                    + "WHERE fingerprint=? AND relative_path=?")) {
                insert.setString(1, batch.cleanupId());
                insert.setString(2, batch.fingerprint());
                insert.setBytes(3, batch.sha256());
                assertThat(insert.executeUpdate()).isOne();
                mark.setString(1, batch.cleanupId());
                mark.setString(2, batch.fingerprint());
                mark.setString(3, sidecar.getRelativePath());
                assertThat(mark.executeUpdate()).isOne();
            }
            connection.commit();
        }
        Path path = Path.of(accepted.getDatasetUri()).resolve(sidecar.getRelativePath());
        byte[] replacement = Files.readAllBytes(path);
        replacement[0] ^= 1;
        Path swapped = Files.createTempFile(path.getParent(), "replacement", ".pb");
        Files.write(swapped, replacement);
        Files.move(swapped, path, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        assertThat(fixture.cleanupRequest(execution)).isEmpty();
        var request = fixture.legacyCleanupRequest(batch);
        assertThatThrownBy(() -> prepared.sdk().cleanupPage(request))
                .hasMessageContaining("Storage generations require the bound S3 backend");
        assertThatThrownBy(() -> fixture.authority().completeCleanup(fixture.reservation(execution), batch))
                .hasMessageContaining("storage generation");
        assertThat(Files.readAllBytes(path)).isEqualTo(replacement);
        assertDeletedCount(fixture, accepted.getMembershipId(), 0);
        try (var connection = fixture.dataSource().getConnection();
             var check = connection.prepareStatement("SELECT b.state,b.deleted_at,h.reason FROM managed_source_cleanup_batches b "
                    + "JOIN managed_source_cleanup_holds h USING(cleanup_id) WHERE b.cleanup_id=?")) {
            check.setString(1, batch.cleanupId());
            try (var result = check.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getString(1)).isEqualTo("DELETING");
                assertThat(result.getTimestamp(2)).isNull();
                assertThat(result.getString(3)).isEqualTo("MISSING_STORAGE_GENERATION");
            }
        }
        try (var allocator = new RootAllocator()) {
            assertThat(prepared.sdk().read(accepted, allocator)).containsExactly(List.of(29));
        }
    }

    @Test
    void anUnobservedEarlierSdkInvocationKeepsSidecarsHeldAfterLaterAcceptedReplay() throws Exception {
        var fixture = fixture(); var prepared = write(fixture, "held-after-accept", 0, 31);
        var retry = prepared.sdk().prepare(fixture.reserve(prepared.allocation().executionId(),
                fixture.journal().getEntry(prepared.allocation().executionId()).orElseThrow().fragments()));
        var accepted = prepared.sdk().accept(prepared.allocation(), retry);
        assertInvocationState(fixture, accepted.getMembershipId(), "ISSUED", 1);
        assertInvocationState(fixture, accepted.getMembershipId(), "DRAINED", 1);
        prepared.sdk().cleanup(prepared.allocation().executionId()); assertDeletedCount(fixture, accepted.getMembershipId(), 0);
        assertRoles(prepared);
        try (var allocator = new RootAllocator()) { assertThat(prepared.sdk().read(accepted, allocator)).containsExactly(List.of(31)); }
    }

    private LanceManagedSourceFixture fixture() { return new LanceManagedSourceFixture("cleanup-" + UUID.randomUUID(), directory); }
    private LancePgSdkTestInputs.Prepared write(LanceManagedSourceFixture fixture, String name, long base, int... values) throws Exception {
        return LancePgSdkTestInputs.write(fixture, directory, directory.resolve("table.lance").toString(), name,
                base == 0 ? LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE : LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND, base, values);
    }
    private static void assertRoles(LancePgSdkTestInputs.Prepared prepared) throws Exception {
        int sidecars = 0; int sources = 0;
        for (var page : prepared.pages()) for (var object : page.getObjectPage().getObjectsList()) {
            var path = Path.of(page.getPublication().getCandidate().getDatasetUri()).resolve(object.getRelativePath());
            if (object.getPurpose() == org.pangrova.protocol.v2.SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_WINNER_SIDECAR) {
                sidecars++; assertThat(Files.exists(path)).isTrue();
            } else {
                assertThat(object.getPurpose()).isEqualTo(org.pangrova.protocol.v2.SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_SOURCE);
                sources++; assertThat(Files.size(path)).isEqualTo(object.getSizeBytes());
            }
        }
        assertThat(sidecars).isEqualTo(1); assertThat(sources).isGreaterThanOrEqualTo(3);
    }
    private static void assertInvocationState(LanceManagedSourceFixture fixture, String fingerprint, String state, long expected) throws Exception {
        try (var connection = fixture.dataSource().getConnection(); var statement = connection.prepareStatement(
                "SELECT count(*) FROM managed_source_prepare_invocations WHERE fingerprint=? AND state=?")) {
            statement.setString(1, fingerprint); statement.setString(2, state);
            try (var result = statement.executeQuery()) { result.next(); assertThat(result.getLong(1)).isEqualTo(expected); }
        }
    }
    private static void assertDeletedCount(LanceManagedSourceFixture fixture, String fingerprint, long expected) throws Exception {
        try (var connection = fixture.dataSource().getConnection(); var statement = connection.prepareStatement(
                "SELECT count(*) FROM managed_source_objects WHERE fingerprint=? AND deleted_at IS NOT NULL")) {
            statement.setString(1, fingerprint);
            try (var result = statement.executeQuery()) { result.next(); assertThat(result.getLong(1)).isEqualTo(expected); }
        }
    }
}
