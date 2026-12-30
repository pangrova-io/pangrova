package org.pangrova.testing.integration.control.file;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StageDiscoveryFailureCode;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.protocol.storage.ExactManagedPublicationCodec;
import org.pangrova.protocol.v2.PreparedFileSource;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual installed S3 SDK + database original Stage reservation/part recovery, not public or Native qualification. */
@Isolated
class StageS3ExactMultipartIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final long FIRST = 8L * 1024 * 1024;
    private static final long TAIL = 137;
    private static final long SIZE = FIRST + TAIL;
    private static final long READ_WINDOW = 1024 * 1024;
    private static final String OWNER = "123456789012";
    private static final String KMS = "arn:aws:kms:us-east-1:123456789012:key/fixture-key";

    @TempDir Path directory;

    @Test
    void originalS3DisplacedStageVersionRetiresWithoutDeletingWinnerOrReplacement() throws Exception {
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", OWNER);
                var ignored = fixture.trustInIsolatedJvm(); var provider = provider();
                var db = new MetaExactIssuer(directory, location(fixture, "managed", "managed"))) {
            var incoming = location(fixture, "source-profile", "incoming");
            var destination = location(fixture, "managed", "managed");
            byte[] bytes = {19, 21, 36};
            Path draft = Files.write(directory.resolve("retirement-draft.bin"), bytes);
            var incomingAccessor = provider.accessor(incoming.profile());
            var managed = provider.accessor(destination.profile());
            var revision = incomingAccessor.putReservedRevision(incoming, "original.bin",
                    new ByteArrayInputStream(bytes), bytes.length, null);
            var original = new StageImportManifest.Source("original.bin", revision.versionId(),
                    incomingAccessor.statReservedRevision(incoming, revision).etag(), bytes.length);
            var content = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(bytes),
                    bytes.length);
            UUID winner = null;
            MetaExactIssuer.Attempt latest = null;
            for (int n = 0; n < 2; n++) {
                var issued = db.start(incoming.profile().name(), original, content, 120_000, true);
                var attempt = issued.attempt();
                latest = attempt;
                var selected = StageExactPublication.publish(db.producer(attempt), managed, destination, attempt.receipt(), draft,
                        new Budget(Long.MAX_VALUE));
                var source = PreparedFileSource.newBuilder().setSourceVersionId(original.immutableVersion())
                        .setTenantScope(content.tenantScope()).setContentSha256(content.checksum())
                        .setContentSize(content.size()).setMimeType(attempt.receipt().mimeType())
                        .setExactManagedPublication(ExactManagedPublicationCodec.encode(
                                selected.publicationId(), selected.revision()));
                // Synthetic terminal bytes isolate S3 provider behavior; actual journal, store and join are used.
                var result = SourcePreparationResult.newBuilder().setAttempt(issued.seal().getAttempt())
                        .setRequestSha256(issued.seal().getCanonicalRequestChecksum()).setIoJoined(true)
                        .setUsage(org.pangrova.protocol.v2.ResourceUsage.getDefaultInstance()).setSource(source).build();
                db.role.journal().joined(attempt.request(), result.toByteArray(), true, USER, attempt.owner());
                if (winner == null) winner = selected.publicationId();
                else assertThat(selected.publicationId()).isEqualTo(winner);
            }
            var owner = java.util.Objects.requireNonNull(latest);
            StageDisplacedEvidenceAssertions.verifyProviderRetirement(db, owner, managed, destination, winner);
            assertThat(fixture.calls().stream().filter(value -> value.startsWith("delete-version:")).count()).isOne();
            assertThat(fixture.observedSignedOwner()).isTrue();
        }
    }

    @Test
    void actualS3OriginalPartCustodySurvivesCanonicalPredecessorDrainAndCompletesOnlyUntouchedTail() throws Exception {
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", OWNER);
                var ignored = fixture.trustInIsolatedJvm();
                var db = new MetaExactIssuer(directory, location(fixture, "managed", "managed"))) {
            var incoming = location(fixture, "source-profile", "incoming");
            var destination = location(fixture, "managed", "managed");
            var draft = originalSource(incoming);
            var issued = db.start(incoming.profile().name(), draft.source(), draft.object(), 120_000, true);
            var first = issued.attempt();
            var firstBudget = new Budget(FIRST);
            try (var provider = provider()) {
                assertThatThrownBy(() -> publish(first, provider.accessor(destination.profile()), destination, draft, firstBudget))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("fixture transfer stopped");
            }
            assertThat(firstBudget.written).isEqualTo(FIRST);
            var partial = db.status(first);
            assertThat(partial.uploadId()).isNotBlank();
            assertThat(partial.parts()).isOne();
            assertThat(partial.frozen()).isFalse();
            assertThat(partial.completed()).isFalse();
            byte[] drain = CanonicalTaskAdmissionSeals.closedWithoutOwner(issued.seal()).toByteArray();
            db.role.journal().drained(first.manifest(), first.request().attempt(), drain, USER, first.owner());
            var successor = db.issue(first.manifest(), first.owner(), draft.source(), draft.object(), 120_000, true)
                    .attempt();
            var resumed = new Budget(Long.MAX_VALUE);
            StageExactPublication.Selection selected;
            try (var provider = provider()) {
                selected = publish(successor, provider.accessor(destination.profile()), destination, draft, resumed);
            }
            assertThat(resumed.written).isEqualTo(TAIL);
            assertThat(resumed.read).isEqualTo(SIZE);
            assertThat(selected.object()).isEqualTo(draft.object());
            assertThat(selected.revision().versionId()).isNotEqualTo(draft.source().immutableVersion());
            assertThat(selected.revision().scopeSha256()).isEqualTo(destination.revisionScopeSha256());
            assertThat(fixture.completedObjects()).isEqualTo(2);
            assertThat(fixture.calls().stream().filter("initiate"::equals).count()).isOne();
            assertThat(fixture.calls().stream().filter(call -> call.startsWith("part-")).toList())
                    .containsExactly("part-1", "part-2");
            assertThat(fixture.calls().stream().filter("complete"::equals).count()).isOne();
            assertThat(fixture.negotiated()).containsExactly("CRC32/FULL_OBJECT", "CRC32", "CRC32", "FULL_OBJECT");
            assertThat(fixture.observedSignedOwner()).isTrue();
            var completed = db.status(successor);
            assertThat(completed.original()).isEqualTo(partial.original());
            assertThat(completed.predecessors()).containsExactly(first.request().attempt().taskId());
            assertThat(completed.uploadId()).isEqualTo(partial.uploadId());
            assertThat(completed.parts()).isEqualTo(2);
            assertThat(completed.frozen()).isTrue();
            assertThat(completed.completed()).isTrue();
            assertThat(completed.selected()).isTrue();
            var state = successor.store().read(first.manifest().importId(), first.manifest().sha256(), USER,
                    successor.owner());
            assertThat(state.joinedSources()).isEmpty();
            assertThat(state.writeBinding()).isEmpty();
            assertThat(state.published()).isEmpty();
        }
    }

    @Test
    void changedDraftBytesCannotFreezeOrIssueCompletion() throws Exception {
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", OWNER);
                var ignored = fixture.trustInIsolatedJvm();
                var db = new MetaExactIssuer(directory, location(fixture, "managed", "managed"))) {
            var incoming = location(fixture, "source-profile", "incoming");
            var destination = location(fixture, "managed", "managed");
            var draft = originalSource(incoming);
            var issued = db.start(incoming.profile().name(), draft.source(), draft.object(), 120_000, true);
            try (var output = Files.newOutputStream(draft.path(), java.nio.file.StandardOpenOption.WRITE)) {
                output.write(0xff);
            }
            try (var provider = provider()) {
                var accessor = provider.accessor(destination.profile());
                assertThatThrownBy(() -> publish(issued.attempt(), accessor, destination, draft, new Budget(SIZE)))
                        .isInstanceOf(java.io.IOException.class).hasMessageContaining("differs from original content");
            }
            assertThat(fixture.calls()).doesNotContain("complete");
            assertThat(db.status(issued.attempt()).frozen()).isFalse();
            assertThat(db.status(issued.attempt()).completed()).isFalse();
        }
    }

    @Test
    void actualS3PositiveHeadWithoutImmutableMetadataRetainsOnlyDiscoveryRejection() throws Exception {
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", OWNER);
                var ignored = fixture.trustInIsolatedJvm();
                var db = new MetaExactIssuer(directory, location(fixture, "managed", "managed"))) {
            var incoming = location(fixture, "source-profile", "incoming");
            try (var provider = provider()) {
                var accessor = provider.accessor(incoming.profile());
                byte[] bytes = {1, 2, 3};
                var original = accessor.putReservedRevision(incoming, "a.png", new ByteArrayInputStream(bytes),
                        bytes.length, null);
                var exact = accessor.head(incoming, "a.png");
                assertThat(exact.immutableVersionId()).isEqualTo(original.versionId());
                fixture.omitCurrentHeadVersion(true);
                var current = StageSourceSelection.discoverCurrent(List.of("a.png", "b.png"));
                var expected = StageSourceSelection.expectedExact(List.of(
                        new StageSourceSelection.Source("a.png", original.versionId(), exact.size()),
                        new StageSourceSelection.Source("b.png", "requested-version", 1L)));
                for (var selection : List.of(current, expected)) {
                    var jobs = db.role.jobs();
                    var submission = db.submission("source-profile", selection);
                    var id = submission.importId();
                    jobs.submit(submission, USER);
                    var owner = db.acquire(submission.executionId());
                    var stat = accessor.head(incoming, "a.png");
                    assertThat(stat.path()).isEqualTo("a.png");
                    assertThat(stat.size()).isEqualTo(bytes.length);
                    assertThat(stat.immutableVersionId()).isNull();
                    assertThat(stat.providerVersion()).isEqualTo(stat.etag());
                    var rejected = jobs.rejectDiscovery(id, stat, owner);
                    assertThat(rejected.terminal()).contains(StageImportTerminal.ABORTED);
                    assertThat(rejected.failureCode()).isEqualTo("STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE");
                    assertThat(rejected.discovered()).isEmpty();
                    assertThat(rejected.manifest()).isEmpty();
                    assertThat(jobs.rejectDiscovery(id, stat, owner)).isEqualTo(rejected);
                    assertThat(rejected.childSubmissionStarted()).isFalse();
                    assertThat(db.meta.anchors().yield(owner)).isTrue();
                    var page = jobs.sources(id, "tenant", USER.principal(), 0, 2).orElseThrow();
                    assertThat(page.sources().get(0).discoveryFailureCode())
                            .isEqualTo(StageDiscoveryFailureCode.STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE);
                    assertThat(page.sources().get(0).sourceSha256()).isNull();
                    assertThat(page.sources().get(0).sizeBytes()).isNull();
                    assertThat(page.sources().get(1).discoveryFailureCode()).isNull();
                    assertThat(jobs.submit(submission, USER)).isEqualTo(rejected);
                    assertThat(jobs.runnable(StagePublicationMode.EXACT_VERSIONED, 8)).doesNotContain(id);
                }
                assertThatThrownBy(() -> accessor.head(incoming, "unavailable.png"))
                        .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
                // Historical exact metadata remains independent of the current HEAD response shape.
                assertThat(accessor.statRevision(incoming, original).immutableVersionId())
                        .isEqualTo(original.versionId());
                fixture.omitCurrentHeadVersion(false);
                assertThat(accessor.head(incoming, "a.png").immutableVersionId()).isEqualTo(original.versionId());
            }
            assertThat(fixture.observedSignedOwner()).isTrue();
        }
    }

    private static StageExactPublication.Selection publish(MetaExactIssuer.Attempt attempt,
            ObjectStoreAccessor accessor, ObjectLocation destination, Draft draft, Budget budget) throws IOException {
        return StageExactMultipartPublication.publish(attempt.authority().producer(attempt), accessor, destination, attempt.receipt(), draft.path(), budget);
    }

    private Draft originalSource(ObjectLocation source) throws IOException {
        Path bytes = Files.createTempFile(directory, "original-source-", ".data");
        byte[] buffer = new byte[64 * 1024];
        var digest = Sha256Digests.sha256();
        try (var output = Files.newOutputStream(bytes)) {
            Arrays.fill(buffer, (byte) 19);
            for (long offset = 0; offset < FIRST; offset += buffer.length) {
                output.write(buffer);
                digest.update(buffer);
            }
            Arrays.fill(buffer, 0, (int) TAIL, (byte) 29);
            output.write(buffer, 0, (int) TAIL);
            digest.update(buffer, 0, (int) TAIL);
        }
        String sha256 = HexFormat.of().formatHex(digest.digest());
        Path draft = Files.createTempFile(directory, "exact-stage-draft-", ".data");
        try (var provider = provider(); var input = Files.newInputStream(bytes)) {
            var accessor = provider.accessor(source.profile());
            String key = "original.bin";
            var original = accessor.putReservedRevision(source, key, input, SIZE, null);
            var stat = accessor.statReservedRevision(source, original);
            try (var output = Files.newOutputStream(draft)) {
                for (long offset = 0; offset < SIZE;) {
                    long length = Math.min(READ_WINDOW, SIZE - offset);
                    try (var range = accessor.openRevisionRange(source, original, offset, length)) {
                        assertThat(range.transferTo(output)).isEqualTo(length);
                    }
                    offset += length;
                }
            }
            var verified = Sha256Digests.sha256();
            try (var reopened = Files.newInputStream(draft)) {
                for (int n; (n = reopened.read(buffer)) != -1;) verified.update(buffer, 0, n);
            }
            assertThat(HexFormat.of().formatHex(verified.digest())).isEqualTo(sha256);
            var entry = new StageImportManifest.Source(key, original.versionId(), stat.etag(), SIZE);
            return new Draft(draft, entry, new BlobObjectId(Sha256Digests.sha256Hex("tenant"), sha256, SIZE));
        }
    }

    private static ObjectLocation location(S3VersionedMultipartFixture fixture, String name, String root) {
        return new ObjectLocation(new StorageProfile(name, StorageType.S3, "bucket", root,
                fixture.endpoint(), "us-east-1", Map.of(), Map.of("path-style-access", "true",
                        StorageProfile.EXPECTED_BUCKET_OWNER, OWNER, "sse-type", "aws:kms", "sse-kms-key-id", KMS)),
                root);
    }

    private static S3ObjectStoreAccessorProvider provider() {
        return new S3ObjectStoreAccessorProvider(
                StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")));
    }

    private record Draft(Path path, StageImportManifest.Source source, BlobObjectId object) {}

    private static final class Budget implements StageExactPublication.Admission {
        private final long maxWrite;
        private long written;
        private long read;

        Budget(long maxWrite) { this.maxWrite = maxWrite; }
        @Override public void checkpoint() {}
        @Override public void reserveWrite(long bytes) {
            if (bytes > maxWrite - written) throw new IllegalStateException("fixture transfer stopped");
            written += bytes;
        }
        @Override public void reserveRead(long bytes) { read += bytes; }
    }

}
