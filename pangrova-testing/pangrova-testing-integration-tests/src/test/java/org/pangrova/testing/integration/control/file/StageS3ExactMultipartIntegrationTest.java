package org.pangrova.testing.integration.control.file;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.object.ObjectStoreS3ClientPolicy;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessor;
import org.pangrova.filesystem.s3.object.S3SdkClients;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.services.s3.S3Client;

import javax.sql.DataSource;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual installed S3 SDK + database original Stage reservation/part recovery, not public or Native qualification. */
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
    void actualS3OriginalPartCustodySurvivesCanonicalPredecessorDrainAndCompletesOnlyUntouchedTail() throws Exception {
        var db = MigratedPostgres.create();
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", OWNER)) {
            var incoming = location(fixture, "source-profile", "incoming");
            var destination = location(fixture, "managed", "managed");
            var draft = originalSource(fixture, incoming);
            var issued = StageOriginalLateReceiptIntegrationTest.openIssuedOriginal(db, destination,
                    incoming.profile().name(), draft.source(), draft.object(), 120_000);
            var first = issued.attempt();
            var firstBudget = new Budget(FIRST);
            try (var client = client(fixture, destination)) {
                assertThatThrownBy(() -> publish(first, client, destination, draft, firstBudget))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("fixture transfer stopped");
            }
            assertThat(firstBudget.written).isEqualTo(FIRST);
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_uploads")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isZero();
            assertThat(count(db, "stage_import_exact_publication_acks")).isZero();

            byte[] drain = CanonicalTaskAdmissionSeals.closedWithoutOwner(issued.seal()).toByteArray();
            first.store().closePredecessor(first.manifest().importId(), first.manifest().sha256(),
                    first.request().attempt(), drain, USER, first.owner());
            var successor = StageOriginalLateReceiptIntegrationTest.issueExistingSource(db, first.store(),
                    first.jobs(), first.manifest(), first.owner(), draft.source(), draft.object(), 120_000).attempt();
            var resumed = new Budget(Long.MAX_VALUE);
            StageExactPublication.Selection selected;
            try (var client = client(fixture, destination)) {
                selected = publish(successor, client, destination, draft, resumed);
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
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_custody")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_part_intents")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isOne();
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "stage_import_exact_publication_verifications")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
            // No Worker joined result or child publication is inferred by proving the V201 selected receipt.
            assertThat(count(db, "stage_import_exact_joined_selections")).isZero();
            assertThat(count(db, "stage_import_write_bindings")).isZero();
        }
    }

    private static StageExactPublication.Selection publish(StageOriginalLateReceiptIntegrationTest.Attempt attempt,
            S3Client client, ObjectLocation destination, Draft draft, Budget budget) throws IOException {
        var accessor = S3ObjectStoreAccessor.forScopedClient(client, destination.profile());
        return StageExactMultipartPublication.publish(attempt.store().exactMultipartPublication(attempt.request(),
                USER, attempt.owner()), accessor, destination, attempt.receipt(), draft.path(), budget);
    }

    private Draft originalSource(S3VersionedMultipartFixture fixture, ObjectLocation source) throws IOException {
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
        try (var client = client(fixture, source); var input = Files.newInputStream(bytes)) {
            var accessor = S3ObjectStoreAccessor.forScopedClient(client, source.profile());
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

    private static S3Client client(S3VersionedMultipartFixture fixture, ObjectLocation location) {
        var profile = location.profile();
        var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture"));
        var builder = S3SdkClients.syncBuilder(profile.region(), URI.create(profile.endpoint()), true, credentials);
        ObjectStoreS3ClientPolicy.configure(builder);
        builder.httpClientBuilder(Apache5HttpClient.builder().tlsTrustManagersProvider(fixture::trustManagers));
        return S3SdkClients.openSync(builder, profile);
    }

    private static long count(DataSource db, String relation) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT count(*) FROM " + relation)) {
            rows.next();
            return rows.getLong(1);
        }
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
