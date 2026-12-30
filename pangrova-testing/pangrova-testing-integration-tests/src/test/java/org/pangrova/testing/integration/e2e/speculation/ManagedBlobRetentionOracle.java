package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.coordinator.metadata.BlobRetentionStorageFixture;
import org.pangrova.coordinator.metadata.BlobRetentionStorageFixture.ObjectReceipt;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CancellationException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The SQL retention test uses the live ledger. The separate provider probe owns only its isolated prefix. */
final class ManagedBlobRetentionOracle {
    private static final String BUCKET = "fixture-bucket";
    private static final String PREFIX = BlobRetentionStorageFixture.PREFIX;

    private ManagedBlobRetentionOracle() {}

    static void requireProtectedHistory(IndependentLocalProcesses processes, String catalog, byte[] original, S3Client s3)
            throws Exception {
        var cutoff = System.currentTimeMillis() - Duration.ofDays(30).toMillis();
        try (var jdbc = processes.openJdbc(); var sql = jdbc.createStatement()) {
            for (boolean dry : List.of(true, false)) {
                try (var result = sql.executeQuery("CALL " + catalog
                        + ".expire_snapshots('default.records', 10, " + cutoff + ", " + dry + ")")) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getBoolean("dry_run")).isEqualTo(dry);
                    assertThat(result.getLong("eligible_objects")).isZero();
                    assertThat(result.getLong("confirmed_absent")).isZero();
                    assertThat(result.next()).isFalse();
                }
            }
            var client = jdbc.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
            var current = client.mediaRef(catalog, "default", "records", "payload", 10, 8).orElseThrow();
            var source = client.mediaRef(catalog, "default", "records", "payload", 4, 3).orElseThrow();
            var expected = Arrays.copyOfRange(original, 23, 70);
            assertThat(current.readAt(0, 47)).containsExactly(expected);
            assertThat(source.readAt(23, 47)).containsExactly(expected);
            var authority = processes.stageAuthority();
            var head=authority.meta().originalLanceHead(authority.coordinator(),catalog,"default","records");
            assertThat(head.version()).isEqualTo(10);
            var audit=authority.meta().blobVersionAudit(authority.coordinator(),"default","records",head);
            assertThat(audit.head()).isEqualTo(10);
            assertThat(audit.versions()).hasSize(10);
            assertThat(audit.versions().get(3).version()).isEqualTo(4);
            // Independently selected original Worker verified a MEDIA object at v4; .67 below
            // validates every exact parent fingerprint and immutable pack through the seven descendants.
            assertThat(audit.versions().get(3).verifiedMedia()).isPositive();
            ProcessMetaAuthority.RetainedBlob parent = null;
            int originalFourDescendants=0;
            for (int version = 1; version <= 10; version++) {
                var held = authority.meta().retainedBlob(authority.coordinator(), catalog, "default", "records", version);
                var originalVersion = held.acceptance();
                // LIVE is written by this original ACCEPT, not reconstructed from a missing retirement marker.
                assertThat(held.liveRevision()).hasValue(held.revision());
                assertThat(originalVersion.version()).isEqualTo(version);
                assertThat(originalVersion.fingerprint()).matches("[0-9a-f]{64}");
                assertThat(audit.versions().get(version-1).version()).isEqualTo(version);
                assertThat(audit.versions().get(version-1).rows()).isEqualTo(originalVersion.rows());
                assertThat(originalVersion.datasetUri()).isEqualTo(head.uri());
                assertThat(originalVersion.currentHead()).isEqualTo(version == 10);
                if (parent != null) {
                    assertThat(held.parentFingerprint()).isEqualTo(parent.acceptance().fingerprint());
                    assertThat(held.parentPack()).isEqualTo(parent.pack().sha256());
                    assertThat(held.revision()).isGreaterThan(parent.revision());
                    assertThat(held.acceptedAt()).isAfterOrEqualTo(parent.acceptedAt());
                }
                var manifest=originalVersion.manifest();
                var actual=s3.getObjectAsBytes(r->r.bucket(BUCKET).key(manifest.revision().objectKey())
                        .versionId(manifest.revision().versionId()));
                assertThat(actual.response().versionId()).isEqualTo(manifest.revision().versionId());
                assertThat((long)actual.asByteArray().length).isEqualTo(manifest.revision().sizeBytes());
                assertThat(org.pangrova.common.crypto.Sha256Digests.sha256Hex(actual.asByteArray())).isEqualTo(manifest.sha256());
                var pack = held.pack();
                var object = s3.getObjectAsBytes(r -> r.bucket(BUCKET).key(pack.revision().objectKey())
                        .versionId(pack.revision().versionId()));
                assertThat(object.response().versionId()).isEqualTo(pack.revision().versionId());
                var bytes = object.asByteArray();
                assertThat((long) bytes.length).isEqualTo(pack.revision().sizeBytes());
                assertThat(org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes)).isEqualTo(pack.sha256());
                assertThat(org.pangrova.common.crypto.Sha256Digests.sha256Hex(Arrays.copyOf(bytes, held.indexBytes())))
                        .isEqualTo(held.indexSha256());
                if (version >= 4) {
                    originalFourDescendants++;
                    var inherited = client.mediaRef(catalog, "default", "records", "payload", version, 3).orElseThrow();
                    assertThat(inherited.manifestSha256()).isEqualTo(originalVersion.manifest().sha256());
                    assertThat(inherited.readAt(23, 47)).containsExactly(expected);
                }
                parent = held;
            }
            assertThat(originalFourDescendants).isEqualTo(7);
            assertThat(parent.acceptance().fingerprint()).isEqualTo(head.blobFingerprint());
        }
    }

    static void requireExactReclaim(URI endpoint, S3Client s3) throws Exception {
        String manifest = "_pangrova/prepared/" + "ab".repeat(32) + ".manifest";
        String transaction = "_transactions/0-8313455e-33cb-45fd-9c68-1a41857a8c39.txn";
        var first = put(s3, manifest, "original");
        var second = put(s3, transaction, "transaction");
        var shadow = put(s3, manifest, "replaced");
        var media = put(s3, "_blobs/media", "inherited");
        var data = put(s3, "data/part.lance", "data");
        var ledger = new BlobRetentionStorageFixture(endpoint, List.of(first, second));
        assertThat(ledger.expire(false, () -> {}).eligible()).isZero();
        ledger.releasePin();
        assertThat(ledger.expire(true, () -> {}).eligible()).isEqualTo(2);
        requirePresent(s3, first);
        requirePresent(s3, second);
        assertThatThrownBy(() -> ledger.expire(false, () -> {
            if (!present(s3, first)) throw new CancellationException("lost original lease");
        })).isInstanceOf(CancellationException.class).hasMessage("lost original lease");
        assertThat(ledger.absence()).isEmpty();
        assertThat(present(s3, first)).isFalse();
        requirePresent(s3, second);
        requirePresent(s3, shadow);
        assertThat(ledger.expire(false, () -> {}).absent()).isEqualTo(2);
        assertThat(ledger.absence()).extracting(ExactObjectReclaimEvidence::observation)
                .containsExactly(ExactObjectReclaimObservation.ALREADY_ABSENT,
                        ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
        assertThat(present(s3, second)).isFalse();
        requirePresent(s3, shadow);
        requirePresent(s3, data);
        requirePresent(s3, media);
        assertThat(ledger.expire(false, () -> {}).eligible()).isZero();
    }

    private static ObjectReceipt put(S3Client s3, String path, String payload) {
        var version = s3.putObject(r -> r.bucket(BUCKET).key(PREFIX + path), RequestBody.fromString(payload))
                .versionId();
        assertThat(version).isNotBlank().isNotEqualTo("null");
        return new ObjectReceipt(path, version, payload);
    }

    private static boolean present(S3Client s3, ObjectReceipt object) {
        var key = PREFIX + object.path();
        var versions = s3.listObjectVersions(r -> r.bucket(BUCKET).prefix(key));
        assertThat(versions.isTruncated()).isFalse();
        return versions.versions().stream().anyMatch(v -> v.key().equals(key) && v.versionId().equals(object.version()));
    }

    private static void requirePresent(S3Client s3, ObjectReceipt receipt) {
        var result = s3.getObjectAsBytes(r -> r.bucket(BUCKET).key(PREFIX + receipt.path())
                .versionId(receipt.version()));
        assertThat(result.asUtf8String()).isEqualTo(receipt.original());
    }
}
