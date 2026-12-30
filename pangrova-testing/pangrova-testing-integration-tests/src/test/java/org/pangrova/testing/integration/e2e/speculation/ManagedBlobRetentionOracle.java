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
            ProcessMetaAuthority.RetainedBlob parent = null;
            for (int version = 1; version <= 10; version++) {
                var held = authority.meta().retainedBlob(authority.coordinator(), catalog, "default", "records", version);
                var originalVersion = held.acceptance();
                assertThat(originalVersion.currentHead()).isEqualTo(version == 10);
                if (parent != null) {
                    assertThat(held.parentFingerprint()).isEqualTo(parent.acceptance().fingerprint());
                    assertThat(held.parentPack()).isEqualTo(parent.pack().sha256());
                    assertThat(held.revision()).isGreaterThan(parent.revision());
                    assertThat(held.acceptedAt()).isAfterOrEqualTo(parent.acceptedAt());
                }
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
                    var inherited = client.mediaRef(catalog, "default", "records", "payload", version, 3).orElseThrow();
                    assertThat(inherited.manifestSha256()).isEqualTo(originalVersion.manifest().sha256());
                    assertThat(inherited.readAt(23, 47)).containsExactly(expected);
                }
                parent = held;
            }
        }
        try (var db = processes.metadataDataSource().getConnection();
                var q = db.prepareStatement("""
                        WITH RECURSIVE lineage AS (
                            SELECT p.fingerprint AS descendant,p.fingerprint,p.inherited_membership,
                                p.published_version,p.catalog_name,p.catalog_incarnation,p.tenant_id,p.table_id,p.generation
                            FROM managed_source_publications p
                            WHERE p.state='ACCEPTED' AND p.exact_receipt_protocol=3 AND p.published_version<=10
                            UNION ALL
                            SELECT child.descendant,p.fingerprint,p.inherited_membership,p.published_version,
                                p.catalog_name,p.catalog_incarnation,p.tenant_id,p.table_id,p.generation
                            FROM lineage child JOIN managed_source_publications p ON p.fingerprint=child.inherited_membership
                                AND p.published_version=child.published_version-1 AND p.catalog_name=child.catalog_name
                                AND p.catalog_incarnation=child.catalog_incarnation AND p.tenant_id=child.tenant_id
                                AND p.table_id=child.table_id AND p.generation=child.generation
                            WHERE p.state='ACCEPTED' AND p.exact_receipt_protocol=3
                        )
                        SELECT count(*),count(t.retired_at),count(t.confirmed_at),
                            count(*) FILTER (WHERE p.published_version>1 AND (
                                EXISTS (SELECT 1 FROM managed_source_exact_closure_members m
                                    JOIN managed_source_publications original ON original.fingerprint=m.receipt_fingerprint
                                    WHERE m.fingerprint=p.fingerprint AND original.published_version=4
                                        AND starts_with(m.relative_path,'_blobs/'))
                                OR EXISTS (SELECT 1 FROM lineage typed
                                    JOIN managed_lance_blob_stage_members m USING(fingerprint)
                                    WHERE typed.descendant=p.fingerprint AND typed.published_version=4
                                        AND m.role='MEDIA' AND m.state='VERIFIED')))
                        FROM managed_lance_blob_retention t JOIN managed_source_publications p USING(fingerprint)
                        WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name='records'
                            AND p.state='ACCEPTED' AND t.terminal_state='ACCEPTED'
                        """)) {
            q.setString(1, catalog);
            try (var rows = q.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isEqualTo(10);
                assertThat(rows.getInt(2)).isZero();
                assertThat(rows.getInt(3)).isZero();
                assertThat(rows.getInt(4)).isEqualTo(7);
            }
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
