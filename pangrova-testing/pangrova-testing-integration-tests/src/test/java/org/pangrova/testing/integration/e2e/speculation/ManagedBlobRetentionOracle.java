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

    static void requireProtectedHistory(IndependentLocalProcesses processes, String catalog, byte[] original)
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

    /**
     * Use logical time for the first publication only, in this scenario's disposable PostgreSQL database.
     * The archive trigger samples the clock at INSERT. No ledger row, policy, lease or trigger body is edited.
     * Restore the database clock before publishing descendants, admitting readers or invoking maintenance.
     */
    static AutoCloseable firstPublicationClock(javax.sql.DataSource db) throws java.sql.SQLException {
        try (var connection = db.getConnection(); var sql = connection.createStatement()) {
            assertThat(connection.getCatalog()).matches("spec_[0-9a-f]{32}");
            connection.setAutoCommit(false);
            sql.execute("CREATE SCHEMA blob_fixture_time");
            sql.execute("""
                    CREATE FUNCTION blob_fixture_time.clock_timestamp() RETURNS timestamptz
                    LANGUAGE sql VOLATILE AS $$ SELECT pg_catalog.clock_timestamp() - interval '14 days' $$
                    """);
            sql.execute("""
                    ALTER FUNCTION public.archive_managed_lance_blob()
                    SET search_path = blob_fixture_time, pg_catalog, public
                    """);
            connection.commit();
        }
        return () -> {
            try (var connection = db.getConnection(); var sql = connection.createStatement()) {
                connection.setAutoCommit(false);
                sql.execute("ALTER FUNCTION public.archive_managed_lance_blob() RESET search_path");
                sql.execute("DROP FUNCTION blob_fixture_time.clock_timestamp()");
                sql.execute("DROP SCHEMA blob_fixture_time");
                connection.commit();
            }
        };
    }

    private record Original(String key, String version, String role) {
        boolean exists(S3Client s3) {
            var entries = s3.listObjectVersions(r -> r.bucket(BUCKET).prefix(key));
            assertThat(entries.isTruncated()).isFalse();
            return entries.versions().stream().anyMatch(v -> v.key().equals(key) && v.versionId().equals(version));
        }
    }

    static void requireExpired(IndependentLocalProcesses processes, String catalog, S3Client s3, byte[] source)
            throws Exception {
        var members = new java.util.ArrayList<Original>();
        try (var connection = processes.metadataDataSource().getConnection(); var sql = connection.createStatement();
                var rows = sql.executeQuery("""
                        SELECT m.object_key,m.version_id,m.role,t.terminal_at<clock_timestamp()-interval '13 days'
                        FROM managed_lance_blob_stage_members m JOIN managed_lance_blob_retention t USING(fingerprint)
                        JOIN managed_source_publications p USING(fingerprint)
                        WHERE p.published_version=1 AND p.state='ACCEPTED'
                        """)) {
            while (rows.next()) {
                assertThat(rows.getBoolean(4)).isTrue();
                members.add(new Original(rows.getString(1), rows.getString(2), rows.getString(3)));
            }
        }
        assertThat(members).extracting(Original::role).contains("MANIFEST", "TRANSACTION", "SEGMENT_MANIFEST", "MEDIA", "DATA");
        var cutoff = System.currentTimeMillis() - Duration.ofDays(8).toMillis();
        try (var jdbc = processes.openJdbc(); var sql = jdbc.createStatement()) {
            var client = jdbc.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
            for (boolean dry : List.of(true, false)) {
                assertThat(client.mediaRef(catalog, "default", "records", "payload", 1, 0).orElseThrow()
                        .readAt(23, 47)).containsExactly(Arrays.copyOfRange(source, 23, 70));
                assertThat(members).allMatch(m -> m.exists(s3));
                try (var result = sql.executeQuery("CALL " + catalog
                        + ".expire_snapshots('default.records', 10, " + cutoff + ", " + dry + ")")) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getBoolean("dry_run")).isEqualTo(dry);
                    assertThat(result.getLong("eligible_objects")).isEqualTo(3);
                    assertThat(result.getLong("confirmed_absent")).isEqualTo(dry ? 0 : 3);
                    assertThat(result.next()).isFalse();
                }
            }
            for (var member : members) {
                assertThat(member.exists(s3)).as("Old %s version", member.role())
                        .isEqualTo(List.of("DATA", "MEDIA").contains(member.role()));
            }
            assertThatThrownBy(() -> sql.executeQuery("CALL " + catalog
                    + ".read_blob('default.records', 'payload', 1, 0, 23, 47)"))
                    .isInstanceOf(java.sql.SQLException.class);
            var window = client.mediaRef(catalog, "default", "records", "payload", 11, 1).orElseThrow();
            assertThat(window.size()).isEqualTo(70001);
            assertThat(window.readAt(0, 47)).containsExactly(Arrays.copyOfRange(source, 23, 70));
            assertThat(window.readAt(65536, 4465)).containsExactly(Arrays.copyOfRange(source, 65559, 70024));
        }
        // The actual V388 provider retirement above has committed its original receipt.
        // A different Dataset owner must not acquire that removed physical version,
        // even with an unknown/aliased profile. Inherited DATA and MEDIA stay eligible.
        try (var connection = processes.metadataDataSource().getConnection()) {
            connection.setAutoCommit(false);
            for (var member : members) {
                var identity = new org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.ObjectVersion(
                        "S3", member.key(), member.version());
                var pin = new org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.VersionPin(
                        java.util.UUID.randomUUID(), 1, identity);
                if (List.of("MANIFEST", "TRANSACTION", "SEGMENT_MANIFEST").contains(member.role())) {
                    assertThatThrownBy(() -> org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence
                            .requireAvailable(connection, List.of(pin)))
                            .hasMessageContaining("Dataset media object version is held by exact cleanup");
                } else {
                    org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence
                            .requireAvailable(connection, List.of(pin));
                }
                connection.rollback();
            }
        }
        try (var connection = processes.metadataDataSource().getConnection(); var sql = connection.createStatement();
                var rows = sql.executeQuery("""
                        SELECT t.fingerprint,t.retirement_run,count(*)
                        FROM managed_lance_blob_retention t JOIN managed_lance_blob_absences a USING(fingerprint)
                        WHERE t.retired_at IS NOT NULL AND t.confirmed_at IS NOT NULL AND t.retirement_run=a.observed_run
                        GROUP BY t.fingerprint,t.retirement_run
                        """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getInt(3)).isEqualTo(3);
            org.slf4j.LoggerFactory.getLogger(ManagedBlobRetentionOracle.class)
                    .info("event=blob_expired fixtureClock=true fingerprint={} run={}", rows.getString(1), rows.getString(2));
            assertThat(rows.next()).isFalse();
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
