package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.persistence.catalog.postgresql.source.JdbcSourceRevisionReceiptIntegrationTest.completeAfterContenderWaits;
import static org.pangrova.persistence.catalog.postgresql.source.JdbcSourceRevisionReceiptIntegrationTest.seedCleanupRegistrationCompetition;

/** Real PG transaction proof of the shared media custody fence; no provider deletion. */
class JdbcLanceBlobMediaCustodyIntegrationTest {
    @Test
    void externalDatasetMediaAndBlobRetirementSerializeInBothDirections() throws Exception {
        for (boolean retirementFirst : new boolean[]{true, false}) {
            for (boolean commitFirst : new boolean[]{true, false}) {
                exercise(MigratedPostgres.create(), retirementFirst, commitFirst);
            }
        }
    }

    static void exercise(DataSource source, boolean retirementFirst, boolean commitFirst) throws Exception {
        var owner = seedCleanupRegistrationCompetition(source).retiring();
        var revision = new ExactObjectRevision(StorageType.S3, owner.exactRevisionScopeSha256(),
                "warehouse/table.lance/_pangrova/prepared/" + "a".repeat(64) + ".manifest", "blob-original", 11);
        String projection = "blob_custody_" + java.util.UUID.randomUUID().toString().replace("-", "");
        seedRetirementProjection(source, owner, revision, projection);
        try (var first = source.getConnection(); var second = source.getConnection()) {
            setup(first, projection);
            setup(second, projection);
            int contender = second.unwrap(org.postgresql.PGConnection.class).getBackendPID();
            var executor = Executors.newSingleThreadExecutor();
            try {
                java.util.concurrent.Future<?> outcome;
                if (retirementFirst) {
                    assertThat(active(first, owner, revision)).isFalse();
                    markRetired(first, owner);
                    outcome = executor.submit(() -> {
                        if (commitFirst) {
                            assertThatThrownBy(() -> DatasetMediaCleanupAssertions.addDatasetMediaOwner(
                                    second, "late", revision, null, true))
                                    .hasMessageContaining("Dataset media object version is held by exact cleanup");
                            second.rollback();
                            setup(second, projection);
                            DatasetMediaCleanupAssertions.addDatasetMediaOwner(second, "other-bucket", revision,
                                    "independent-bucket", true);
                            var other = new ExactObjectRevision(revision.provider(), revision.scopeSha256(),
                                    revision.objectKey(), "different-version", revision.sizeBytes());
                            DatasetMediaCleanupAssertions.addDatasetMediaOwner(second, "other-version", other,
                                    "bucket", true);
                            var data = new ExactObjectRevision(revision.provider(), revision.scopeSha256(),
                                    "warehouse/table.lance/data/part.lance", "data-original", 11);
                            DatasetMediaCleanupAssertions.addDatasetMediaOwner(second, "inherited-data", data,
                                    "bucket", true);
                        } else {
                            DatasetMediaCleanupAssertions.addDatasetMediaOwner(second, "rollback", revision,
                                    "bucket", true);
                        }
                        return null;
                    });
                } else {
                    DatasetMediaCleanupAssertions.addDatasetMediaOwner(first, "winner", revision, "bucket", true);
                    outcome = executor.submit(() -> {
                        assertThat(active(second, owner, revision)).isEqualTo(commitFirst);
                        if (!commitFirst) markRetired(second, owner);
                        return null;
                    });
                }
                completeAfterContenderWaits(first, contender, commitFirst);
                outcome.get(5, TimeUnit.SECONDS);
                second.rollback();
            } finally {
                executor.shutdownNow();
            }
        } finally {
            try (var c = source.getConnection(); var sql = c.createStatement()) {
                sql.execute("DROP SCHEMA " + quote(projection) + " CASCADE");
            }
        }
    }

    private static boolean active(Connection c, SourcePublicationReservation owner, ExactObjectRevision version)
            throws SQLException {
        return JdbcLanceBlobRetention.activeDatasetMedia(c, owner.base().datasetUri(), List.of(version));
    }

    private static void setup(Connection c, String projection) throws SQLException {
        c.setAutoCommit(false);
        String original = c.getSchema();
        try (var statement = c.createStatement()) {
            statement.execute("SET LOCAL search_path=" + quote(projection) + "," + quote(original));
        }
    }

    private static String quote(String name) {
        if (!name.matches("[A-Za-z0-9_]+")) throw new IllegalArgumentException("Unexpected fixture schema");
        return "\"" + name + "\"";
    }

    private static void markRetired(Connection c, SourcePublicationReservation owner) throws SQLException {
        try (var statement = c.prepareStatement("UPDATE managed_lance_blob_retention "
                + "SET retired_at=clock_timestamp() WHERE fingerprint=?")) {
            statement.setString(1, owner.fingerprint());
            assertThat(statement.executeUpdate()).isOne();
        }
    }

    private static void seedRetirementProjection(DataSource source, SourcePublicationReservation owner,
            ExactObjectRevision revision, String projection) throws SQLException {
        // The full V388 election requires independent Native readers/writers and age evidence.
        // Project its actual migrated relation shapes into a test-only schema, without changing
        // original triggers or manufacturing a qualified production retirement. The owner check,
        // immutable physical identity, PostgreSQL lock and original Dataset root tables are real.
        try (var c = source.getConnection(); var sql = c.createStatement()) {
            String original = quote(c.getSchema());
            String fixture = quote(projection);
            sql.execute("CREATE SCHEMA " + fixture);
            sql.execute("CREATE TABLE " + fixture + ".managed_lance_blob_retention AS SELECT * FROM "
                    + original + ".managed_lance_blob_retention WITH NO DATA");
            sql.execute("CREATE TABLE " + fixture + ".managed_lance_blob_stage_members AS SELECT * FROM "
                    + original + ".managed_lance_blob_stage_members WITH NO DATA");
            try (var terminal = c.prepareStatement("INSERT INTO " + fixture
                    + ".managed_lance_blob_retention(fingerprint,terminal_state) VALUES(?,'ACCEPTED')");
                    var member = c.prepareStatement("INSERT INTO " + fixture
                    + ".managed_lance_blob_stage_members(fingerprint,role,provider,object_key,version_id,state) "
                    + "VALUES(?,?,'S3',?,?,'VERIFIED')")) {
                terminal.setString(1, owner.fingerprint());
                terminal.executeUpdate();
                member.setString(1, owner.fingerprint());
                member.setString(2, "MANIFEST");
                member.setString(3, revision.objectKey());
                member.setString(4, revision.versionId());
                member.executeUpdate();
                member.setString(2, "DATA");
                member.setString(3, "warehouse/table.lance/data/part.lance");
                member.setString(4, "data-original");
                member.executeUpdate();
            }
        }
    }
}
