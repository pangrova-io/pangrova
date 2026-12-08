package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Metadata-only exact receipt recovery on real PostgreSQL, without creating a serving SDK publication. */
@Tag("integration")
class JdbcPaimonCatalogMembersReceiptTest extends ContainerTestBase {
    @Test
    void reopensActualCommittedMembershipAfterReplyLossAcrossSeveralJdbcPages() throws Exception {
        verifyStoredMembership(MigratedPostgres.create());
    }

    static void verifyStoredMembership(DataSource db) throws SQLException {
        String schema = "membership_receipt_" + UUID.randomUUID().toString().replace("-", "");
        try (var c = db.getConnection(); var sql = c.createStatement()) {
            sql.execute("CREATE SCHEMA " + schema);
            sql.execute("CREATE TABLE " + schema + ".paimon_catalog_members "
                    + "(LIKE public.paimon_catalog_members INCLUDING DEFAULTS INCLUDING INDEXES)");
            sql.execute("CREATE TABLE " + schema + ".paimon_catalog_membership_seals "
                    + "(LIKE public.paimon_catalog_membership_seals INCLUDING DEFAULTS INCLUDING INDEXES)");
        }
        try {
            var scope = new CatalogObjectMembership.Scope("a".repeat(64),
                    "s3://catalog-receipt-fixture/warehouse/table");
            var members = IntStream.range(0, 513).mapToObj(index -> new CatalogObjectMembership.Receipt(
                    scope.namespaceId(), scope.tableRoot() + "/data/" + String.format(Locale.ROOT, "%04d", index),
                    "version-" + index, 100L + index,
                    Sha256Digests.sha256Hex(("content-" + index).getBytes(StandardCharsets.UTF_8)))).toList();
            var membership = CatalogObjectMembership.retained(scope, members.iterator());
            byte[] request = "metadata-only-test".getBytes(StandardCharsets.UTF_8);
            var proposal = new PaimonCatalogProposal(UUID.randomUUID(), "main", scope, UUID.randomUUID(),
                    1, "b".repeat(64), HexFormat.of().formatHex(PaimonCatalogProposal.newRequestDigest().digest(request)),
                    request, membership.digest(scope));

            var mutations = new AtomicInteger();
            var confirmed = JdbcPaimonCommitAcknowledgement.confirm(() -> {
                mutations.incrementAndGet();
                return retainWithLostReply(db, schema, proposal, members);
            }, () -> reopen(db, schema, proposal, members.size()));
            assertThat(confirmed).isEqualTo(513L);
            assertThat(mutations).hasValue(1);
            assertThat(reopen(db, schema, proposal, members.size())).contains(513L);
        } finally {
            // Remove only the two test-owned relations and their empty test schema.
            try (var c = db.getConnection(); var sql = c.createStatement()) {
                sql.execute("DROP TABLE " + schema + ".paimon_catalog_members");
                sql.execute("DROP TABLE " + schema + ".paimon_catalog_membership_seals");
                sql.execute("DROP SCHEMA " + schema);
            }
        }
    }

    private static long retainWithLostReply(DataSource db, String schema, PaimonCatalogProposal proposal,
            List<CatalogObjectMembership.Receipt> members) {
        try (var c = scoped(db, schema)) {
            JdbcPaimonCatalogMembers.retain(c, proposal, members.iterator());
            c.commit();
            throw new SQLException("Controlled post-commit retained membership acknowledgement loss");
        } catch (SQLException failure) {
            throw new IllegalStateException("Retention acknowledgement lost", failure);
        }
    }

    private static Optional<Long> reopen(DataSource db, String schema, PaimonCatalogProposal proposal, long count) {
        try (var c = scoped(db, schema)) {
            JdbcPaimonCatalogMembers.verifyStored(c, proposal, count);
            c.commit();
            return Optional.of(count);
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot confirm retained membership", failure);
        }
    }

    private static Connection scoped(DataSource db, String schema) throws SQLException {
        var c = db.getConnection();
        try {
            c.setAutoCommit(false);
            try (var sql = c.createStatement()) {
                sql.execute("SET LOCAL search_path TO " + schema + ", public");
            }
            return c;
        } catch (SQLException | RuntimeException failure) {
            try {
                c.close();
            } catch (SQLException close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }
}
