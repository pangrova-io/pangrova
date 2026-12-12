package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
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
            String sourceSchema = c.getSchema();
            sql.execute("CREATE SCHEMA " + schema);
            sql.execute("CREATE TABLE " + schema + ".paimon_catalog_members "
                    + "(LIKE " + sourceSchema + ".paimon_catalog_members INCLUDING DEFAULTS INCLUDING INDEXES)");
            sql.execute("CREATE TABLE " + schema + ".paimon_catalog_membership_seals "
                    + "(LIKE " + sourceSchema + ".paimon_catalog_membership_seals INCLUDING DEFAULTS INCLUDING INDEXES)");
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
            verifySelectedBatches(db, schema, proposal, members);
        } finally {
            // Remove only the two test-owned relations and their empty test schema.
            try (var c = db.getConnection(); var sql = c.createStatement()) {
                sql.execute("DROP TABLE " + schema + ".paimon_catalog_members");
                sql.execute("DROP TABLE " + schema + ".paimon_catalog_membership_seals");
                sql.execute("DROP SCHEMA " + schema);
            }
        }
    }

    /** Three genuine PostgreSQL sparse membership cohorts over a sealed 513-object metadata inventory. */
    private static void verifySelectedBatches(DataSource db, String schema, PaimonCatalogProposal proposal,
            List<CatalogObjectMembership.Receipt> members) throws SQLException {
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "instance", 1),
                "tenant", proposal.tableUuid(), proposal.branch(), "raw", "table", proposal.scope(), 1,
                "c".repeat(64));
        var publication = new PaimonRetainedPublication(root, UUID.randomUUID(), proposal.parentSnapshot() + 1,
                proposal.fingerprint(), proposal.requestDigest(), proposal.membershipDigest(), members.size());
        // Alternating ordinals prove the exact sparse query rather than a contiguous limit approximation.
        int batches = 0;
        var seen = new java.util.HashSet<Long>();
        for (int parity = 0; parity < 2; parity++) {
            var ordinals = new java.util.ArrayList<Long>();
            for (long ordinal = parity; ordinal < members.size(); ordinal += 2) ordinals.add(ordinal);
            for (int start = 0; start < ordinals.size(); start += PaimonRetainedFileRead.MAX_BATCH) {
                var batch = java.util.Set.copyOf(ordinals.subList(start,
                        Math.min(start + PaimonRetainedFileRead.MAX_BATCH, ordinals.size())));
                try (var c = scoped(db, schema)) {
                    var restored = JdbcPaimonAcceptedRequests.selectedMembers(c, publication, batch);
                    assertThat(restored.keySet()).isEqualTo(batch);
                    restored.forEach((ordinal, receipt) -> {
                        assertThat(receipt).isEqualTo(members.get(Math.toIntExact(ordinal)));
                        assertThat(seen.add(ordinal)).isTrue();
                    });
                    c.commit();
                }
                batches++;
            }
        }
        assertThat(batches).isEqualTo(3);
        assertThat(seen).hasSize(513);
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
