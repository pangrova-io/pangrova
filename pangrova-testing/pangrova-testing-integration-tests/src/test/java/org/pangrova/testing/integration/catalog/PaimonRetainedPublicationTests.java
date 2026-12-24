package org.pangrova.testing.integration.catalog;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.paimon.PaimonRetainedPublicationTag;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Root;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the successful official V178 SDK wire CAS and actual shared PG authority. */
final class PaimonRetainedPublicationTests {
    private PaimonRetainedPublicationTests() {}

    record Held(PaimonRetainedPublication version, SnapshotPinOwner owner) {}

    static Held verifyBeforeDrop(DataSource db, UUID tableUuid) throws Exception {
        var store = new JdbcPaimonRetainedPublications(db);
        var accepted = versions(db);
        var current = accepted.stream().filter(v -> v.root().tableUuid().equals(tableUuid))
                .max(java.util.Comparator.comparingLong(PaimonRetainedPublication::snapshot)).orElseThrow();
        assertThat(store.observe(current.root(), current.revision(), current.snapshot())).isEqualTo(current);
        var owner = owner("original:" + current.fingerprint());
        store.pin(current, owner);
        store.pin(current, owner);
        store.validate(current, owner);
        List<CatalogObjectMembership.Receipt> objects = new ArrayList<>();
        for (long offset = 0; offset < current.memberCount(); offset++) {
            objects.addAll(store.members(current, owner, offset, 1));
        }
        assertThat(store.members(current, owner, current.memberCount(), 1)).isEmpty();
        int last = objects.size() - 1;
        int pageSize = PaimonRetainedFileRead.MAX_BATCH;
        assertThat(store.memberWindow(current, owner, objects.get(last).uri()))
                .containsExactlyElementsOf(objects.subList(last - last % pageSize, objects.size()));
        assertThat(store.memberWindow(current, owner, current.root().scope().tableRoot() + "/no-frozen-member"))
                .isEmpty();
        assertThat(CatalogObjectMembership.retained(current.root().scope(), objects.iterator())
                .digest(current.root().scope())).isEqualTo(current.membershipSha256());
        byte[] wire = store.requestWire(current, owner);
        var sdkSnapshot = PaimonRetainedPublicationTag.requireSnapshot(current, wire);
        assertThat(sdkSnapshot.id()).isEqualTo(current.snapshot());
        assertThat(sdkSnapshot.commitUser()).isEqualTo(current.fingerprint());
        var trailing = java.util.Arrays.copyOf(wire, wire.length + 1);
        trailing[wire.length] = ' ';
        assertThatThrownBy(() -> PaimonRetainedPublicationTag.requireSnapshot(current, trailing))
                .hasMessageContaining("Noncanonical");

        assertThatThrownBy(() -> store.observe(current.root(), UUID.randomUUID(), current.snapshot()))
                .hasMessageContaining("No exact accepted");
        var wrong = new PaimonRetainedPublication(current.root(), current.revision(), current.snapshot(),
                current.fingerprint(), current.requestSha256(), "0".repeat(64), current.memberCount());
        assertThatThrownBy(() -> store.pin(wrong, owner)).hasMessageContaining("differs");
        var never = owner("never:" + tableUuid);
        store.revoke(current, never);
        assertThatThrownBy(() -> store.pin(current, never)).hasMessageContaining("terminally revoked");
        assertThatThrownBy(() -> store.members(current, never, 0, 1)).hasMessageContaining("terminally revoked");
        assertThatThrownBy(() -> store.memberWindow(current, never, objects.get(0).uri()))
                .hasMessageContaining("terminally revoked");
        var wrongTenant = new Root(current.root().deployment(), "other-tenant", current.root().tableUuid(),
                current.root().branch(), current.root().schema(), current.root().table(), current.root().scope(),
                current.root().schemaId(), current.root().schemaFingerprint());
        assertThatThrownBy(() -> store.observe(wrongTenant, current.revision(), current.snapshot()))
                .isInstanceOf(SecurityException.class);
        race(db, current, owner("race:" + tableUuid));

        for (var predecessor : accepted) {
            if (predecessor.equals(current)) continue;
            var oldOwner = owner("original:" + predecessor.fingerprint());
            if (predecessor.root().equals(current.root())) {
                // A real staged seed is an independently accepted historical version of this same exact root.
                store.pin(predecessor, oldOwner);
                store.validate(predecessor, oldOwner);
            } else {
                assertThatThrownBy(() -> store.pin(predecessor, oldOwner)).isInstanceOf(SecurityException.class);
            }
            store.revoke(predecessor, oldOwner);
            assertThatThrownBy(() -> store.pin(current, oldOwner)).hasMessageContaining("another publication");
            store.validate(current, owner);
        }
        return new Held(current, owner);
    }

    static Held verifyHistoricalAfterAdvance(DataSource db, Held original) throws Exception {
        var store = new JdbcPaimonRetainedPublications(db);
        var latest = versions(db).stream().filter(v -> v.root().equals(original.version().root())
                && v.snapshot() == original.version().snapshot() + 1).findFirst().orElseThrow();
        assertThat(latest.membershipSha256()).isNotEqualTo(original.version().membershipSha256());
        var owner = owner("original:" + latest.fingerprint());
        store.pin(latest, owner);
        store.validate(original.version(), original.owner());
        assertThat(store.observe(original.version().root(), original.version().revision(),
                original.version().snapshot())).isEqualTo(original.version());
        var oldObjects = store.members(original.version(), original.owner(), 0, 256);
        assertThat(CatalogObjectMembership.retained(original.version().root().scope(), oldObjects.iterator())
                .digest(original.version().root().scope())).isEqualTo(original.version().membershipSha256());
        assertThatThrownBy(() -> store.pin(latest, original.owner())).hasMessageContaining("another publication");
        assertThat(store.memberWindow(original.version(), original.owner(), oldObjects.get(0).uri()))
                .containsExactlyElementsOf(oldObjects);
        store.revoke(original.version(), original.owner());
        store.validate(latest, owner);
        return new Held(latest, owner);
    }

    static void verifyAfterDrop(DataSource db, Held held) throws SQLException {
        var store = new JdbcPaimonRetainedPublications(db);
        assertThatThrownBy(() -> store.validate(held.version(), held.owner())).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> store.restore(held.version().reference(), held.owner()))
                .isInstanceOf(SecurityException.class);
        store.revoke(held.version(), held.owner());
        store.revoke(held.version(), held.owner());
        try (var c = db.getConnection(); var mutate = c.prepareStatement("""
                UPDATE paimon_retained_publication_owners SET revoked_at=NULL WHERE tenant_id=? AND owner_id=?
                """)) {
            mutate.setString(1, held.version().root().tenant());
            mutate.setString(2, held.owner().id());
            assertThatThrownBy(mutate::executeUpdate).isInstanceOf(SQLException.class)
                    .hasMessageContaining("terminally revoked");
        }
        try (var c = db.getConnection(); var delete = c.prepareStatement(
                "DELETE FROM paimon_retained_publication_owners WHERE tenant_id=? AND owner_id=?")) {
            delete.setString(1, held.version().root().tenant());
            delete.setString(2, held.owner().id());
            assertThatThrownBy(delete::executeUpdate).isInstanceOf(SQLException.class)
                    .hasMessageContaining("tombstones must survive");
        }
    }

    private static void race(DataSource db, PaimonRetainedPublication version, SnapshotPinOwner owner)
            throws Exception {
        var barrier = new CyclicBarrier(2);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var a = pool.submit(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                try {
                    new JdbcPaimonRetainedPublications(db).pin(version, owner);
                } catch (IllegalStateException revoked) {
                    assertThat(revoked).hasMessageContaining("terminally revoked");
                }
                return true;
            });
            var b = pool.submit(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                new JdbcPaimonRetainedPublications(db).revoke(version, owner);
                return true;
            });
            assertThat(a.get(10, TimeUnit.SECONDS)).isTrue();
            assertThat(b.get(10, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> new JdbcPaimonRetainedPublications(db).pin(version, owner))
                    .hasMessageContaining("terminally revoked");
        } finally {
            pool.shutdownNow();
        }
    }

    private static SnapshotPinOwner owner(String seed) {
        return SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(seed));
    }

    private static List<PaimonRetainedPublication> versions(DataSource db) throws SQLException {
        var result = new ArrayList<PaimonRetainedPublication>();
        try (var c = db.getConnection(); var read = c.prepareStatement("""
                SELECT h.*,p.reference_revision AS selected,p.snapshot_id AS version,p.fingerprint,
                       a.request_digest,a.membership_digest,s.member_count
                  FROM paimon_catalog_publications p
                  JOIN paimon_catalog_heads h USING(table_uuid,branch)
                  JOIN paimon_catalog_preparations a ON a.fingerprint=p.fingerprint
                  JOIN paimon_catalog_membership_seals s ON s.fingerprint=p.fingerprint
                """); var rows = read.executeQuery()) {
            while (rows.next()) {
                var deployment = new SourceCatalogDeployment(rows.getString("catalog_name"),
                        rows.getString("catalog_incarnation"), rows.getLong("catalog_revision"));
                var scope = new CatalogObjectMembership.Scope(rows.getString("storage_namespace"),
                        rows.getString("table_root"));
                var root = new Root(deployment, rows.getString("tenant_id"), rows.getObject("table_uuid", UUID.class),
                        rows.getString("branch"), rows.getString("schema_name"), rows.getString("table_name"), scope,
                        rows.getLong("schema_id"), rows.getString("schema_fingerprint"));
                result.add(new PaimonRetainedPublication(root, rows.getObject("selected", UUID.class),
                        rows.getLong("version"), rows.getString("fingerprint"),
                        java.util.HexFormat.of().formatHex(rows.getBytes("request_digest")),
                        java.util.HexFormat.of().formatHex(rows.getBytes("membership_digest")),
                        rows.getLong("member_count")));
            }
        }
        return List.copyOf(result);
    }
}
