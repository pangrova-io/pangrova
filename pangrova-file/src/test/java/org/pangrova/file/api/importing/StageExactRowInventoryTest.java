package org.pangrova.file.api.importing;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Pure canonical verifier tests; actual provider and format rows are qualified separately. */
class StageExactRowInventoryTest {
    @Test
    void canonicalNativeVectorKeepsSignedTimestampAndDuplicateMultiplicity() {
        String uri = "pangrova-blob://exact/" + "b".repeat(64)
                + "/00000000-0000-0000-0000-000000000011/00000000-0000-0000-0000-000000000022/"
                + "c".repeat(64) + "/" + "a".repeat(64);
        String row = StageExactRowInventory.rowIdentity(uri, "application/octet-stream", 15, "a".repeat(64),
                Instant.ofEpochSecond(-1, 999_999_000));
        assertThat(row).isEqualTo("6ffe272d3e4fc3c4ddab71213b94c1dbe33c803d4300108555d8934b23ab4ae2");
        assertThat(StageExactRowInventory.multisetDigest(List.of(row, row)))
                .isEqualTo("1fb0a2cab952effa01b54ed195941c09f7d97cc75a090ed8f948459049a9f123");
    }

    @Test
    void duplicatePhysicalRowsAreCountedRatherThanDeduplicated() {
        try (var fixture = Fixture.create()) {
            var inventory = fixture.inventory();
            var row = fixture.plan().rows().get(0);
            assertThat(row.uri()).isEqualTo(fixture.plan().rows().get(1).uri());
            observe(inventory, row);
            observe(inventory, row);
            var matched = inventory.verifyComplete(2);
            assertThat(matched.rowManifestSha256()).isEqualTo(fixture.plan().rowManifestSha256());
            assertThat(matched.rows()).isEqualTo(2);
            assertThatThrownBy(() -> inventory.verifyComplete(2)).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void incompleteExcessAndOrdinaryMismatchedRowsCannotResumeAQualifiedObservation() {
        try (var fixture = Fixture.create()) {
            var row = fixture.plan().rows().get(0);
            var incomplete = fixture.inventory();
            observe(incomplete, row);
            assertThatThrownBy(() -> incomplete.verifyComplete(2)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> observe(incomplete, row)).isInstanceOf(IllegalStateException.class);
            var excess = fixture.inventory();
            observe(excess, row);
            observe(excess, row);
            assertThatThrownBy(() -> observe(excess, row)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> excess.verifyComplete(2)).isInstanceOf(IllegalStateException.class);
            var wrongTime = fixture.inventory();
            assertThatThrownBy(() -> wrongTime.observe(row.uri(), row.mimeType(), row.sizeBytes(), row.checksum(),
                    row.createdAt().plusSeconds(1))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> wrongTime.verifyComplete(2)).isInstanceOf(IllegalStateException.class);
            var wrongCount = fixture.inventory();
            observe(wrongCount, row);
            observe(wrongCount, row);
            assertThatThrownBy(() -> wrongCount.verifyComplete(3)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void expectedProjectionMustBeTheOriginalFrozenDigest() {
        try (var fixture = Fixture.create()) {
            assertThatThrownBy(() -> StageExactRowInventory.open(fixture.manifest(), fixture.joined(),
                    fixture.frozen(), fixture.keys(), fixture.target(), "0".repeat(64), fixture.plan().sqlSha256()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static void observe(StageExactRowInventory inventory, StageImportRows.FileRow row) {
        inventory.observe(row.uri(), row.mimeType(), row.sizeBytes(), row.checksum(), row.createdAt());
    }

    private record Fixture(StageImportManifest manifest, List<StageImportManifest.JoinedExactCopy> joined,
            StageImportRows.Target target, ManagedFileCapabilityKeyring keys, StageImportRows.Plan plan,
            StageImportRows.FrozenExactRows frozen) implements AutoCloseable {
        private Fixture { joined = List.copyOf(joined); }
        @Override public List<StageImportManifest.JoinedExactCopy> joined() { return List.copyOf(joined); }

        static Fixture create() {
            var first = new StageImportManifest.Source("a.bin", "version-a", "etag-a", 4);
            var second = new StageImportManifest.Source("b.bin", "version-b", "etag-b", 4);
            var manifest = new StageImportManifest(UUID.randomUUID(), "tenant", "alice", "stage-anchor",
                    UUID.randomUUID(), Instant.EPOCH, "profile", UUID.randomUUID(), 1, "table-id", "b".repeat(64),
                    StagePublicationMode.EXACT_VERSIONED, Instant.parse("2026-11-30T01:02:03.123456Z"),
                    List.of(first, second));
            var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "c".repeat(64), 4);
            var selected = new ManagedFileRevision(UUID.randomUUID(), object, "application/octet-stream",
                    new ExactObjectRevision(StorageType.OSS, "b".repeat(64), "isolated/fixture", "revision-1", 4));
            var joined = List.of(first, second).stream().map(source -> new StageImportManifest.JoinedExactCopy(
                    new StageImportManifest.CopyReceipt(source.sha256(), object, manifest.backendSha256(),
                            selected.mimeType()), selected)).toList();
            var target = new StageImportRows.Target("lake", "data", "events", "file");
            UUID generation = UUID.randomUUID();
            var keys = ManagedFileCapabilityKeyring.resolve(generation, Map.of(generation, "unit-fixture"),
                    ignored -> Base64.getEncoder().encodeToString(new byte[32]));
            try {
                var plan = StageImportRows.exactPlan(manifest, joined, keys, target);
                return new Fixture(manifest, joined, target, keys, plan, StageImportRows.freezeExactRows(plan, keys));
            } catch (RuntimeException | Error failure) {
                keys.close();
                throw failure;
            }
        }

        StageExactRowInventory inventory() {
            return StageExactRowInventory.open(manifest, joined, frozen, keys, target,
                    plan.rowManifestSha256(), plan.sqlSha256());
        }

        @Override public void close() { keys.close(); }
    }
}
