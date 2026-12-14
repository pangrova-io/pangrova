package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonFrozenMemberPages;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.source.ExactSourceReadContract;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonOriginalMembershipCaptureTest {
    @Test
    void capturesOriginalCanonicalMembershipAndReusesTheSameProofForBothSdkScopes() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var location = location(provider);
            var scope = scope(location);
            var rows = rows(scope, 8_192);
            String digest = CatalogObjectMembership.retained(scope, rows.iterator()).digest(scope);
            var captured = PaimonRetainedObjects.captureOrdered(scope, rows.size(), digest, location, rows.iterator());
            var general = PaimonCatalogAppendSession.retained(scope, location, rows.iterator());
            assertThat(captured.members()).isEqualTo(general.members());
            assertThat(captured.identityBytes()).isEqualTo(general.identityBytes());
            assertThatThrownBy(() -> captured.members().clear()).isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> general.members().clear()).isInstanceOf(UnsupportedOperationException.class);
            // Independently open the original read view and its borrowed staging view
            // against the same canonical source; no provider lookup is necessary.
            for (int i = 0; i < 2; i++) {
                captured.requirePublication(scope, rows.size(), digest, location, scope.tableRoot());
                general.requirePublication(scope, rows.size(), digest, location, scope.tableRoot());
            }
            assertThat(captured.members()).hasSize(rows.size());
        }
    }

    @Test
    void compactLookupRejectsDuplicateAndForeignMembershipRatherThanFallingBack() {
        var location = location(StorageType.S3);
        var scope = scope(location);
        var original = rows(scope, 1).get(0);
        var foreign = new CatalogObjectMembership.Receipt("foreign", original.uri(),
                original.version(), original.bytes(), original.sha256());
        assertThatThrownBy(() -> PaimonCatalogAppendSession.retained(scope, location,
                List.of(original, original).iterator())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PaimonCatalogAppendSession.retained(scope, location,
                List.of(foreign).iterator())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void pointCacheStaysBoundedAndRechecksTheOriginalOwnerEvenForHits() throws Exception {
        var location = location(StorageType.OSS);
        var scope = scope(location);
        var members = rows(scope, 2);
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var active = new java.util.concurrent.atomic.AtomicBoolean(true);
        var ownerChecks = new java.util.concurrent.atomic.AtomicInteger();
        var cache = new PaimonRetainedMemberLookup(scope, location, 1, 8_192, () -> {
            ownerChecks.incrementAndGet();
            if (!active.get()) throw new IllegalStateException("original owner retired");
        }, key -> {
            reads.incrementAndGet();
            return members.stream().filter(row -> row.uri().equals(key)).findFirst();
        });
        var first = members.get(0);
        var second = members.get(1);
        assertThat(cache.find(first.uri()).orElseThrow().revision().versionId()).isEqualTo(first.version());
        assertThat(cache.find(first.uri()).orElseThrow().sha256()).isEqualTo(first.sha256());
        assertThat(reads.get()).isOne();
        assertThat(ownerChecks.get()).isEqualTo(3); // Two on a miss, one on the following hit.
        assertThat(cache.find(second.uri())).isPresent();
        assertThat(cache.find(first.uri())).isPresent();
        assertThat(reads.get()).isEqualTo(3);
        active.set(false);
        assertThatThrownBy(() -> cache.find(first.uri())).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("retired");
        assertThat(reads.get()).isEqualTo(3);

        var changed = new PaimonRetainedMemberLookup(scope, location, 1, 8_192, () -> {},
                key -> java.util.Optional.of(second));
        assertThatThrownBy(() -> changed.find(first.uri())).isInstanceOf(java.io.IOException.class)
                .hasMessageContaining("original object key");
    }

    @Test
    void pointSnapshotDoesNotOpenUntilTheEntireOriginalDigestIsProved() throws Exception {
        var location = location(StorageType.S3);
        var scope = scope(location);
        var originals = rows(scope, 2);
        var first = originals.get(0);
        var digest = CatalogObjectMembership.retained(scope, originals.iterator()).digest(scope);
        var opened = PaimonRetainedObjects.capturePointLookup(scope, originals.size(), digest, location,
                originals.iterator(), () -> {}, key -> originals.stream()
                        .filter(row -> row.uri().equals(key)).findFirst(), 1, 8_192);
        opened.requirePublication(scope, originals.size(), digest, location, scope.tableRoot());
        assertThat(opened.findMember(first.uri()).orElseThrow().sha256()).isEqualTo(first.sha256());
        assertThatThrownBy(opened::members).isInstanceOf(IllegalStateException.class);
        assertThat(opened.identityBytes()).isEqualTo(PaimonCatalogAppendSession.retained(
                scope, location, originals.iterator()).identityBytes());
        String stagedUri = scope.tableRoot() + "/staged/new-file";
        var stagedMember = new PaimonRetainedObjects.Member(scope.namespaceId(),
                location.exactRevision("staged/new-file", "temporary-immutable-version", 4), "a".repeat(64));
        var candidate = opened.withStagedMembers(Map.of(stagedUri, stagedMember));
        assertThat(candidate.findMember(stagedUri)).contains(stagedMember);
        assertThat(candidate.findMember(first.uri())).isEqualTo(opened.findMember(first.uri()));
        assertThat(candidate.memberCount()).isEqualTo(originals.size() + 1L);
        assertThatThrownBy(candidate::members).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> candidate.requirePublication(
                scope, candidate.memberCount(), digest, location, scope.tableRoot()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PaimonRetainedObjects.capturePointLookup(scope, 1, digest, location,
                originals.iterator(), () -> {}, key -> {
                    throw new AssertionError("No point lookups before the original membership is sealed");
                }, 1, 8_192)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("count");
    }

    @Test
    void aBlockedMembershipPageCannotEscapeTheOriginalOwnerOrCancellationCheckpoint() {
        var scope = scope(location(StorageType.S3));
        var rows = rows(scope, 1);
        var calls = new java.util.ArrayList<String>();
        var source = new PaimonCompactionAuthority.OriginalSource() {
            @Override public PaimonCompactionAuthority.Recorded recorded() {
                throw new AssertionError("The caller already holds the recorded original count");
            }

            @Override public void requireActive() {
                calls.add("require original owner");
            }

            @Override public List<CatalogObjectMembership.Receipt> originalMembers(long ordinal, int limit) {
                assertThat(ordinal).isZero();
                assertThat(limit).isOne();
                calls.add("read membership page");
                return rows;
            }
        };
        var cancelled = PaimonRetainedCompactionPlanning.originalMembers(rows.size(), source, () -> {
            if (calls.contains("read membership page")) {
                throw new java.util.concurrent.CancellationException("cancelled while waiting");
            }
        });
        assertThatThrownBy(cancelled::hasNext).isInstanceOf(java.util.concurrent.CancellationException.class);
        assertThat(calls).containsExactly("require original owner", "read membership page");

        calls.clear();
        var active = PaimonRetainedCompactionPlanning.originalMembers(rows.size(), source, () -> {});
        assertThat(active.next()).isEqualTo(rows.get(0));
        assertThat(active.hasNext()).isFalse();
        assertThat(calls).containsExactly("require original owner", "read membership page", "require original owner");
    }

    @Test
    void frozenMembershipDigestStreamsAcrossTheSeparateSdkCohortLimit() {
        var scope = scope(location(StorageType.S3));
        int count = PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS + 1;
        var expected = CatalogObjectMembership.retained(scope,
                IntStream.range(0, count).mapToObj(index -> receipt(scope, index)).iterator());
        var requests = new java.util.concurrent.atomic.AtomicInteger();
        var cursor = PaimonFrozenMemberPages.open(count, (start, limit) -> {
            assertThat(limit).isBetween(1, PaimonRetainedFileRead.MAX_BATCH);
            assertThat(start).isEqualTo((long) requests.getAndIncrement() * PaimonRetainedFileRead.MAX_BATCH);
            return IntStream.range(0, limit).mapToObj(index -> receipt(scope, Math.toIntExact(start) + index)).toList();
        }, () -> {});
        var streamed = CatalogObjectMembership.retained(scope, cursor);
        assertThat(streamed.objectCount(scope)).isEqualTo(count);
        assertThat(streamed.digest(scope)).isEqualTo(expected.digest(scope));
        assertThat(requests.get()).isEqualTo((count + PaimonRetainedFileRead.MAX_BATCH - 1)
                / PaimonRetainedFileRead.MAX_BATCH);
    }

    @Test
    void truncatedPageFailsClosedAndOnlyANewCursorCanReplayFromZero() {
        var scope = scope(location(StorageType.OSS));
        var requested = new java.util.ArrayList<Long>();
        int count = PaimonRetainedFileRead.MAX_BATCH + 1;
        var invalid = PaimonFrozenMemberPages.open(count, (start, limit) -> {
            requested.add(start);
            return start == 0 ? rows(scope, limit) : List.of();
        }, () -> {});
        assertThatThrownBy(() -> CatalogObjectMembership.retained(scope, invalid))
                .hasMessageContaining("page is incomplete");
        assertThatThrownBy(invalid::hasNext).hasMessageContaining("cursor failed");
        var restarted = PaimonFrozenMemberPages.open(count, (start, limit) -> {
            requested.add(start);
            return IntStream.range(0, limit).mapToObj(index -> receipt(scope, Math.toIntExact(start) + index)).toList();
        }, () -> {});
        assertThat(CatalogObjectMembership.retained(scope, restarted).objectCount(scope)).isEqualTo(count);
        assertThat(requested).containsExactly(0L, (long) count - 1, 0L, (long) count - 1);
    }

    static ObjectLocation location(StorageType provider) {
        String scheme = provider == StorageType.S3 ? "s3" : "oss";
        return ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, provider,
                scheme + "://bucket/warehouse/events", "https://storage.example", "region",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                provider == StorageType.S3 ? Map.of("path-style-access", "false") : Map.of());
    }

    static CatalogObjectMembership.Scope scope(ObjectLocation location) {
        String scheme = location.profile().type() == StorageType.S3 ? "s3" : "oss";
        return new CatalogObjectMembership.Scope(location.revisionScopeSha256(),
                scheme + "://bucket/warehouse/events");
    }

    static List<CatalogObjectMembership.Receipt> rows(CatalogObjectMembership.Scope scope, int count) {
        return IntStream.range(0, count).mapToObj(index -> receipt(scope, index)).toList();
    }

    private static CatalogObjectMembership.Receipt receipt(CatalogObjectMembership.Scope scope, int index) {
        return new CatalogObjectMembership.Receipt(scope.namespaceId(),
                scope.tableRoot() + "/bucket-0/data-" + (100_000 + index) + ".parquet",
                "fixture-version-" + index, 4_096L, "a".repeat(64));
    }
}
