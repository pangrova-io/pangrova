package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.file.access.FileSpaceAccessService.StageHeadScope;
import org.pangrova.file.api.access.StageObjectRetention.Challenge;
import org.pangrova.file.api.access.StageObjectRetention.JoinedWindow;
import org.pangrova.file.api.access.StageObjectRetention.Window;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetMediaRangeCacheTest {
    private static final StageHeadScope STAGE = new StageHeadScope(UUID.randomUUID(), Instant.EPOCH, "test",
            UUID.randomUUID().toString(), 1);
    private static final StorageProfile PROFILE =
            new StorageProfile("test", StorageType.S3, "bucket", "", "http://localhost:9000", "us-east-1",
                    Map.of(), Map.of());

    @Test
    void tenantAndTotalBudgetsAreStrictAcrossCacheEviction() {
        var ticks = new AtomicLong();
        // Each one-byte payload costs 1 KiB in entry accounting plus the byte itself.
        var cache = new DatasetMediaRangeCache(ticks::get, 2050, 1025);
        var first = key("a", "1", "v1");
        var successor = key("a", "2", "v1");
        var independent = key("b", "3", "v1");
        cache.put(first, proof(first));
        cache.put(independent, proof(independent));
        assertThat(cache.get(first)).isNotNull();
        cache.put(successor, proof(successor));
        assertThat(cache.get(first)).isNull();
        assertThat(cache.get(independent)).isNotNull();
        assertThat(cache.get(successor)).isNotNull();
        var thirdTenant = key("c", "4", "v1");
        cache.put(thirdTenant, proof(thirdTenant));
        assertThat(cache.get(independent)).isNull();
        assertThat(cache.get(successor)).isNotNull();
    }

    @Test
    void oldRevisionDifferentPrincipalAndExpiredBytesAreMisses() {
        var ticks = new AtomicLong();
        var cache = new DatasetMediaRangeCache(ticks::get, 4096, 4096);
        var first = key("a", "1", "v1");
        var newer = key("a", "1", "v2");
        cache.put(first, proof(first));
        var differentPrincipal = new DatasetMediaRangeCache.Key(
                new DatasetMediaRangeCache.Identity("a", "other", "manifest", "root"),
                STAGE, "member", first.object(), first.interval());
        assertThat(cache.get(differentPrincipal)).isNull();
        assertThat(cache.get(newer)).isNull();
        assertThatThrownBy(() -> cache.put(newer, proof(first))).isInstanceOf(IllegalArgumentException.class);
        ticks.set(Duration.ofSeconds(30).toNanos() - 1);
        assertThat(cache.get(first)).isNotNull();
        ticks.incrementAndGet();
        assertThat(cache.get(first)).isNull();
    }

    private static DatasetMediaRangeCache.Key key(String tenant, String root, String version) {
        var object = new ObjectLocation(PROFILE, "stage").exactRevision("object", version, 3);
        return new DatasetMediaRangeCache.Key(new DatasetMediaRangeCache.Identity(tenant, "tester", "manifest", root),
                STAGE, "member", new Challenge(object, "e".repeat(64), 1_000_000L), new Window(2, 1));
    }

    private static JoinedWindow proof(DatasetMediaRangeCache.Key key) {
        byte[] payload = {1};
        return new JoinedWindow(key.object(), key.interval(), payload, Sha256Digests.sha256Hex(payload));
    }
}
