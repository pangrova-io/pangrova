package org.pangrova.testing.testkit.file;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InMemoryStorageProfileRegistryTest {
    @Test
    void duplicateNameCannotReplaceAnExistingProfileOrRebindItsRevision() {
        var registry = new InMemoryStorageProfileRegistry();
        var original = profile("media", "old/");
        var replacement = profile("media", "new/");
        assertThat(registry.createIfAbsent(original)).isTrue();
        var first = registry.getCurrentRevision("media").orElseThrow();
        assertThat(registry.createIfAbsent(replacement)).isFalse();
        assertThat(registry.getCurrentRevision("media")).contains(first);
        assertThat(registry.unregister("media")).isTrue();
        assertThat(registry.createIfAbsent(replacement)).isTrue();
        assertThat(registry.getCurrentRevision("media").orElseThrow().incarnationId())
                .isNotEqualTo(first.incarnationId());
        assertThat(registry.findRevision("media", first.incarnationId(), first.revision())).contains(first);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void uniqueLongestMatchWinsDespiteShorterTies(boolean specificFirst) {
        var registry = new InMemoryStorageProfileRegistry();
        var specific = profile("specific", "data/nested/");
        if (specificFirst) assertThat(registry.createIfAbsent(specific)).isTrue();
        assertThat(registry.createIfAbsent(profile("broad-a", "data/"))).isTrue();
        assertThat(registry.createIfAbsent(profile("broad-b", "data/"))).isTrue();
        if (!specificFirst) assertThat(registry.createIfAbsent(specific)).isTrue();

        assertThat(registry.resolveByUrl("s3://bucket-a/data/nested/file.parquet")).contains(specific);
        assertThat(registry.resolveByUrl("s3://missing/data/nested/file.parquet")).isEmpty();
    }

    @Test
    void tiedLongestMatchesAreRejectedInsteadOfChoosingAnArbitraryProfile() {
        var registry = new InMemoryStorageProfileRegistry();
        assertThat(registry.createIfAbsent(profile("broad", ""))).isTrue();
        assertThat(registry.createIfAbsent(profile("first", "data/"))).isTrue();
        assertThat(registry.createIfAbsent(profile("second", "data/"))).isTrue();

        assertThatThrownBy(() -> registry.resolveByUrl("s3://bucket-a/data/file.parquet"))
                .isInstanceOf(FileStorageException.class).hasMessageContaining("Ambiguous");
    }

    private static StorageProfile profile(String name, String prefix) {
        return new StorageProfile(name, StorageType.S3, "bucket-a", prefix, "", "", Map.of(), Map.of());
    }
}
