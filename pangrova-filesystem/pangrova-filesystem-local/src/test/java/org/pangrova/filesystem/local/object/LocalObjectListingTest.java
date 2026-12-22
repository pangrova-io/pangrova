package org.pangrova.filesystem.local.object;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;

import static org.assertj.core.api.Assertions.assertThat;

class LocalObjectListingTest {

    @TempDir
    Path root;

    private LocalObjectStoreAccessor accessor;
    private ObjectLocation location;

    @BeforeEach
    void setUp() {
        accessor = new LocalObjectStoreAccessor(root);
        var profile = new StorageProfile("local", StorageType.LOCAL,
                root.toString(), "", "", "", Map.of(), Map.of());
        location = new ObjectLocation(profile, "volumes/raw");
    }

    @Test
    void lexicalPagesWithNestedAndAdjacentKeyPrefixesNeverLoseObjects() throws IOException {
        var keys = List.of("z", "a/zzz", "a-0", "a-1/n", "a0", "a1/k", "a/0/n",
                "a/nested/9", "a/nested0", "a/nested-0", "a/中", "a/é", "b/c",
                "b/a", "b-", "b0", "b1", "é/a", "é/-", "é0", "语/a");
        for (String key : keys) {
            write(key);
        }
        for (int pageSize : List.of(1, 2, 3, 5, 17)) {
            assertThat(readAll("", null, pageSize)).containsExactlyElementsOf(keys.stream().sorted().toList());
            assertThat(readAll("a", null, pageSize)).containsExactlyElementsOf(keys.stream()
                    .filter(key -> key.startsWith("a/")).sorted().toList());
        }
    }

    @Test
    void listingPastRetiredPartitionCursorRetainsOrderAndActualContentVersions() throws IOException {
        var keys = new ArrayList<String>();
        for (int partition = 0; partition < 160; partition++) {
            for (int fragment = 0; fragment < 4; fragment++) {
                for (int file = 0; file < 3; file++) {
                    String key = "history/partition-%03d/fragment-%02d/object-%02d.bin"
                            .formatted(partition, fragment, file);
                    keys.add(key);
                    write(key);
                }
            }
        }
        String token = keys.get(keys.size() - 19);
        accessor.delete(location, token, accessor.head(location, token).providerVersion());

        assertThat(readAll("history", token, 7))
                .containsExactlyElementsOf(keys.stream().filter(key -> key.compareTo(token) > 0).toList());
    }

    private List<String> readAll(String prefix, String token, int pageSize) {
        var seen = new ArrayList<String>();
        do {
            FileListing page = accessor.list(location, prefix, token, pageSize);
            assertThat(page.files()).hasSizeLessThanOrEqualTo(pageSize);
            for (FileStat file : page.files()) {
                assertThat(file.providerVersion()).isEqualTo(Sha256Digests.sha256Hex(
                        file.path().getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                seen.add(file.path());
            }
            if (page.hasMore()) {
                assertThat(page.files()).isNotEmpty();
                assertThat(page.nextPageToken()).isEqualTo(seen.get(seen.size() - 1));
                if (token != null) {
                    assertThat(page.nextPageToken()).isGreaterThan(token);
                }
            }
            token = page.nextPageToken();
        } while (token != null);
        return seen;
    }

    private void write(String key) throws IOException {
        Path path = root.resolve(location.baseKey()).resolve(key);
        Files.createDirectories(path.getParent());
        Files.writeString(path, key);
    }
}
