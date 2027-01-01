package org.pangrova.server.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertThrows;

class MetaEnrollmentReadinessTest {
    private static final String LEAF = "ab".repeat(32);
    private static final Duration WAIT = Duration.ofMillis(100);

    @Test void exactFreshProcessAndLeafOnly(@TempDir Path temp) throws Exception {
        var directory = temp.toRealPath();
        var id = identity();
        Files.createFile(marker(directory, identity(), LEAF));
        Files.createFile(marker(directory, id, "cd".repeat(32)));
        assertThrows(IOException.class, () -> MetaEnrollmentReadiness.await(directory, id, LEAF, WAIT));
        Files.createFile(marker(directory, id, LEAF));
        MetaEnrollmentReadiness.await(directory, id, LEAF, WAIT);
    }

    @Test void rejectSymlinkWritableOrNonemptyMarker(@TempDir Path temp) throws Exception {
        var directory = temp.toRealPath();
        var id = identity();
        var path = marker(directory, id, LEAF);
        var other = Files.createFile(directory.resolve("other"));
        Files.createSymbolicLink(path, other);
        assertThrows(IOException.class, () -> MetaEnrollmentReadiness.await(directory, id, LEAF, WAIT));
        Files.delete(path);
        Files.writeString(path, "not an enrollment grant");
        assertThrows(IOException.class, () -> MetaEnrollmentReadiness.await(directory, id, LEAF, WAIT));
        Files.writeString(path, "");
        Files.setPosixFilePermissions(path, Set.of(java.nio.file.attribute.PosixFilePermission.OWNER_READ,
                java.nio.file.attribute.PosixFilePermission.GROUP_WRITE));
        assertThrows(IOException.class, () -> MetaEnrollmentReadiness.await(directory, id, LEAF, WAIT));
    }

    @Test void rejectDirectoryAliasEvenWithTheExactMarker(@TempDir Path temp) throws Exception {
        var root = temp.toRealPath();
        var directory = Files.createDirectory(root.resolve("ready"));
        var alias = Files.createSymbolicLink(root.resolve("alias"), directory);
        var id = identity();
        Files.createFile(marker(directory, id, LEAF));
        assertThrows(IOException.class, () -> MetaEnrollmentReadiness.await(alias, id, LEAF, WAIT));
        MetaEnrollmentReadiness.await(directory, id, LEAF, WAIT);
    }

    private static ProcessIncarnationStore.Identity identity() {
        return new ProcessIncarnationStore.Identity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
    }

    private static Path marker(Path directory, ProcessIncarnationStore.Identity id, String digest) {
        return directory.resolve(id.ownershipDomainId() + "." + id.incarnationId() + "." + digest + ".ready");
    }
}
