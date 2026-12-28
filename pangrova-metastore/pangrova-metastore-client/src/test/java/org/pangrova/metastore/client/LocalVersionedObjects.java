package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Test-only immutable storage. Each role has its own private root and exact versions. */
record LocalVersionedObjects(Path root) {
    private Path slot(ObjectTarget target) {
        var directory = root.resolve(target.target().objectKey()).normalize();
        assertTrue(directory.startsWith(root) && !directory.equals(root));
        return directory;
    }

    ObjectRef putOriginal(ObjectTarget reserved, byte[] original) throws IOException {
        assertEquals(reserved.target().sizeBytes(), original.length);
        assertEquals(reserved.contentSha256(), Sha256Digests.sha256Hex(original));
        Path directory = slot(reserved);
        Files.createDirectories(directory.getParent());
        Files.createDirectory(directory);
        String version = UUID.randomUUID().toString();
        Path file = directory.resolve(version);
        try (var channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            var data = ByteBuffer.wrap(original);
            while (data.hasRemaining()) {
                assertTrue(channel.write(data) > 0);
            }
            channel.force(true);
        }
        assertEquals(original.length, Files.size(file));
        return new ObjectRef(reserved.target().acknowledged(version), reserved.contentSha256());
    }

    void requireOriginal(ObjectTarget target, ObjectRef actual, byte[] original, long limit) throws IOException {
        target.requireMatches(actual, limit);
        String version = actual.revision().versionId();
        assertEquals(UUID.fromString(version).toString(), version);
        Path file = slot(target).resolve(version);
        int size = Math.toIntExact(target.target().sizeBytes());
        assertEquals(size, Files.size(file));
        try (var input = Files.newInputStream(file)) {
            byte[] stored = input.readNBytes(size);
            assertEquals(size, stored.length);
            assertEquals(-1, input.read());
            assertEquals(actual.contentSha256(), Sha256Digests.sha256Hex(stored));
            assertArrayEquals(original, stored);
        }
    }

    void requireObjectCount(long expected) throws IOException {
        try (var files = Files.walk(root)) {
            assertEquals(expected, files.filter(Files::isRegularFile).count());
        }
    }
}
