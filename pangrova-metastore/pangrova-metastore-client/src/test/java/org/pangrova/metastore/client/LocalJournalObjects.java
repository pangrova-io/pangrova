package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.QueryJournalIntentCodec.ProviderEvent;
import org.pangrova.protocol.meta.v1.QueryJournalProviderPolicyObservation;
import org.pangrova.protocol.meta.v1.RootQueryJournalProviderPolicy;
import org.pangrova.protocol.meta.v1.RootScopeArchivePolicy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HexFormat;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Local test storage only. The fixture's S3 policy determines wire identities. No cloud endpoint
 * or credentials are used. Each object key owns one exclusive directory and one version file.
 */
final class LocalJournalObjects {
    private final Path root;
    private final RootQueryJournalProviderPolicy policy;

    LocalJournalObjects(Path work, RootQueryJournalProviderPolicy policy) throws IOException {
        this.root = Files.createDirectory(work.resolve("journal-objects"));
        this.policy = policy;
        assertEquals(RootScopeArchivePolicy.Provider.S3, policy.getProvider());
    }

    void requirePolicy(QueryJournalProviderPolicyObservation actual) {
        assertEquals(policy.getProvider(), actual.getProvider());
        assertEquals(policy.getProviderScopeSha256(), actual.getProviderScopeSha256());
        assertEquals(policy.getExactKeyPrefix(), actual.getExactKeyPrefix());
        assertEquals(policy.getMaximumEventBytes(), actual.getMaximumEventBytes());
    }

    ObjectTarget target(ProviderEvent event) {
        var scope = HexFormat.of().formatHex(policy.getProviderScopeSha256().toByteArray());
        var target = QueryJournalIntentCodec.providerTarget(policy.getExactKeyPrefix(), scope, StorageType.S3,
                event.owner().anchor().executionId(), event.eventId(), event.canonicalBytes());
        target.requireLimit(policy.getMaximumEventBytes());
        return target;
    }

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

    void requireOriginal(ProviderEvent event, ObjectRef actual) throws IOException {
        var target = target(event);
        target.requireMatches(actual, policy.getMaximumEventBytes());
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
            assertArrayEquals(event.canonicalBytes(), stored);
        }
    }

    void requireObjectCount(long expected) throws IOException {
        try (var files = Files.walk(root)) {
            assertEquals(expected, files.filter(Files::isRegularFile).count());
        }
    }
}
