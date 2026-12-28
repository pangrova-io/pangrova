package org.pangrova.metastore.client;

import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.QueryJournalIntentCodec.ProviderEvent;
import org.pangrova.protocol.meta.v1.QueryJournalProviderPolicyObservation;
import org.pangrova.protocol.meta.v1.RootQueryJournalProviderPolicy;
import org.pangrova.protocol.meta.v1.RootScopeArchivePolicy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Local test storage only. The fixture's S3 policy determines wire identities. No cloud endpoint
 * or credentials are used. Each object key owns one exclusive directory and one version file.
 */
final class LocalJournalObjects {
    private final LocalVersionedObjects storage;
    private final RootQueryJournalProviderPolicy policy;

    LocalJournalObjects(Path work, RootQueryJournalProviderPolicy policy) throws IOException {
        this.storage = new LocalVersionedObjects(Files.createDirectory(work.resolve("journal-objects")));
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

    ObjectRef putOriginal(ObjectTarget reserved, byte[] original) throws IOException {
        return storage.putOriginal(reserved, original);
    }

    void requireOriginal(ProviderEvent event, ObjectRef actual) throws IOException {
        storage.requireOriginal(target(event), actual, event.canonicalBytes(), policy.getMaximumEventBytes());
    }

    void requireObjectCount(long expected) throws IOException {
        storage.requireObjectCount(expected);
    }
}
