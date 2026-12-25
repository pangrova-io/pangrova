package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.file.api.profile.StorageProfileRevision;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.metastore.client.FileRegistryAuthorityClient;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.ReadResult;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.StorageProfileSnapshot;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec;
import org.pangrova.persistence.file.api.profile.StorageProfileRegistry;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Authoritative Meta implementation of immutable storage-profile definitions
 * and revision history. Provider credentials remain Worker-local secret
 * references and never cross this registry.
 */
final class MetaStorageProfileRegistry implements StorageProfileRegistry {
    private final CoordinatorMetaRuntime runtime;

    MetaStorageProfileRegistry(CoordinatorMetaRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
    }

    @Override
    public void register(StorageProfile profile) {
        throw new UnsupportedOperationException("Storage profiles require atomic createIfAbsent");
    }

    @Override
    public boolean createIfAbsent(StorageProfile profile) {
        Objects.requireNonNull(profile, "profile");
        if (!profile.credentials().isEmpty()) {
            throw new IllegalArgumentException("Storage profile credentials must be Worker-local secret references");
        }
        var definition = new SourceFileRegistryIntentCodec.StorageProfile(
                profile.name(), profile.type(), profile.bucket(), profile.prefix(),
                profile.endpoint(), profile.region(), profile.options());
        var action = new SourceFileRegistryIntentCodec.CreateIfAbsent(definition);
        var outcome = MetaFileRegistryCall.invoke(runtime, "create storage profile",
                (client, actor, deadline, workflow) -> client.mutateStorageProfile(actor, action,
                        SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow));
        if (outcome instanceof FileRegistryAuthorityClient.Refused<StorageProfileSnapshot> refused) {
            throw MetaFileRegistryCall.refused("create storage profile", refused.reason());
        }
        return ((FileRegistryAuthorityClient.Applied<StorageProfileSnapshot>) outcome).changed();
    }

    @Override
    public boolean unregister(String name) {
        var action = new SourceFileRegistryIntentCodec.Unregister(name);
        var outcome = MetaFileRegistryCall.invoke(runtime, "drop storage profile",
                (client, actor, deadline, workflow) -> client.mutateStorageProfile(actor, action,
                        SourceFileRegistryIntentCodec.newOperationId(), deadline, workflow));
        if (outcome instanceof FileRegistryAuthorityClient.Refused<StorageProfileSnapshot> refused) {
            throw MetaFileRegistryCall.refused("drop storage profile", refused.reason());
        }
        return ((FileRegistryAuthorityClient.Applied<StorageProfileSnapshot>) outcome).changed();
    }

    @Override
    public Optional<StorageProfileRevision> getCurrentRevision(String name) {
        var result = MetaFileRegistryCall.invoke(runtime, "read storage profile",
                (client, actor, deadline, workflow) ->
                        client.findStorageProfileCurrent(name, deadline, workflow));
        return optional(result).map(MetaStorageProfileRegistry::revision);
    }

    @Override
    public Optional<StorageProfileRevision> findRevision(String name, String incarnationId, long revision) {
        if (name == null || name.isBlank() || incarnationId == null
                || incarnationId.isBlank() || revision <= 0) {
            return Optional.empty();
        }
        UUID incarnation = UUID.fromString(incarnationId);
        var result = MetaFileRegistryCall.invoke(runtime, "read storage profile revision",
                (client, actor, deadline, workflow) -> client.findStorageProfileRevision(
                        name, incarnation, revision, deadline, workflow));
        return optional(result).map(MetaStorageProfileRegistry::revision);
    }

    @Override
    public Optional<StorageProfile> get(String name) {
        return getCurrentRevision(name).map(StorageProfileRevision::profile);
    }

    @Override
    public List<StorageProfile> list() {
        var result = MetaFileRegistryCall.invoke(runtime, "list storage profiles",
                (client, actor, deadline, workflow) -> client.listStorageProfiles(deadline, workflow));
        if (result instanceof FileRegistryAuthorityClient.Rejected<List<StorageProfileSnapshot>> rejected) {
            throw MetaFileRegistryCall.refused("list storage profiles", rejected.reason());
        }
        if (!(result instanceof FileRegistryAuthorityClient.Found<List<StorageProfileSnapshot>> found)) {
            throw new FileStorageException("Meta storage profile list returned no observation");
        }
        return found.value().stream().map(MetaStorageProfileRegistry::profile).toList();
    }

    @Override
    public Optional<StorageProfile> resolveByUrl(String url) {
        StorageProfile match = null;
        int longest = -1;
        boolean ambiguous = false;
        for (StorageProfile candidate : list()) {
            if (!candidate.matchesUrl(url)) {
                continue;
            }
            int length = candidate.prefix().length();
            if (length > longest) {
                match = candidate;
                longest = length;
                ambiguous = false;
            } else if (length == longest) {
                ambiguous = true;
            }
        }
        if (ambiguous) {
            throw new FileStorageException("Ambiguous storage profiles match source URL");
        }
        return Optional.ofNullable(match);
    }

    private static Optional<StorageProfileSnapshot> optional(ReadResult<StorageProfileSnapshot> result) {
        if (result instanceof FileRegistryAuthorityClient.Missing<StorageProfileSnapshot>) {
            return Optional.empty();
        }
        if (result instanceof FileRegistryAuthorityClient.Rejected<StorageProfileSnapshot> rejected) {
            throw MetaFileRegistryCall.refused("read storage profile", rejected.reason());
        }
        return Optional.of(((FileRegistryAuthorityClient.Found<StorageProfileSnapshot>) result).value());
    }

    private static StorageProfileRevision revision(StorageProfileSnapshot snapshot) {
        return new StorageProfileRevision(profile(snapshot), snapshot.incarnationId().toString(),
                snapshot.revision());
    }

    private static StorageProfile profile(StorageProfileSnapshot snapshot) {
        return new StorageProfile(snapshot.name(), snapshot.storageType(), snapshot.bucket(),
                snapshot.prefix(), snapshot.endpoint(), snapshot.region(), Map.of(), snapshot.options());
    }
}
