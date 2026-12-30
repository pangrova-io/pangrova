package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.file.api.space.FileSpaceLayout;
import org.pangrova.file.api.space.FileSpaceMutation;
import org.pangrova.metastore.client.FileRegistryAuthorityClient;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.FileSpaceSnapshot;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.MutationOutcome;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.ReadResult;
import org.pangrova.metastore.client.MetadataConfirmedWriteRequest;
import org.pangrova.metastore.client.MetadataFileSpaceListRequest;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.SpaceType;
import org.pangrova.persistence.file.api.space.FileSpaceRegistry;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Authoritative Meta implementation of the shared Volume/Stage namespace
 * registry. Only namespace identity, names, locations, bindings and revision
 * facts are stored; file bytes and directory pages stay outside.
 */
final class MetaFileSpaceRegistry implements FileSpaceRegistry {
    private final CoordinatorMetaRuntime runtime;

    MetaFileSpaceRegistry(CoordinatorMetaRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
    }

    @Override
    public FileSpace create(FileSpaceDefinition definition, boolean ifNotExists) {
        Objects.requireNonNull(definition, "definition");
        String location = normalizeLocation(definition.location());
        validate(definition, location);
        var action = new SourceFileRegistryIntentCodec.Create(
                type(definition.type()), definition.catalog(), definition.schema(), definition.name(),
                definition.external(), definition.storageProfile(), location,
                definition.directoryEnabled(), definition.comment(), definition.owner(), ifNotExists);
        var outcome = mutate(action);
        if (outcome instanceof FileRegistryAuthorityClient.Refused<FileSpaceSnapshot> refused) {
            if (refused.reason() == org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.CONFLICT) {
                throw new FileStorageException(definition.type() + " already exists: "
                        + definition.catalog() + "." + definition.schema() + "." + definition.name());
            }
            throw MetaFileRegistryCall.refused("create " + definition.type(), refused.reason());
        }
        var applied = (FileRegistryAuthorityClient.Applied<FileSpaceSnapshot>) outcome;
        if (applied.value() == null) {
            throw new FileStorageException("Meta create returned no file space definition");
        }
        return space(applied.value());
    }

    @Override
    public FileSpace mutate(FileSpaceType type, String catalog, String schema, String name,
            FileSpaceMutation mutation) {
        Objects.requireNonNull(mutation, "mutation");
        var action = new SourceFileRegistryIntentCodec.Alter(type(type), catalog, schema, name,
                mutation(mutation));
        return requireSpace(mutate(action), "alter " + type);
    }

    @Override
    public FileSpace rename(FileSpaceType type, String catalog, String schema, String name,
            String newName) {
        if (newName == null || newName.isBlank()) {
            throw new IllegalArgumentException("newName must not be blank");
        }
        var action = new SourceFileRegistryIntentCodec.Rename(type(type), catalog, schema, name, newName);
        return requireSpace(mutate(action), "rename " + type);
    }

    @Override
    public Optional<FileSpace> find(FileSpaceType type, String catalog, String schema, String name) {
        Objects.requireNonNull(type, "type");
        var result = MetaFileRegistryCall.invoke(runtime, "read " + type,
                (client, actor, deadline, workflow) -> client.findFileSpaceByName(
                        type(type), catalog, schema, name, deadline, workflow));
        return optional(result, "read " + type);
    }

    @Override
    public Optional<FileSpace> find(UUID id) {
        Objects.requireNonNull(id, "id");
        var result = MetaFileRegistryCall.invoke(runtime, "read file space",
                (client, actor, deadline, workflow) ->
                        client.findFileSpaceById(id, deadline, workflow));
        return optional(result, "read file space");
    }

    @Override
    public List<FileSpace> list(FileSpaceType type, String catalog, String schema) {
        Objects.requireNonNull(type, "type");
        var result = MetaFileRegistryCall.invoke(runtime, "list " + type,
                (client, actor, deadline, workflow) -> client.readList(
                        MetadataFileSpaceListRequest.definitions(FileSpaceRegistry.LIST_SCHEMA, type(type),
                                catalog, schema), deadline, workflow));
        if (result instanceof FileRegistryAuthorityClient.Rejected<List<FileSpaceSnapshot>> rejected) {
            throw MetaFileRegistryCall.refused("list " + type, rejected.reason());
        }
        if (!(result instanceof FileRegistryAuthorityClient.Found<List<FileSpaceSnapshot>> found)) {
            throw new FileStorageException("Meta list " + type + " returned no observation");
        }
        return found.value().stream().map(MetaFileSpaceRegistry::space).toList();
    }

    @Override
    public boolean drop(FileSpaceType type, String catalog, String schema, String name,
            boolean ifExists) {
        var action = new SourceFileRegistryIntentCodec.Drop(type(type), catalog, schema, name, ifExists);
        var outcome = mutate(action);
        if (outcome instanceof FileRegistryAuthorityClient.Refused<FileSpaceSnapshot> refused) {
            if (refused.reason() == org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.CONFLICT) {
                throw new FileStorageException(type + " does not exist: " + catalog + "." + schema + "." + name);
            }
            throw MetaFileRegistryCall.refused("drop " + type, refused.reason());
        }
        return ((FileRegistryAuthorityClient.Applied<FileSpaceSnapshot>) outcome).changed();
    }

    private MutationOutcome<FileSpaceSnapshot> mutate(SourceFileRegistryIntentCodec.FileSpaceAction action) {
        return MetaFileRegistryCall.invoke(runtime, "mutate " + action.tag(),
                (client, actor, deadline, workflow) -> client.mutateFileSpace(
                        MetadataConfirmedWriteRequest.fileSpaceDefinition(FileSpaceRegistry.WRITE_SCHEMA,
                                actor, action, SourceFileRegistryIntentCodec.newOperationId(), deadline), workflow));
    }

    private static FileSpace requireSpace(MutationOutcome<FileSpaceSnapshot> outcome, String operation) {
        if (outcome instanceof FileRegistryAuthorityClient.Refused<FileSpaceSnapshot> refused) {
            throw MetaFileRegistryCall.refused(operation, refused.reason());
        }
        var applied = (FileRegistryAuthorityClient.Applied<FileSpaceSnapshot>) outcome;
        if (applied.value() == null) {
            throw new FileStorageException("Meta " + operation + " returned no file space definition");
        }
        return space(applied.value());
    }

    private static Optional<FileSpace> optional(ReadResult<FileSpaceSnapshot> result, String operation) {
        if (result instanceof FileRegistryAuthorityClient.Missing<FileSpaceSnapshot>) {
            return Optional.empty();
        }
        if (result instanceof FileRegistryAuthorityClient.Rejected<FileSpaceSnapshot> rejected) {
            throw MetaFileRegistryCall.refused(operation, rejected.reason());
        }
        var found = (FileRegistryAuthorityClient.Found<FileSpaceSnapshot>) result;
        return Optional.of(space(found.value()));
    }

    private static FileSpace space(FileSpaceSnapshot value) {
        return new FileSpace(value.id(), FileSpaceType.valueOf(value.spaceType().name()),
                value.catalog(), value.schema(), value.name(), value.external(),
                value.storageProfile(), value.location(), value.managedRoot(),
                value.directoryEnabled(), value.comment(), value.owner(),
                value.createdAt(), value.updatedAt());
    }

    private static SpaceType type(FileSpaceType type) {
        return switch (Objects.requireNonNull(type)) {
            case VOLUME -> SpaceType.VOLUME;
            case STAGE -> SpaceType.STAGE;
        };
    }

    private static SourceFileRegistryIntentCodec.FileSpaceMutation mutation(FileSpaceMutation mutation) {
        if (mutation instanceof FileSpaceMutation.SetStorageProfile profile) {
            return new SourceFileRegistryIntentCodec.SetStorageProfile(profile.storageProfile());
        }
        if (mutation instanceof FileSpaceMutation.SetLocation location) {
            String normalized;
            try {
                normalized = FileSpaceLayout.normalizeLocation(location.location());
            } catch (IllegalArgumentException invalid) {
                throw new FileStorageException("Location requires an absolute, credential-free storage URI", invalid);
            }
            if (normalized.isEmpty()) {
                throw new FileStorageException("Location requires an absolute, credential-free storage URI");
            }
            return new SourceFileRegistryIntentCodec.SetLocation(normalized);
        }
        if (mutation instanceof FileSpaceMutation.SetDirectoryEnabled directory) {
            return new SourceFileRegistryIntentCodec.SetDirectoryEnabled(directory.enabled());
        }
        if (mutation instanceof FileSpaceMutation.SetComment comment) {
            return new SourceFileRegistryIntentCodec.SetComment(comment.comment());
        }
        return new SourceFileRegistryIntentCodec.SetOwner(
                ((FileSpaceMutation.SetOwner) mutation).owner());
    }

    private static void validate(FileSpaceDefinition definition, String location) {
        if (definition.directoryEnabled() && definition.type() != FileSpaceType.STAGE) {
            throw new FileStorageException("Only stages support a directory projection");
        }
        if (definition.external()) {
            if (location.isEmpty()) {
                throw new FileStorageException("An external " + definition.type()
                        + " requires LOCATION/URL");
            }
            if (definition.storageProfile().isEmpty()) {
                throw new FileStorageException("An external " + definition.type()
                        + " requires a storage profile");
            }
        } else if (!location.isEmpty()) {
            throw new FileStorageException("A managed/internal " + definition.type()
                    + " cannot declare a location");
        }
    }

    private static String normalizeLocation(String raw) {
        try {
            return FileSpaceLayout.normalizeLocation(raw);
        } catch (IllegalArgumentException failure) {
            throw new FileStorageException("Location requires an absolute, credential-free storage URI", failure);
        }
    }
}
