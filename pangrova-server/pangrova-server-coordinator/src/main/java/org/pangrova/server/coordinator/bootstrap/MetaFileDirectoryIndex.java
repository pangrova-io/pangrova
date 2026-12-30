package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.file.api.directory.DirectoryRefresh;
import org.pangrova.file.api.directory.FileDirectoryReference;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Refused;
import org.pangrova.metastore.client.StageDirectoryClient;
import org.pangrova.metastore.client.StageDirectoryClient.Entry;
import org.pangrova.metastore.client.StageDirectoryClient.Observation;
import org.pangrova.persistence.file.api.directory.FileDirectoryIndex;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** No local writer state. Every page names its admission, prior checkpoint and immutable Stage ID. */
final class MetaFileDirectoryIndex implements FileDirectoryIndex {
    private static final int MAX_PAGE = 1000;
    private final CoordinatorMetaRuntime runtime;
    private final String tenant;
    private final String principal;

    MetaFileDirectoryIndex(CoordinatorMetaRuntime runtime, String tenant, String principal) {
        this.runtime = runtime;
        this.tenant = tenant;
        this.principal = principal;
    }

    private StageDirectoryClient.Reader reader(UUID id) {
        return new StageDirectoryClient.Reader(tenant, principal, id);
    }

    private void change(RefreshToken token, StageDirectoryClient.Action action) {
        var result = MetaFileRegistryCall.invoke(runtime, "refresh Stage directory",
                (api, actor, end, call) -> api.directories().change(actor, reader(token.spaceId()),
                        token.refreshId(), action, end, call));
        if (result instanceof Refused<Long> refusal) {
            throw MetaFileRegistryCall.refused("refresh Stage directory", refusal.reason());
        }
    }

    private Observation read(UUID stage, Instant revision, UUID generation, String after, int limit) {
        var query = new StageDirectoryClient.Lookup(reader(stage), revision, generation, after, limit);
        var result = MetaFileRegistryCall.invoke(runtime, "read Stage directory",
                (api, actor, end, call) -> api.directories().read(query, end, call));
        if (result instanceof Found<Observation> found) return found.value();
        throw new FileStorageException("Stage directory not published or authority, definition or generation changed");
    }

    private static void enabled(FileSpace space) {
        if (space.type() != FileSpaceType.STAGE || !space.directoryEnabled()) {
            throw new FileStorageException("Stage directory is not enabled");
        }
    }

    @Override
    public RefreshToken begin(FileSpace stage, String subpath) {
        enabled(stage);
        var token = new RefreshToken(stage.id(), UUID.randomUUID());
        change(token, new StageDirectoryClient.Begin(stage.updatedAt(), DirectoryRefresh.normalizeSubpath(subpath)));
        return token;
    }

    @Override
    public void append(RefreshToken token, String expectedPageToken, FileListing page) {
        var entries = page.files().stream().map(f -> new Entry(f.path(), f.size(), f.lastModified(), f.etag(),
                f.contentType(), f.providerVersion(), f.md5(), f.immutableVersionId())).toList();
        change(token, new StageDirectoryClient.Append(expectedPageToken, page.nextPageToken(), entries));
    }

    @Override
    public long publish(RefreshToken token) {
        change(token, new StageDirectoryClient.Publish());
        return read(token.spaceId(), Instant.EPOCH, token.refreshId(), null, 0).observed();
    }

    @Override
    public void abort(RefreshToken token) {
        change(token, new StageDirectoryClient.Abort());
    }

    @Override
    public FileDirectoryReference reference(FileSpace stage) {
        enabled(stage);
        var selected = read(stage.id(), stage.updatedAt(), null, null, 0);
        if (!selected.complete()) throw new FileStorageException("Stage has no completed full directory scan");
        return new FileDirectoryReference(stage.id(), stage.updatedAt(), selected.generation());
    }

    private static List<FileStat> files(Observation result) {
        return result.entries().stream().map(e -> new FileStat(e.path(), e.size(), e.modified(),
                e.tag(), e.type(), e.version(), e.md5(), e.immutableVersion())).toList();
    }

    @Override
    public List<FileStat> snapshot(FileDirectoryReference reference) {
        var result = read(reference.spaceId(), reference.definitionRevision(), reference.generationId(), null,
                StageDirectoryClient.MAX_ENTRIES);
        if (!result.complete()) throw new FileStorageException("Stage directory requires a full scan");
        return files(result);
    }

    @Override
    public List<FileStat> page(FileSpace stage, String after, int limit) {
        enabled(stage);
        if (limit < 1 || limit > MAX_PAGE) throw new IllegalArgumentException("Invalid directory page bound");
        return files(read(stage.id(), stage.updatedAt(), null, after, limit));
    }
}
