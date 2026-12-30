package org.pangrova.file.directory;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Objects;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.file.api.access.FileListingClient;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.directory.DirectoryRefresh;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.file.api.space.FileSpace;

/** Refreshes directory metadata through authorized Worker pages, without opening file bytes. */
public final class StageDirectoryRefreshService {
    private static final long MAX_REFRESH_PAGES = 1_000_000;
    private final java.util.function.Function<UserIdentity, DirectoryRefresh> indexes;
    private final FileSpaceAccessService access;
    private final FileListingClient listings;
    private final FileSpaceAccessControl authorization;

    /** Wires the durable index to the authorized Worker listing client. */
    public StageDirectoryRefreshService(DirectoryRefresh index, FileSpaceAccessService access,
            FileListingClient listings, FileSpaceAccessControl authorization) {
        this(user -> index, access, listings, authorization);
        Objects.requireNonNull(index, "index");
    }

    /** Bind the effective subject before selecting a generation. */
    public StageDirectoryRefreshService(java.util.function.Function<UserIdentity, DirectoryRefresh> indexes,
            FileSpaceAccessService access, FileListingClient listings, FileSpaceAccessControl authorization) {
        this.indexes = Objects.requireNonNull(indexes, "indexes");
        this.access = Objects.requireNonNull(access, "access");
        this.listings = Objects.requireNonNull(listings, "listings");
        this.authorization = Objects.requireNonNull(authorization, "authorization");
    }

    /** Returns the number of observations published for the requested subpath. */
    public long refresh(UserIdentity user, FileSpace stage, String subpath) {
        String prefix = DirectoryRefresh.normalizeSubpath(subpath);
        authorize(user, stage);
        var index = indexes.apply(user);
        var token = index.begin(stage, prefix);
        try {
            // Capture the profile revision before issuing the listing grant. If the
            // profile rotates afterwards, Meta rejects the page under this token.
            var grant = access.grant(user, "stages", stage.catalog(), stage.schema(), stage.name(), prefix, "list");
            // Store fixed-size fingerprints so long opaque tokens cannot dominate scan memory.
            var seen = new HashSet<ByteBuffer>();
            var digest = Sha256Digests.sha256();
            String checkpoint = null;
            long pages = 0;
            do {
                if (Thread.currentThread().isInterrupted()) {
                    throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                            "Directory refresh was interrupted");
                }
                authorize(user, stage);
                var page = listings.list(grant, checkpoint);
                String next = page.nextPageToken();
                if (next != null && !seen.add(ByteBuffer.wrap(digest.digest(next.getBytes(StandardCharsets.UTF_8))))) {
                    throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                            "Directory refresh repeated a continuation token");
                }
                index.append(token, checkpoint, page);
                checkpoint = next;
                if (++pages >= MAX_REFRESH_PAGES && checkpoint != null) {
                    throw new PangrovaException(PangrovaErrorCode.FILE_LIMIT_EXCEEDED,
                            "Directory refresh exceeded one million pages");
                }
            } while (checkpoint != null);
            authorize(user, stage);
            return index.publish(token);
        } catch (RuntimeException failure) {
            try {
                index.abort(token);
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void authorize(UserIdentity user, FileSpace stage) {
        authorization.checkCanManageStage(user, stage.catalog(), stage.schema(), stage.name());
        authorization.checkCanUseStage(user, stage.catalog(), stage.schema(), stage.name());
        authorization.checkCanReadStage(user, stage.catalog(), stage.schema(), stage.name());
    }
}
