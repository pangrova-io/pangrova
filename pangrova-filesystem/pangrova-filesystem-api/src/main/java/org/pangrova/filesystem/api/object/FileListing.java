package org.pangrova.filesystem.api.object;

import java.util.List;
import java.util.Objects;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

/**
 * One page of a recursive object listing.
 *
 * <p>{@code nextPageToken} is null on the last page. Implementations may return an
 * empty page with a non-null token when a provider scan produced no matching
 * objects within the scanned range; callers must continue until the token is null
 * before treating absence as deletion.</p>
 */
@Experimental
public record FileListing(List<FileStat> files, String nextPageToken) {

    private static final int MAX_TOKEN_CHARS = 8192;

    public FileListing {
        files = List.copyOf(Objects.requireNonNull(files, "files must not be null"));
        requireToken(nextPageToken);
    }

    /** The FILE wire contract admits an absent cursor or one bounded opaque provider token. */
    public static void requireToken(String token) {
        if (token != null && (token.isBlank() || token.length() > MAX_TOKEN_CHARS)) {
            throw new IllegalArgumentException("Invalid object listing cursor");
        }
    }

    /** A directory sweep must observe explicit completion before it may retire absent keys. */
    public static FileListing providerPage(List<FileStat> files, String previous, Boolean truncated, String next) {
        if (truncated == null || (!truncated && next != null && !next.isEmpty())) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Object listing lacks an unambiguous completion flag");
        }
        if (!truncated) return new FileListing(files, null);
        if (next == null || next.isBlank()) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Truncated object listing returned no continuation token");
        }
        if (next.equals(previous)) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Object listing continuation made no progress");
        }
        if (next.length() > MAX_TOKEN_CHARS) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Object listing returned an oversized continuation token");
        }
        return new FileListing(files, next);
    }

    public boolean hasMore() {
        return nextPageToken != null;
    }
}
