package org.pangrova.coordinator.query.execution.dispatch.task.file;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.access.FileSpaceAccessService.StageSelection;
import org.pangrova.file.api.access.FileListingClient;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.coordinator.query.execution.dispatch.task.file.enums.StageObjectOperation;
import org.pangrova.security.api.identity.UserIdentity;

/** Select once before acting. An absent exact REMOVE must never expand into a directory sweep. */
record StageObjectSelection(StageSelection source, List<FileStat> files) {
    private static final int MAX_PAGES = 10_000;
    private static final int MAX_FILES = 100_000;
    private static final long MAX_METADATA_CHARS = 32L * 1024 * 1024;


    static StageObjectSelection select(FileSpaceAccessService access, FileListingClient client,
            QualifiedTableName ref, UserIdentity user, String path, boolean directory,
            Optional<String> expression, StageObjectOperation operation) {
        Pattern pattern = pattern(expression, operation);
        StageSelection source = access.selectStage(user, ref.catalog(), ref.schema(), ref.table(), path, directory);
        if (!directory) {
            var exact = client.list(source.grant(), null);
            if (exact.hasMore() || exact.files().size() > 1
                    || exact.files().stream().anyMatch(file -> !file.path().equals(path))) {
                throw invalid("Expected only the exact Stage key");
            }
            if (!exact.files().isEmpty() || operation == StageObjectOperation.REMOVE) {
                return new StageObjectSelection(source, exact.files().stream()
                        .filter(file -> matches(pattern, file)).toList());
            }
            var prefix = access.selectStage(user, ref.catalog(), ref.schema(), ref.table(), path, true);
            if (!prefix.scope().equals(source.scope())) throw invalid("Stage changed during LIST");
            source = prefix;
        }
        return new StageObjectSelection(source, descendants(source, client, pattern));
    }

    private static List<FileStat> descendants(StageSelection source, FileListingClient client, Pattern pattern) {
        var files = new LinkedHashMap<String, FileStat>();
        var cursors = new HashSet<String>();
        String prefix = source.grant().path();
        String token = null;
        long retained = 0;
        do {
            var page = client.list(source.grant(), token);
            for (var file : page.files()) {
                if (!prefix.isEmpty() && !file.path().startsWith(prefix + "/")) {
                    throw invalid("Worker returned a key outside the selected Stage directory");
                }
                if (!matches(pattern, file)) continue;
                if (files.putIfAbsent(file.path(), file) != null) {
                    throw invalid("Stage listing repeated a matched key");
                }
                retained += file.path().length() + chars(file.etag()) + chars(file.providerVersion())
                        + chars(file.contentType()) + chars(file.md5()) + chars(file.immutableVersionId());
                if (files.size() > MAX_FILES || retained > MAX_METADATA_CHARS) {
                    throw new PangrovaException(PangrovaErrorCode.FILE_LIMIT_EXCEEDED,
                            "Stage selection exceeds its file or metadata limit. Narrow the path or PATTERN");
                }
            }
            token = page.nextPageToken();
            if (token != null) {
                if (!cursors.add(token) || cursors.size() >= MAX_PAGES) {
                    throw invalid("Stage listing repeated a cursor or exceeded its page limit");
                }
                retained += token.length();
                if (retained > MAX_METADATA_CHARS) throw invalid("Stage listing exceeded its cursor budget");
            }
        } while (token != null);
        return List.copyOf(files.values());
    }

    private static int chars(String value) {
        return value == null ? 0 : value.length();
    }

    private static boolean matches(Pattern pattern, FileStat file) {
        return pattern == null || pattern.matcher(file.path()).matches();
    }

    private static Pattern pattern(Optional<String> expression, StageObjectOperation operation) {
        try {
            return expression.map(Pattern::compile).orElse(null);
        } catch (PatternSyntaxException failure) {
            throw new PangrovaException(PangrovaErrorCode.VALIDATION_INVALID_ARGUMENT,
                    operation + " PATTERN is not a valid regular expression: " + failure.getMessage());
        }
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE, message);
    }
}
