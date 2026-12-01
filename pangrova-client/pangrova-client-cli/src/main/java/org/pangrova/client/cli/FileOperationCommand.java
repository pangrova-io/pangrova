package org.pangrova.client.cli;

import org.pangrova.client.http.FileClient;
import org.pangrova.client.http.FileLocation;
import org.pangrova.client.http.FileRangeCheckpoint;
import org.pangrova.client.http.FileSpace;
import org.pangrova.client.http.FileTransportConfig;
import org.pangrova.client.http.FileVersion;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** A standalone FILE observation on the existing authorized Java SDK, never a second transport. */
sealed interface FileOperationCommand permits FileOperationCommand.Metadata, FileOperationCommand.Stat,
        FileOperationCommand.ListPage, FileDownloadCommand {
    String ACTION = "--file-action";
    String KIND = "--file-kind";
    String CATALOG = "--file-catalog";
    String SCHEMA = "--file-schema";
    String SPACE = "--file-space";
    String PATH = "--file-path";
    String PREFIX = "--file-prefix";
    String TOKEN = "--file-page-token";
    String PAGE_SIZE = "--file-page-size";
    String ORIGINS = "--file-worker-origins";
    String CA = "--file-worker-ca";
    String PLAINTEXT = "--file-allow-plain-http";
    String TIMEOUT = "--file-timeout";
    String CHUNK = "--file-chunk-bytes";
    String DESTINATION = "--file-destination";
    String CHECKPOINT = "--file-checkpoint";
    String RESUME = "--file-resume";
    String WINDOW = "--file-window-bytes";
    Set<String> OPTIONS = Set.of(ACTION, KIND, CATALOG, SCHEMA, SPACE, PATH, PREFIX, TOKEN, PAGE_SIZE,
            ORIGINS, CA, PLAINTEXT, TIMEOUT, CHUNK, DESTINATION, CHECKPOINT, RESUME, WINDOW);
    Set<String> COMMON = Set.of(ACTION, KIND, CATALOG, SCHEMA, SPACE, ORIGINS, CA, PLAINTEXT, TIMEOUT, CHUNK);

    Object execute(FileClient files) throws IOException;

    record Invocation(FileTransportConfig transport, FileOperationCommand command) {
        public Invocation {
            Objects.requireNonNull(transport, "FILE transport");
            Objects.requireNonNull(command, "FILE operation");
        }
    }

    static Invocation parse(Map<String, String> params) {
        String action = params.get(ACTION);
        if (action == null) {
            if (params.keySet().stream().anyMatch(OPTIONS::contains)) {
                throw new IllegalArgumentException("FILE options require " + ACTION);
            }
            return null;
        }
        var space = space(params);
        var command = switch (action) {
            case "metadata" -> {
                requireOnly(params, PATH);
                yield new Metadata(new FileLocation(space, required(params, PATH)));
            }
            case "stat" -> {
                requireOnly(params, PATH);
                yield new Stat(new FileLocation(space, required(params, PATH)));
            }
            case "list" -> {
                requireOnly(params, PREFIX, TOKEN, PAGE_SIZE);
                yield new ListPage(space, RelativeObjectPath.requirePrefix(params.getOrDefault(PREFIX, "")),
                        params.get(TOKEN), positiveInt(params, PAGE_SIZE, FileClient.MAX_PAGE_SIZE,
                        FileClient.MAX_PAGE_SIZE));
            }
            case "download" -> {
                requireOnly(params, PATH, DESTINATION, CHECKPOINT, RESUME, WINDOW);
                yield new FileDownloadCommand(new FileLocation(space, required(params, PATH)),
                        Path.of(required(params, DESTINATION)), Path.of(required(params, CHECKPOINT)),
                        bool(params, RESUME), positiveInt(params, WINDOW, (int) FileRangeCheckpoint.MAX_WINDOW_BYTES,
                        (int) FileRangeCheckpoint.MAX_WINDOW_BYTES));
            }
            default -> throw new IllegalArgumentException("Unknown FILE action");
        };
        return new Invocation(transport(params), command);
    }

    private static FileSpace space(Map<String, String> params) {
        var kind = switch (required(params, KIND)) {
            case "stages" -> FileSpace.Kind.STAGE;
            case "volumes" -> FileSpace.Kind.VOLUME;
            default -> throw new IllegalArgumentException("FILE kind must be stages or volumes");
        };
        return new FileSpace(kind, required(params, CATALOG), required(params, SCHEMA), required(params, SPACE));
    }

    private static FileTransportConfig transport(Map<String, String> params) {
        var origins = new HashSet<URI>();
        try {
            for (String value : required(params, ORIGINS).split(",", -1)) {
                if (value.isBlank() || !origins.add(URI.create(value))) {
                    throw new IllegalArgumentException("Invalid FILE Worker origins");
                }
            }
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("FILE requires distinct valid explicit Worker origins");
        }
        Duration timeout = params.containsKey(TIMEOUT) ? PangrovaCli.parseTimeout(required(params, TIMEOUT), "FILE")
                : FileTransportConfig.DEFAULT_TIMEOUT;
        boolean plain = bool(params, PLAINTEXT);
        if (plain && "true".equalsIgnoreCase(params.get("--ssl"))) {
            throw new IllegalArgumentException("TLS Coordinator cannot enable plaintext FILE Worker transport");
        }
        Path ca = params.containsKey(CA) ? Path.of(required(params, CA)) : null;
        int chunk = positiveInt(params, CHUNK, FileTransportConfig.DEFAULT_CHUNK_BYTES, Integer.MAX_VALUE);
        return new FileTransportConfig(origins, timeout, chunk, ca, plain);
    }

    private static boolean bool(Map<String, String> params, String option) {
        String value = params.getOrDefault(option, "false");
        if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
            throw new IllegalArgumentException("FILE boolean option must be true or false: " + option);
        }
        return Boolean.parseBoolean(value);
    }

    private static int positiveInt(Map<String, String> params, String option, int defaultValue, int max) {
        String value = params.get(option);
        if (value == null) return defaultValue;
        if (!value.matches("[1-9][0-9]*")) throw new IllegalArgumentException("Invalid FILE integer " + option);
        int parsed;
        try {
            parsed = Integer.parseInt(value);
        } catch (NumberFormatException overflow) {
            throw new IllegalArgumentException("Invalid FILE integer " + option);
        }
        if (parsed > max) throw new IllegalArgumentException("Invalid FILE integer " + option);
        return parsed;
    }

    private static void requireOnly(Map<String, String> params, String... actionOptions) {
        var allowed = new HashSet<>(PangrovaCli.CONNECTION_OPTIONS);
        allowed.addAll(COMMON);
        allowed.addAll(Set.of(actionOptions));
        for (String option : params.keySet()) {
            if (!allowed.contains(option)) throw new IllegalArgumentException("FILE action does not accept " + option);
        }
    }

    private static String required(Map<String, String> params, String option) {
        String value = params.get(option);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("FILE action requires " + option);
        return value;
    }

    record Metadata(FileLocation location) implements FileOperationCommand {
        @Override public FileStat execute(FileClient files) { return files.metadata(location); }
    }

    record Stat(FileLocation location) implements FileOperationCommand {
        @Override public FileVersion execute(FileClient files) { return files.stat(location); }
    }

    record ListPage(FileSpace space, String prefix, String token, int pageSize) implements FileOperationCommand {
        @Override public FileListing execute(FileClient files) { return files.listPage(space, prefix, token, pageSize); }
    }
}
