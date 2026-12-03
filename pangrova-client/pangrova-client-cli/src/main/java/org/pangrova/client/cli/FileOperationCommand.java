package org.pangrova.client.cli;

import org.pangrova.client.http.enums.ProviderUrlMode;
import org.pangrova.client.http.enums.FileSpaceKind;
import org.pangrova.client.cli.enums.FileUploadMode;
import org.pangrova.client.http.FileClient;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.file.FileRangeCheckpoint;
import org.pangrova.client.http.file.FileSpace;
import org.pangrova.client.http.FileTransportConfig;
import org.pangrova.client.http.file.FileVersion;
import org.pangrova.client.http.ProviderUrl;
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

/** A standalone FILE operation on the existing authorized Java SDK, never a second transport. */
sealed interface FileOperationCommand permits FileOperationCommand.Metadata, FileOperationCommand.Stat,
        FileOperationCommand.ListPage, FileOperationCommand.Delete, FileOperationCommand.Presign,
        FileOperationCommand.StageUrl, FileDownloadCommand, FileUploadCommand, FileAbortUploadCommand {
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
    String SOURCE = "--file-source";
    String UPLOAD_MODE = "--file-upload-mode";
    String CONTENT_TYPE = "--file-content-type";
    String UPLOAD_RECEIPT = "--file-upload-receipt";
    String RESULT_RECEIPT = "--file-result-receipt";
    String VERSION_RECEIPT = "--file-version-receipt";
    String URL_MODE = "--file-url-mode";
    String URL_TTL = "--file-url-ttl";
    Set<String> OPTIONS = Set.of(ACTION, KIND, CATALOG, SCHEMA, SPACE, PATH, PREFIX, TOKEN, PAGE_SIZE,
            ORIGINS, CA, PLAINTEXT, TIMEOUT, CHUNK, DESTINATION, CHECKPOINT, RESUME, WINDOW,
            SOURCE, UPLOAD_MODE, CONTENT_TYPE, UPLOAD_RECEIPT, RESULT_RECEIPT, VERSION_RECEIPT, URL_MODE, URL_TTL);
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
            case "upload" -> upload(params, space);
            case "abort-upload" -> {
                requireOnly(params, PATH, UPLOAD_RECEIPT);
                yield new FileAbortUploadCommand(new FileLocation(space, required(params, PATH)),
                        Path.of(required(params, UPLOAD_RECEIPT)));
            }
            case "delete" -> {
                requireOnly(params, PATH, VERSION_RECEIPT);
                yield new Delete(new FileLocation(space, required(params, PATH)),
                        LocalReceiptStore.absoluteFile(Path.of(required(params, VERSION_RECEIPT))));
            }
            case "presign" -> {
                requireOnly(params, PATH, URL_MODE, URL_TTL);
                var mode = switch (required(params, URL_MODE)) {
                    case "read" -> ProviderUrlMode.READ;
                    case "write" -> ProviderUrlMode.WRITE;
                    default -> throw new IllegalArgumentException("FILE URL mode must be read or write");
                };
                yield new Presign(new FileLocation(space, required(params, PATH)), mode,
                        positiveInt(params, URL_TTL, ProviderUrl.DEFAULT_TTL_SECONDS, ProviderUrl.MAX_TTL_SECONDS));
            }
            case "stage-url" -> {
                requireOnly(params, PATH);
                if (space.kind() != FileSpaceKind.STAGE) {
                    throw new IllegalArgumentException("Stable FILE link requires a Stage object");
                }
                yield new StageUrl(new FileLocation(space, required(params, PATH)));
            }
            default -> throw new IllegalArgumentException("Unknown FILE action");
        };
        return new Invocation(transport(params), command);
    }

    private static FileUploadCommand upload(Map<String, String> params, FileSpace space) {
        var mode = switch (required(params, UPLOAD_MODE)) {
            case "single" -> FileUploadMode.SINGLE;
            case "multipart" -> FileUploadMode.MULTIPART;
            default -> throw new IllegalArgumentException("FILE upload mode must be single or multipart");
        };
        if (mode == FileUploadMode.SINGLE) {
            requireOnly(params, PATH, SOURCE, UPLOAD_MODE, CONTENT_TYPE, RESULT_RECEIPT);
        } else {
            requireOnly(params, PATH, SOURCE, UPLOAD_MODE, CONTENT_TYPE, UPLOAD_RECEIPT, RESULT_RECEIPT, RESUME);
        }
        String mime = mode == FileUploadMode.SINGLE
                ? params.getOrDefault(CONTENT_TYPE, FileUploadCommand.BINARY_MIME) : required(params, CONTENT_TYPE);
        Path receipt = mode == FileUploadMode.MULTIPART ? Path.of(required(params, UPLOAD_RECEIPT)) : null;
        Path result = params.containsKey(RESULT_RECEIPT) ? Path.of(required(params, RESULT_RECEIPT)) : null;
        return new FileUploadCommand(new FileLocation(space, required(params, PATH)),
                Path.of(required(params, SOURCE)), mode, mime, receipt, result, bool(params, RESUME));
    }

    private static FileSpace space(Map<String, String> params) {
        var kind = switch (required(params, KIND)) {
            case "stages" -> FileSpaceKind.STAGE;
            case "volumes" -> FileSpaceKind.VOLUME;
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

    record Delete(FileLocation location, Path receipt) implements FileOperationCommand {
        @Override
        public Map<String, Object> execute(FileClient files) throws IOException {
            var version = FileVersion.fromJson(LocalReceiptStore.readExact(receipt, FileVersion.MAX_JSON_BYTES));
            if (!location.equals(version.location())) {
                throw new IllegalArgumentException("FILE deletion receipt differs from the requested logical object");
            }
            files.delete(version);
            return Map.of("deleted", true, "file", version);
        }
    }

    record Presign(FileLocation location, ProviderUrlMode mode, int ttlSeconds) implements FileOperationCommand {
        @Override public ProviderUrl execute(FileClient files) { return files.presign(location, mode, ttlSeconds); }
    }

    record StageUrl(FileLocation location) implements FileOperationCommand {
        @Override public Map<String, String> execute(FileClient files) {
            return Map.of("url", files.stageUrl(location).toASCIIString());
        }
    }

    record ListPage(FileSpace space, String prefix, String token, int pageSize) implements FileOperationCommand {
        @Override public FileListing execute(FileClient files) { return files.listPage(space, prefix, token, pageSize); }
    }
}
