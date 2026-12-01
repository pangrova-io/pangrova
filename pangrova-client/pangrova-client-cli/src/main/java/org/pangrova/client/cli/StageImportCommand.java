package org.pangrova.client.cli;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.client.http.StageImportClient;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.client.stage.StageImportSourcePage;
import org.pangrova.common.client.stage.StageImportStatus;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** One standalone public Stage lifecycle action, borrowing the already-authorized Java SDK. */
sealed interface StageImportCommand {
    String ACTION = "--stage-import-action";
    String REQUEST = "--stage-import-request";
    String ID = "--stage-import-id";
    String OFFSET = "--stage-source-offset";
    String LIMIT = "--stage-source-limit";
    String TIMEOUT = "--stage-import-timeout";
    Set<String> OPTIONS = Set.of(ACTION, REQUEST, ID, OFFSET, LIMIT, TIMEOUT);
    Set<String> CONNECTION = Set.of("--host", "--port", "--token", "--token-env", "--user", "--password",
            "--ssl", "--ssl-trust-store", "--ssl-trust-store-password");

    // Accommodates the maximum typed source count and escaped path/version text in one bounded control file.
    long MAX_REQUEST_BYTES = 72L * 1024 * 1024;

    Object execute(StageImportClient stage);

    default void requireSuccess(Object receipt) {}

    static StageImportCommand parse(Map<String, String> params) {
        String action = params.get(ACTION);
        if (action == null) {
            if (params.keySet().stream().anyMatch(OPTIONS::contains)) {
                throw new IllegalArgumentException("Stage import options require " + ACTION);
            }
            return null;
        }
        return switch (action) {
            case "submit" -> {
                requireOnly(params, REQUEST);
                yield new Submit(readRequest(Path.of(required(params, REQUEST))));
            }
            case "status" -> {
                requireOnly(params, ID);
                yield new Status(importId(params));
            }
            case "sources" -> {
                requireOnly(params, ID, OFFSET, LIMIT);
                int offset = pageValue(params, OFFSET, 0, 0, StageSourceSelection.MAX_SOURCES);
                int limit = pageValue(params, LIMIT, StageImportSourcePage.DEFAULT_PAGE_SIZE,
                        1, StageImportSourcePage.MAX_PAGE_SIZE);
                yield new Sources(importId(params), offset, limit);
            }
            case "cancel" -> {
                requireOnly(params, ID);
                yield new Cancel(importId(params));
            }
            case "await" -> {
                requireOnly(params, ID, TIMEOUT);
                Duration timeout = PangrovaCli.parseTimeout(required(params, TIMEOUT), "Stage import");
                try {
                    timeout.toNanos();
                } catch (ArithmeticException overflow) {
                    throw new IllegalArgumentException("Stage import timeout is too large");
                }
                yield new Await(importId(params), timeout);
            }
            default -> throw new IllegalArgumentException("Unknown Stage import action");
        };
    }

    private static void requireOnly(Map<String, String> params, String... actionOptions) {
        var allowed = new java.util.HashSet<>(CONNECTION);
        allowed.add(ACTION);
        allowed.addAll(Set.of(actionOptions));
        for (String option : params.keySet()) {
            if (!allowed.contains(option)) throw new IllegalArgumentException("Stage import does not accept " + option);
        }
    }

    private static String required(Map<String, String> params, String option) {
        String value = params.get(option);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Stage import requires " + option);
        return value;
    }

    private static UUID importId(Map<String, String> params) {
        String text = required(params, ID);
        UUID id = UUID.fromString(text);
        if (!id.toString().equals(text)) throw new IllegalArgumentException("Stage import requires a canonical UUID");
        return id;
    }

    private static int pageValue(Map<String, String> params, String option, int defaultValue, int min, int max) {
        String text = params.get(option);
        if (text == null) return defaultValue;
        if (!text.matches("0|[1-9][0-9]*")) throw new IllegalArgumentException("Invalid Stage source page " + option);
        int value = Integer.parseInt(text);
        if (value < min || value > max) throw new IllegalArgumentException("Invalid Stage source page " + option);
        return value;
    }

    private static StageImportRequest readRequest(Path file) {
        try {
            if (!Files.isRegularFile(file) || Files.size(file) > MAX_REQUEST_BYTES) {
                throw new IllegalArgumentException("Stage import requires a bounded regular JSON request file");
            }
            try (var input = new BoundedRequestInput(Files.newInputStream(file), MAX_REQUEST_BYTES)) {
                var reader = JsonMapperFactory.create().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                        .readerFor(StageImportRequest.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
                StageImportRequest request = reader.readValue(input);
                if (request == null) throw new IllegalArgumentException("Stage import request is absent");
                return request;
            }
        } catch (IOException | IllegalArgumentException failure) {
            // Never echo file content or opaque source version identifiers in a decoding diagnostic.
            throw new IllegalArgumentException("Invalid canonical Stage import request file");
        }
    }

    record Submit(StageImportRequest request) implements StageImportCommand {
        @Override public StageImportStatus execute(StageImportClient stage) { return stage.submitImport(request); }
    }

    record Status(UUID importId) implements StageImportCommand {
        @Override public StageImportStatus execute(StageImportClient stage) { return stage.status(importId); }
    }

    record Sources(UUID importId, int offset, int limit) implements StageImportCommand {
        @Override public StageImportSourcePage execute(StageImportClient stage) {
            return stage.sourcePage(importId, offset, limit);
        }
    }

    record Cancel(UUID importId) implements StageImportCommand {
        @Override public StageImportStatus execute(StageImportClient stage) { return stage.cancel(importId); }
    }

    record Await(UUID importId, Duration timeout) implements StageImportCommand {
        @Override public StageImportStatus execute(StageImportClient stage) { return stage.await(importId, timeout); }

        @Override public void requireSuccess(Object receipt) {
            var status = (StageImportStatus) receipt;
            if (status.state() != StageImportStatus.State.PUBLISHED) {
                throw new IllegalStateException("Stage import ended in " + status.state());
            }
        }
    }

    /** Bounds the actual read even if a request file grows after the initial size check. */
    final class BoundedRequestInput extends FilterInputStream {
        private long remaining;

        BoundedRequestInput(InputStream input, long remaining) {
            super(input);
            this.remaining = remaining;
        }

        @Override public int read() throws IOException {
            int value = in.read();
            if (value >= 0) {
                if (remaining == 0) throw new IOException("Stage request byte limit exceeded");
                remaining--;
            }
            return value;
        }

        @Override public int read(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            if (length == 0) return 0;
            if (remaining == 0) return read();
            int count = in.read(bytes, offset, (int) Math.min(length, remaining));
            if (count > 0) remaining -= count;
            return count;
        }

        @Override public long skip(long count) throws IOException {
            long skipped = in.skip(Math.max(0, Math.min(count, remaining)));
            remaining -= skipped;
            return skipped;
        }
    }
}
