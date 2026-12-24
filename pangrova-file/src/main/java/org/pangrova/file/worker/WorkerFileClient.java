package org.pangrova.file.worker;

import org.pangrova.common.net.BoundedHttpBodySubscriber;
import org.pangrova.file.api.access.FileUrlClient;
import org.pangrova.file.api.access.FileDeletionClient;
import org.pangrova.file.api.access.FileListingClient;
import org.pangrova.file.api.access.FileAccessGrant;
import org.pangrova.file.api.access.StageObjectRetention;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.function.LongSupplier;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.FileDeleteCondition;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;

/**
 * Performs Worker file-plane calls that the Coordinator delegates instead of imitating.
 *
 * <p>The Coordinator never loads storage credentials or media bytes. It issues a signed
 * {@link FileAccessGrant} and asks the Worker named by that grant
 * to execute the operation.</p>
 */
public final class WorkerFileClient implements FileListingClient, FileDeletionClient,
        FileUrlClient {

    private static final int MAX_LIST_BYTES = 16 * 1024 * 1024;
    private static final int MAX_METADATA_BYTES = 64 * 1024;
    private static final int HTTP_OK = 200;
    private static final int HTTP_NO_CONTENT = 204;
    private static final int DEFAULT_LIST_PAGE_SIZE = 1000;
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String INTERNAL_AUTH_HEADER = "X-Internal-Auth";

    private final HttpClient httpClient;
    private final String internalAuthSecret;
    private final LongSupplier clock;
    private final ObjectMapper mapper = JsonMapperFactory.create();

    public WorkerFileClient(HttpClient httpClient, String internalAuthSecret) {
        this(httpClient, internalAuthSecret, System::currentTimeMillis);
    }

    /** Uses the same clock as the signed grant issuer (also allows deterministic fixtures). */
    public WorkerFileClient(HttpClient httpClient, String internalAuthSecret, LongSupplier clock) {
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient must not be null");
        this.internalAuthSecret = internalAuthSecret;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Creates a client with the standard connection timeout. */
    public static WorkerFileClient create(String internalAuthSecret) {
        return new WorkerFileClient(
                HttpClient.newBuilder().connectTimeout(TIMEOUT).build(), internalAuthSecret);
    }

    /** Gets exact provider metadata through the existing signed Worker HEAD endpoint. */
    public FileStat head(FileAccessGrant grant) {
        Objects.requireNonNull(grant, "grant must not be null");
        if (!"head".equals(grant.operation())) throw new IllegalArgumentException("Metadata grant required");
        URI uri = URI.create(trimTrailingSlash(grant.workerUrl()) + "/v1/file-space/head?descriptor="
                + URLEncoder.encode(grant.descriptor(), StandardCharsets.UTF_8)
                + "&signature=" + URLEncoder.encode(grant.signature(), StandardCharsets.UTF_8));
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri).header("Accept", "application/json")
                .timeout(headTimeout(grant)).POST(HttpRequest.BodyPublishers.noBody());
        if (internalAuthSecret != null && !internalAuthSecret.isBlank()) {
            builder.header(INTERNAL_AUTH_HEADER, internalAuthSecret);
        }
        try {
            var response = exchange(builder.build(), MAX_METADATA_BYTES);
            if (response.statusCode() != HTTP_OK) throw headFailed();
            var stat = mapper.readValue(response.body(), FileStat.class);
            if (stat == null || !grant.path().equals(stat.path())) throw headFailed();
            requireHeadGrantLive(grant);
            return stat;
        } catch (IOException | IllegalArgumentException failure) {
            throw headFailed();
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw headFailed();
        }
    }

    /** Calls the original authorized Worker; the returned exact proof must agree with the signed request. */
    public StageObjectRetention.Proof requireRetention(FileAccessGrant grant, StageObjectRetention.Challenge expected) {
        Objects.requireNonNull(grant);
        Objects.requireNonNull(expected).requireInlineProofBudget();
        if (!"retention_proof".equals(grant.operation())) {
            throw new IllegalArgumentException("An original Stage retention grant is required");
        }
        try {
            var response = retentionExchange(grant, "retention-proof", MAX_METADATA_BYTES);
            if (response.statusCode() != HTTP_OK) throw retentionFailed();
            var proof = mapper.readValue(response.body(), StageObjectRetention.Proof.class).require(expected);
            requireRetainedGrantLive(grant);
            return proof;
        } catch (IOException | IllegalArgumentException failure) {
            throw retentionFailed();
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw retentionFailed();
        }
    }

    /** Reopens only the retained Stage window named in the original signed grant. */
    public StageObjectRetention.JoinedWindow readRetentionWindow(FileAccessGrant grant,
            StageObjectRetention.Challenge expected, StageObjectRetention.Window window) {
        Objects.requireNonNull(expected);
        Objects.requireNonNull(window);
        if (!"retention_window".equals(Objects.requireNonNull(grant).operation())) {
            throw new IllegalArgumentException("An original Stage retention window grant is required");
        }
        try {
            var response = retentionExchange(grant, "retention-window", 128 * 1024);
            if (response.statusCode() != HTTP_OK) throw retentionFailed();
            var joined = mapper.readValue(response.body(), StageObjectRetention.JoinedWindow.class)
                    .require(expected, window);
            requireRetainedGrantLive(grant);
            return joined;
        } catch (IOException | IllegalArgumentException failure) {
            throw retentionFailed();
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw retentionFailed();
        }
    }

    private HttpResponse<byte[]> retentionExchange(FileAccessGrant grant, String operation, int limit)
            throws IOException, InterruptedException {
        long now = requireRetainedGrantLive(grant);
        long millis = Math.min(StageObjectRetention.IO_TIMEOUT.toMillis(), grant.expiresAtEpochMillis() - now);
        URI uri = URI.create(trimTrailingSlash(grant.workerUrl()) + "/v1/file-space/" + operation + "?descriptor="
                + URLEncoder.encode(grant.descriptor(), StandardCharsets.UTF_8)
                + "&signature=" + URLEncoder.encode(grant.signature(), StandardCharsets.UTF_8));
        // Account for request construction before sending; never renew a signed
        // window by restarting the generic 30-second control response timeout.
        now = requireRetainedGrantLive(grant);
        millis = Math.min(millis, grant.expiresAtEpochMillis() - now);
        var request = retentionRequest(uri, Duration.ofMillis(millis));
        var response = exchange(request, limit);
        requireRetainedGrantLive(grant);
        return response;
    }

    /** Rechecks the original internal signed window deadline for bytes recovered by the same owner. */
    public void requireCurrentRetentionWindowGrant(FileAccessGrant grant) {
        if (!"retention_window".equals(Objects.requireNonNull(grant).operation())) {
            throw new IllegalArgumentException("An original Stage retention window grant is required");
        }
        requireRetainedGrantLive(grant);
    }

    private long requireRetainedGrantLive(FileAccessGrant grant) {
        long now = clock.getAsLong();
        if (now >= grant.expiresAtEpochMillis()) throw retentionFailed();
        return now;
    }

    private HttpRequest retentionRequest(URI uri, Duration timeout) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri).header("Accept", "application/json")
                .timeout(timeout).POST(HttpRequest.BodyPublishers.noBody());
        if (internalAuthSecret != null && !internalAuthSecret.isBlank()) {
            builder.header(INTERNAL_AUTH_HEADER, internalAuthSecret);
        }
        return builder.build();
    }

    private static PangrovaException retentionFailed() {
        return new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                "Worker could not prove immutable Stage object retention");
    }

    private Duration headTimeout(FileAccessGrant grant) {
        long now = requireHeadGrantLive(grant);
        return Duration.ofMillis(Math.min(TIMEOUT.toMillis(), grant.expiresAtEpochMillis() - now));
    }

    private long requireHeadGrantLive(FileAccessGrant grant) {
        long now = clock.getAsLong();
        if (now >= grant.expiresAtEpochMillis()) throw headFailed();
        return now;
    }

    private static PangrovaException headFailed() {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                "Worker Stage metadata receipt unavailable");
    }

    /** An exact Stage selection is a signed HEAD and cannot enumerate a directory. */
    @Override
    public FileListing list(FileAccessGrant grant, String pageToken) {
        if ("head".equals(grant.operation())) {
            if (pageToken != null || grant.path().isBlank()) {
                throw new IllegalArgumentException("Expected one exact Stage key without a cursor");
            }
            FileListing result = page(grant, null, 1, "/lookup");
            if (result.hasMore() || result.files().stream().anyMatch(file -> !file.path().equals(grant.path()))) {
                throw invalidListing();
            }
            requireHeadGrantLive(grant);
            return result;
        }
        return list(grant, pageToken, DEFAULT_LIST_PAGE_SIZE);
    }

    /** Lists one page under the grant's path prefix. */
    public FileListing list(FileAccessGrant grant, String pageToken,
            int pageSize) {
        Objects.requireNonNull(grant, "grant must not be null");
        if (!"list".equals(grant.operation()) || pageSize <= 0 || pageSize > DEFAULT_LIST_PAGE_SIZE) {
            throw new IllegalArgumentException("Expected a listing grant and a bounded page size");
        }
        return page(grant, pageToken, pageSize, "/list");
    }

    private FileListing page(FileAccessGrant grant, String pageToken, int pageSize, String endpoint) {
        FileListing.requireToken(pageToken);
        boolean exact = "head".equals(grant.operation());
        URI uri = URI.create(trimTrailingSlash(grant.workerUrl()) + "/v1/file-space" + endpoint);
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .timeout(exact ? headTimeout(grant) : TIMEOUT)
                .POST(HttpRequest.BodyPublishers.ofByteArray(
                        body(new ListRequest(grant.descriptor(), grant.signature(),
                                pageToken, pageSize))));
        if (internalAuthSecret != null && !internalAuthSecret.isBlank()) {
            builder.header(INTERNAL_AUTH_HEADER, internalAuthSecret);
        }
        try {
            var response = exchange(builder.build(), MAX_LIST_BYTES);
            if (response.statusCode() != HTTP_OK) {
                throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                        "Worker listing failed with HTTP " + response.statusCode()
                                + " at " + grant.workerUrl());
            }
            var result = listing(response.body(), grant.path(), pageToken, pageSize);
            if (exact) requireHeadGrantLive(grant);
            return result;
        } catch (IOException failure) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Worker listing failed at " + grant.workerUrl() + ": "
                            + failure.getMessage(), failure);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Worker listing was interrupted", failure);
        }
    }

    private FileListing listing(byte[] body, String prefix, String previous, int pageSize) throws IOException {
        var tree = mapper.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .readTree(body);
        if (tree == null || !tree.path("files").isArray() || tree.path("files").size() > pageSize
                || !tree.has("nextPageToken")) throw invalidListing();
        var cursor = tree.get("nextPageToken");
        if (!cursor.isNull() && (!cursor.isTextual() || cursor.textValue().equals(previous))) throw invalidListing();
        var paths = new java.util.HashSet<String>();
        for (var file : tree.path("files")) {
            String path = file.path("path").textValue();
            if (path == null || !paths.add(path) || !file.path("size").isIntegralNumber()
                    || !file.path("size").canConvertToLong()
                    || (!prefix.isEmpty() && !path.equals(prefix) && !path.startsWith(prefix + "/"))) {
                throw invalidListing();
            }
            org.pangrova.file.api.directory.DirectoryRefresh.validatePath(path);
        }
        return mapper.treeToValue(tree, FileListing.class);
    }

    private static PangrovaException invalidListing() {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                "Worker page does not prove a complete listing within the granted scope");
    }

    /** Deletes the grant's object under its original listing condition. */
    @Override
    public void delete(FileAccessGrant grant, FileDeleteCondition condition) {
        Objects.requireNonNull(grant, "grant must not be null");
        URI uri = URI.create(trimTrailingSlash(grant.workerUrl()) + "/v1/file-space/object?descriptor="
                + URLEncoder.encode(grant.descriptor(), StandardCharsets.UTF_8)
                + "&signature=" + URLEncoder.encode(grant.signature(), StandardCharsets.UTF_8));
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .timeout(TIMEOUT)
                .method("DELETE", HttpRequest.BodyPublishers.ofByteArray(
                        body(Objects.requireNonNull(condition, "condition"))));
        if (internalAuthSecret != null && !internalAuthSecret.isBlank()) {
            builder.header(INTERNAL_AUTH_HEADER, internalAuthSecret);
        }
        try {
            var response = exchange(builder.build(), MAX_METADATA_BYTES);
            if (response.statusCode() != HTTP_NO_CONTENT
                    && response.statusCode() != HTTP_OK) {
                throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                        "Worker delete failed with HTTP " + response.statusCode()
                                + " at " + grant.workerUrl());
            }
        } catch (IOException failure) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Worker delete failed at " + grant.workerUrl() + ": "
                            + failure.getMessage(), failure);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Worker delete was interrupted", failure);
        }
    }

    /** Mints a provider-signed URL through the Worker that holds the storage credentials. */
    @Override
    public FileUrl presign(FileAccessGrant grant, boolean read,
            long ttlSeconds) {
        Objects.requireNonNull(grant, "grant must not be null");
        URI uri = URI.create(trimTrailingSlash(grant.workerUrl()) + "/v1/file-space/presign");
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .timeout(TIMEOUT)
                .POST(HttpRequest.BodyPublishers.ofByteArray(
                        body(new PresignRequest(grant.descriptor(), grant.signature(), read,
                                ttlSeconds))));
        if (internalAuthSecret != null && !internalAuthSecret.isBlank()) {
            builder.header(INTERNAL_AUTH_HEADER, internalAuthSecret);
        }
        try {
            var response = exchange(builder.build(), MAX_METADATA_BYTES);
            if (response.statusCode() != HTTP_OK) {
                throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                        "Worker presign failed with HTTP " + response.statusCode()
                                + " at " + grant.workerUrl());
            }
            return providerUrl(response.body());
        } catch (IOException failure) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Worker presign failed at " + grant.workerUrl() + ": "
                            + failure.getMessage(), failure);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Worker presign was interrupted", failure);
        }
    }

    private FileUrl providerUrl(byte[] response) {
        try {
            FileUrl result = mapper.readValue(response, FileUrl.class);
            if (result == null) throw new IllegalArgumentException("Missing Worker URL receipt");
            return result;
        } catch (IOException | IllegalArgumentException invalid) {
            // Jackson diagnostics can retain the credential-bearing response. Neither
            // its message nor its cause may cross this response-validation boundary.
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Worker presign response is invalid");
        }
    }

    private HttpResponse<byte[]> exchange(HttpRequest request, int limit) throws IOException, InterruptedException {
        long budget = request.timeout().orElse(TIMEOUT).toNanos();
        long started = System.nanoTime();
        var pending = httpClient.sendAsync(request, ignored -> new BoundedHttpBodySubscriber(limit));
        try {
            long left = budget - (System.nanoTime() - started);
            var response = pending.get(Math.max(left, 0), java.util.concurrent.TimeUnit.NANOSECONDS);
            if (System.nanoTime() - started >= budget) {
                throw new java.util.concurrent.TimeoutException("Worker control response exceeded its deadline");
            }
            return response;
        } catch (java.util.concurrent.TimeoutException timeout) {
            throw new IOException("Worker control response exceeded its deadline", timeout);
        } catch (java.util.concurrent.ExecutionException failure) {
            throw new IOException("Worker control response failed", failure.getCause());
        } finally {
            if (!pending.isDone()) pending.cancel(true);
        }
    }

    private byte[] body(Object request) {
        try {
            return mapper.writeValueAsBytes(request);
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Worker file request is not serializable", failure);
        }
    }

    private static String trimTrailingSlash(String endpoint) {
        String trimmed = endpoint.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }

    /** Wire shape; field names must match the Worker {@code ListRequest} record. */
    private record ListRequest(String descriptor, String signature, String pageToken,
            int pageSize) {
    }

    /** Wire shape; field names must match the Worker {@code PresignRequest} record. */
    private record PresignRequest(String descriptor, String signature, boolean read,
            long ttlSeconds) {
    }
}
