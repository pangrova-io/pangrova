package org.pangrova.worker.file;

import java.io.IOException;
import java.io.InputStream;
import java.util.UUID;
import org.pangrova.security.api.audit.AuditEventWriter;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.enums.AuditEventType;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HEAD;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.FileAccessSignature;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.FileDeleteCondition;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Worker data-plane endpoint for Volume and Stage file bytes.
 *
 * <p>Every request carries a short-lived, credential-free descriptor signed by
 * the coordinator after authorization. The Worker supplies backend credentials
 * from its own secret boundary, so a leaked descriptor grants only the one
 * operation it names until it expires, and credentials never cross the control
 * plane.</p>
 */
@Path("/v1/file-space")
public final class FileSpaceFileResource implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(FileSpaceFileResource.class);
    static final long MULTIPART_SESSION_MILLIS = 24L * 60 * 60 * 1000;
    private static final int MAX_SESSION_TOKEN_LENGTH = 8192;

    static final long MAX_SINGLE_PUT_BYTES = 5L * 1024 * 1024 * 1024;
    static final long MULTIPART_PART_SIZE = 64L * 1024 * 1024;
    static final long DEFAULT_URL_TTL_SECONDS = 3600;
    static final long MAX_URL_TTL_SECONDS = 7L * 24 * 60 * 60;
    static final int MAX_LIST_PAGE_SIZE = 1000;
    static final String SIGNATURE_HEADER = "X-Pangrova-File-Signature";

    private static final DateTimeFormatter HTTP_DATE =
            DateTimeFormatter.RFC_1123_DATE_TIME.withZone(ZoneOffset.UTC);

    private final ObjectStoreAccessorFactory accessors;
    private final String signingSecret;
    private final ObjectMapper mapper;
    private final LongSupplier clock;
    private final FileReadWatchdog reads;
    private final AuditEventWriter audit;
    private final FileMultipartSessions multipartUploads;
    private final FileEndpointOperations operations = new FileEndpointOperations();
    private final FileMultipartIngress multipartIngress = new FileMultipartIngress();

    /** Creates the endpoint, taking ownership of its factory; descriptors require the cluster secret. */
    public FileSpaceFileResource(ObjectStoreAccessorFactory accessors, String signingSecret, AuditEventWriter audit) {
        this(accessors, signingSecret, JsonMapperFactory.create(), System::currentTimeMillis, audit);
    }

    /** Creates the endpoint with explicit JSON mapping and clock, for tests and embedding. */
    public FileSpaceFileResource(ObjectStoreAccessorFactory accessors, String signingSecret,
            ObjectMapper mapper, LongSupplier clock, AuditEventWriter audit) {
        this(accessors, signingSecret, mapper, clock, audit, new FileReadWatchdog());
    }

    FileSpaceFileResource(ObjectStoreAccessorFactory accessors, String signingSecret,
            ObjectMapper mapper, LongSupplier clock, AuditEventWriter audit, FileReadWatchdog reads) {
        this(accessors, signingSecret, mapper, clock, audit, reads, FileMultipartSessions.DEFAULT_INTERVAL);
    }

    FileSpaceFileResource(ObjectStoreAccessorFactory accessors, String signingSecret,
            ObjectMapper mapper, LongSupplier clock, AuditEventWriter audit, FileReadWatchdog reads,
            Duration multipartCleanupInterval) {
        if (signingSecret == null || signingSecret.isBlank()) {
            throw new IllegalArgumentException(
                    "File space endpoint requires a descriptor signing secret");
        }
        this.accessors = java.util.Objects.requireNonNull(accessors, "accessors");
        this.signingSecret = signingSecret;
        this.mapper = java.util.Objects.requireNonNull(mapper, "mapper").copy();
        this.clock = java.util.Objects.requireNonNull(clock, "clock");
        this.audit = java.util.Objects.requireNonNull(audit, "audit");
        this.reads = java.util.Objects.requireNonNull(reads, "reads");
        this.multipartUploads = new FileMultipartSessions(accessors, clock, multipartCleanupInterval);
    }

    /** Releases the owned provider clients when the HTTP endpoint is destroyed or explicitly stopped. */
    @jakarta.annotation.PreDestroy
    @Override
    public void close() {
        operations.closeAfterDrain(() -> {
            multipartUploads.close();
            try (var ownedFactory = accessors) {
                reads.close();
            }
        });
    }

    /** Returns object metadata for a signed descriptor. */
    @POST
    @Path("/head")
    @Produces(MediaType.APPLICATION_JSON)
    public FileStat head(@QueryParam("descriptor") String descriptor,
            @QueryParam("signature") String signature) {
        return head(verified(descriptor, signature));
    }

    /** Proof requests are internal signed one-object operations; no raw provider bytes are returned. */
    @POST
    @Path("/retention-proof")
    @Produces(MediaType.APPLICATION_JSON)
    public StageObjectRetention.Proof retentionProof(@QueryParam("descriptor") String descriptor,
            @QueryParam("signature") String signature) throws IOException {
        return retentionProof(verified(descriptor, signature));
    }

    StageObjectRetention.Proof retentionProof(FileAccessDescriptor descriptor) throws IOException {
        return operations.call(() -> {
            var checked = require(descriptor, "retention_proof");
            var challenge = checked.retentionChallenge();
            long deadline = retentionDeadline(checked);
            var revision = challenge.revision();
            var store = accessor(checked);
            var target = location(checked);
            if (!checked.path().equals(target.requireRevisionPath(store.storageType(), revision))) {
                throw new IllegalArgumentException("Retention request differs from its original Stage path");
            }
            try (var reservation = reads.reserve()) {
                var retained = store.requireImmutableRetentionThrough(target, revision,
                        java.time.Instant.ofEpochMilli(challenge.retainThroughEpochMillis()),
                        retentionBudget(deadline));
                require(checked, "retention_proof");
                verifyRetentionContent(store, target, challenge, reservation, deadline);
                require(checked, "retention_proof");
                retentionBudget(deadline);
                completed(checked, AuditEventType.FILE_METADATA_READ, 0);
                return new StageObjectRetention.Proof(challenge, retained.toEpochMilli());
            }
        });
    }

    private void verifyRetentionContent(ObjectStoreAccessor store, ObjectLocation target,
            StageObjectRetention.Challenge challenge, FileReadWatchdog.Reservation reservation, long deadline)
            throws IOException {
        var digest = Sha256Digests.sha256();
        var revision = challenge.revision();
        var provider = store.openRevisionRange(target, revision, 0, revision.sizeBytes(), retentionBudget(deadline));
        try (var input = reads.open(provider, deadline, clock, reservation)) {
            byte[] buffer = new byte[64 * 1024];
            long remaining = revision.sizeBytes();
            while (remaining > 0) {
                int count = input.read(buffer, 0, (int) Math.min(remaining, buffer.length));
                if (count <= 0) throw new IOException("Stage retention read ended before its original extent");
                digest.update(buffer, 0, count);
                remaining -= count;
            }
            if (input.read() != -1) throw new IOException("Stage retention read exceeded its original extent");
        }
        var observed = java.util.HexFormat.of().formatHex(digest.digest());
        if (!Sha256Digests.equalSha256(challenge.contentSha256(), observed)) {
            throw new IOException("Immutable Stage object differs from its expected checksum");
        }
    }

    /** Returns only the exact bounded Stage range under its distinct internal Dataset read grant. */
    @POST
    @Path("/retention-window")
    @Produces(MediaType.APPLICATION_JSON)
    public StageObjectRetention.JoinedWindow retentionWindow(@QueryParam("descriptor") String descriptor,
            @QueryParam("signature") String signature) throws IOException {
        return operations.call(() -> {
            var checked = require(verified(descriptor, signature), "retention_window");
            var challenge = checked.retentionChallenge();
            long deadline = retentionDeadline(checked);
            var window = checked.retentionWindow();
            var revision = challenge.revision();
            var store = accessor(checked);
            var target = location(checked);
            if (!checked.path().equals(target.requireRevisionPath(store.storageType(), revision))) {
                throw new IllegalArgumentException("Retained media window differs from its original Stage path");
            }
            try (var reservation = reads.reserve()) {
                var retention = store.requireImmutableRetentionThrough(target, revision,
                        java.time.Instant.ofEpochMilli(challenge.retainThroughEpochMillis()),
                        retentionBudget(deadline));
                if (retention.isBefore(java.time.Instant.ofEpochMilli(challenge.retainThroughEpochMillis()))) {
                    throw new IllegalStateException("Original Stage media retention is unavailable");
                }
                require(checked, "retention_window");
                var provider = store.openRevisionRange(target, revision, window.offset(), window.length(),
                        retentionBudget(deadline));
                byte[] bytes;
                try (var input = reads.open(provider, deadline, clock, reservation)) {
                    bytes = input.readNBytes(window.length());
                    if (bytes.length != window.length() || input.read() != -1) {
                        throw new IOException("Retained media provider returned a different byte extent");
                    }
                }
                require(checked, "retention_window");
                retentionBudget(deadline);
                completed(checked, AuditEventType.FILE_DOWNLOADED, bytes.length);
                return new StageObjectRetention.JoinedWindow(challenge, window, bytes, Sha256Digests.sha256Hex(bytes));
            }
        });
    }

    private long retentionDeadline(FileAccessDescriptor descriptor) {
        return Math.min(Math.min(descriptor.expiresAtEpochMillis(),
                Math.addExact(clock.getAsLong(), StageObjectRetention.IO_TIMEOUT.toMillis())),
                descriptor.retentionChallenge().retainThroughEpochMillis());
    }

    private Duration retentionBudget(long deadline) throws IOException {
        long remaining = deadline - clock.getAsLong();
        if (remaining <= 0) throw new IOException("Original Stage retention operation deadline expired");
        return Duration.ofMillis(remaining);
    }

    /** Read one exact Stage key. Only a provider-confirmed absence yields an empty selection. */
    @POST
    @Path("/lookup")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public FileListing lookup(ListRequest request) {
        FileAccessDescriptor descriptor = verified(request.descriptor(), request.signature());
        if (request.pageToken() != null || request.pageSize() != 1 || descriptor.path().isBlank()) {
            throw new PangrovaException(PangrovaErrorCode.FILE_PATH_INVALID,
                    "Exact Stage selection requires one key without a cursor");
        }
        return lookup(descriptor);
    }

    FileListing lookup(FileAccessDescriptor descriptor) {
        return operations.call(() -> {
            FileAccessDescriptor checked = require(descriptor, "head");
            var store = accessor(checked);
            var target = location(checked);
            List<FileStat> matches;
            try {
                matches = List.of(store.head(target, checked.path()));
            } catch (PangrovaException failure) {
                if (failure.getErrorCode() != PangrovaErrorCode.FILE_OBJECT_NOT_FOUND) throw failure;
                matches = List.of();
            }
            require(checked, "head");
            completed(checked, AuditEventType.FILE_METADATA_READ, 0);
            return new FileListing(matches, null);
        });
    }

    /** Returns one page of a recursive listing for a signed descriptor. */
    @POST
    @Path("/list")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public FileListing list(ListRequest request) {
        FileAccessDescriptor descriptor = verified(request.descriptor(), request.signature());
        int pageSize = Math.max(1, Math.min(request.pageSize(), MAX_LIST_PAGE_SIZE));
        return list(descriptor, request.pageToken(), pageSize);
    }

    /** Writes a complete object; larger objects use the multipart endpoints. */
    @PUT
    @Path("/object")
    @Consumes(MediaType.APPLICATION_OCTET_STREAM)
    @Produces(MediaType.APPLICATION_JSON)
    public FileStat put(@HeaderParam("X-Pangrova-File-Descriptor") String descriptor,
            @HeaderParam(SIGNATURE_HEADER) String signature,
            @QueryParam("length") Long declaredLength,
            @HeaderParam("Content-Length") Long contentLength,
            @HeaderParam("Content-Type") String contentType, InputStream body) throws IOException {
        FileAccessDescriptor checked = verified(descriptor, signature);
        long length = uploadLength(declaredLength, contentLength);
        return put(checked, length, contentType, body);
    }

    /** Streams an object or byte range, honoring a version precondition. */
    @GET
    @Path("/object")
    @Produces(MediaType.APPLICATION_OCTET_STREAM)
    public Response get(@QueryParam("descriptor") String descriptor,
            @QueryParam("signature") String signature,
            @QueryParam("offset") Long offset, @QueryParam("length") Long length,
            @QueryParam("version") String version,
            @HeaderParam("Range") String range,
            @HeaderParam("If-Match") String ifMatch,
            @HeaderParam("If-Range") String ifRange) throws IOException {
        FileAccessDescriptor checked = verified(descriptor, signature);
        RangeRead read = read(checked, offset, length, version,
                range, ifMatch, ifRange);
        try {
            Response.ResponseBuilder response = readMetadata(read.stat(),
                    read.partial() ? Response.Status.PARTIAL_CONTENT : Response.Status.OK)
                    // Jersey invokes the writer after get() returns. Join only a writer that actually entered.
                    .entity((jakarta.ws.rs.core.StreamingOutput) output -> operations.call(() -> {
                        deliver(read, output);
                        completed(checked, AuditEventType.FILE_DOWNLOADED, read.stat().size());
                        return null;
                    }));
            if (read.partial()) {
                long end = read.offset() + read.stat().size() - 1;
                response.header("Content-Range", "bytes " + read.offset() + "-" + end + "/"
                        + read.totalSize());
            }
            return response.build();
        } catch (RuntimeException | Error failure) {
            try {
                read.stream().close();
            } catch (IOException | RuntimeException | Error closeFailure) {
                if (closeFailure != failure) failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    static void deliver(RangeRead read, java.io.OutputStream output) throws IOException {
        var in = (FileTransferDeadline) read.stream();
        in.beginDelivery();
        try (in) {
            byte[] chunk = new byte[64 * 1024];
            long remaining = read.stat().size();
            while (remaining > 0) {
                int count = in.read(chunk, 0, (int) Math.min(chunk.length, remaining));
                if (count <= 0) throw new IOException("Object read ended before its declared response length");
                in.requireActive();
                output.write(chunk, 0, count);
                remaining -= count;
            }
            if (in.read() != -1) throw new IOException("Object read exceeded its declared response length");
            in.requireActive();
            output.flush();
            in.requireActive();
        } finally {
            in.finishDelivery();
        }
    }

    /** HEAD does not open a body stream that the HTTP runtime would discard. */
    @HEAD
    @Path("/object")
    @Produces(MediaType.APPLICATION_OCTET_STREAM)
    public Response headObject(@QueryParam("descriptor") String descriptor,
            @QueryParam("signature") String signature,
            @QueryParam("version") String version,
            @HeaderParam("If-Match") String ifMatch) {
        return operations.call(() -> {
            FileAccessDescriptor checked = require(verified(descriptor, signature), "read");
            FileStat stat = accessor(checked).head(location(checked), checked.path());
            require(checked, "read");
            FileReadPreconditions.check(stat, version, ifMatch);
            completed(checked, AuditEventType.FILE_METADATA_READ, 0);
            return readMetadata(stat, Response.Status.OK).build();
        });
    }

    private static Response.ResponseBuilder readMetadata(FileStat stat, Response.Status status) {
        return Response.status(status)
                .header("Content-Length", stat.size())
                .header("Last-Modified", HTTP_DATE.format(stat.lastModified()))
                .header("Accept-Ranges", "bytes")
                .header("ETag", FileReadPreconditions.entityTag(stat));
    }

    /** Deletes one object with a version precondition. */
    @DELETE
    @Path("/object")
    @Consumes(MediaType.APPLICATION_JSON)
    public Response delete(@QueryParam("descriptor") String descriptor,
            @QueryParam("signature") String signature, FileDeleteCondition request) {
        FileAccessDescriptor checked = verified(descriptor, signature);
        delete(checked, request);
        return Response.noContent().build();
    }

    /** Starts a multipart upload for objects above the single-request limit. */
    @POST
    @Path("/multipart/begin")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public MultipartSession beginMultipart(BeginMultipartRequest request) {
        return operations.call(() -> {
            FileAccessDescriptor checked = verified(request.descriptor(), request.signature());
            var active = startMultipart(checked, request.contentType());
            MultipartUpload upload = active.upload();
            long expiresAt = active.expiresAt();
            return new MultipartSession(sessionToken(checked, upload.uploadId(), expiresAt),
                    request.descriptor(), request.signature(), MULTIPART_PART_SIZE, expiresAt);
        });
    }

    /** Accepts one part of an open multipart upload. */
    @PUT
    @Path("/multipart/part")
    @Consumes(MediaType.APPLICATION_OCTET_STREAM)
    @Produces(MediaType.APPLICATION_JSON)
    public UploadedPart uploadPart(@QueryParam("descriptor") String descriptor,
            @QueryParam("signature") String signature,
            @QueryParam("uploadId") String uploadId,
            @QueryParam("partNumber") int partNumber,
            @QueryParam("length") Long declaredLength,
            @HeaderParam("Content-Length") Long contentLength,
            InputStream body) throws IOException {
        FileAccessDescriptor checked = verified(descriptor, signature);
        long length = uploadLength(declaredLength, contentLength);
        return uploadPart(checked, uploadId, partNumber, length, body);
    }

    private static long uploadLength(Long declaredLength, Long contentLength) {
        if (declaredLength != null && contentLength != null && !declaredLength.equals(contentLength)) {
            throw new IllegalArgumentException("FILE query length differs from its HTTP content length");
        }
        return declaredLength != null ? declaredLength : contentLength == null ? -1 : contentLength;
    }

    /** Completes a multipart upload from the accepted parts. */
    @POST
    @Path("/multipart/complete")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public FileStat completeMultipart(CompleteMultipartRequest request) {
        FileAccessDescriptor checked = verified(request.descriptor(), request.signature());
        List<UploadedPart> parts = request.parts() == null ? List.of()
                : request.parts().stream()
                        .map(part -> new UploadedPart(part.partNumber(), part.etag(), part.size()))
                        .toList();
        return completeMultipart(checked, request.uploadId(), parts);
    }

    /** Aborts a multipart upload and releases its staged parts. */
    @DELETE
    @Path("/multipart")
    public Response abortMultipart(@QueryParam("descriptor") String descriptor,
            @QueryParam("signature") String signature,
            @QueryParam("uploadId") String uploadId) {
        abortMultipart(verified(descriptor, signature), uploadId);
        return Response.noContent().build();
    }

    /** Issues a time-limited provider URL for one object. */
    @POST
    @Path("/presign")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public PresignedUrl presign(PresignRequest request) {
        return operations.call(() -> {
            boolean read = request.read();
            FileAccessDescriptor checked = require(
                    verified(request.descriptor(), request.signature()),
                    read ? "read" : "write");
            long ttlSeconds = request.ttlSeconds() <= 0
                    ? DEFAULT_URL_TTL_SECONDS : Math.min(request.ttlSeconds(), MAX_URL_TTL_SECONDS);
            long issuedAt = clock.getAsLong();
            long remainingSeconds = Math.subtractExact(checked.expiresAtEpochMillis(), issuedAt) / 1000;
            ttlSeconds = Math.min(ttlSeconds, remainingSeconds);
            if (ttlSeconds <= 0) {
                throw new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                        "File grant has insufficient lifetime for a provider URL");
            }
            var url = accessor(checked).presign(location(checked), checked.path(),
                    java.time.Duration.ofSeconds(ttlSeconds), read);
            return admitProviderUrl(checked, url, clock.getAsLong());
        });
    }

    static PresignedUrl admitProviderUrl(FileAccessDescriptor grant,
            org.pangrova.filesystem.api.object.PresignedObjectUrl url, long now) {
        grant.requireUnexpired(now);
        if (url.expiresAtEpochMillis() <= now || url.expiresAtEpochMillis() > grant.expiresAtEpochMillis()) {
            throw new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                    "Provider URL expiry is outside its authorizing grant");
        }
        return new PresignedUrl(url.url(), url.expiresAtEpochMillis());
    }

    FileStat head(FileAccessDescriptor descriptor) {
        return operations.call(() -> {
            FileAccessDescriptor checked = require(descriptor, "head");
            FileStat stat = accessor(checked).head(location(checked), checked.path());
            require(checked, "head");
            completed(checked, AuditEventType.FILE_METADATA_READ, 0);
            return stat;
        });
    }

    FileListing list(FileAccessDescriptor descriptor, String pageToken, int pageSize) {
        return operations.call(() -> {
            FileAccessDescriptor checked = require(descriptor, "list");
            FileListing result = accessor(checked).list(location(checked), checked.path(), pageToken, pageSize);
            completed(checked, AuditEventType.FILE_LISTED, 0);
            return result;
        });
    }

    FileStat put(FileAccessDescriptor descriptor, long contentLength, String contentType,
            InputStream body) throws IOException {
        return operations.call(() -> {
            FileAccessDescriptor checked = require(descriptor, "write");
            if (contentLength < 0 || contentLength > MAX_SINGLE_PUT_BYTES) {
                throw new PangrovaException(PangrovaErrorCode.FILE_LIMIT_EXCEEDED,
                        "Single-request upload must declare at most 5 GiB");
            }
            var exact = new FileUploadBody(body, contentLength,
                    () -> checked.requireUnexpired(clock.getAsLong()));
            FileStat stat = accessor(checked).put(location(checked), checked.path(), exact, contentLength, contentType);
            completed(checked, AuditEventType.FILE_UPLOADED, 0);
            return stat;
        });
    }

    RangeRead read(FileAccessDescriptor descriptor, long offset, long length, String version)
            throws IOException {
        return read(descriptor, offset, length, version, null, null, null);
    }

    private RangeRead read(FileAccessDescriptor descriptor, Long offset, Long length,
            String version, String range, String ifMatch, String ifRange) throws IOException {
        return operations.call(() -> {
            FileAccessDescriptor checked = require(descriptor, "read");
            var reservation = reads.reserve();
            try {
                return openRange(checked, offset, length, version, range, ifMatch, ifRange, reservation);
            } catch (IOException | RuntimeException | Error failure) {
                reservation.close();
                throw failure;
            }
        });
    }

    private RangeRead openRange(FileAccessDescriptor checked, Long offset, Long length,
            String version, String range, String ifMatch, String ifRange,
            FileReadWatchdog.Reservation reservation) throws IOException {
        ObjectStoreAccessor accessor = accessor(checked);
        ObjectLocation location = location(checked);
        FileStat stat = accessor.head(location, checked.path());
        require(checked, "read");
        FileReadPreconditions.check(stat, version, ifMatch);
        long total = stat.size();
        // Dates are not strong validators here; only an exact strong tag enables resumption.
        boolean ignoreRange = range != null && ifRange != null
                && (ifRange.startsWith("W/")
                    || !ifRange.equals(FileReadPreconditions.entityTag(stat)));
        FileReadWindow requested = ignoreRange && offset == null && length == null
                ? new FileReadWindow(0, total, false)
                : FileReadWindow.resolve(total, offset, length, range);
        // The window changes only the length; retain the immutable generation proven by this HEAD.
        FileStat window = new FileStat(stat.path(), requested.length(), stat.lastModified(),
                stat.etag(), stat.contentType(), stat.providerVersion(), stat.md5(), stat.immutableVersionId());
        require(checked, "read");
        InputStream stream = openObservedRange(accessor, location, checked.path(), stat, requested);
        return new RangeRead(window, admitRead(checked, stream, reservation),
                requested.partial(), total, requested.offset());
    }

    private static InputStream openObservedRange(ObjectStoreAccessor accessor, ObjectLocation location,
            String path, FileStat stat, FileReadWindow requested) throws IOException {
        if (accessor.supportsExactVersionReads() && stat.immutableVersionId() != null) {
            // This request already selected an immutable generation by HEAD and applied its HTTP
            // conditions. Reuse that exact receipt; never resolve latest a second time.
            if (!path.equals(stat.path()) || accessor.storageType() != location.profile().type()) {
                throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                        "File metadata differs from the admitted storage path");
            }
            var revision = location.exactRevision(stat.path(), stat.immutableVersionId(), stat.size());
            return accessor.openRevisionRange(location, revision, requested.offset(), requested.length());
        }
        // LOCAL and non-versioned backends retain their existing conditional-read contract.
        return accessor.openRange(location, path, requested.offset(), requested.length(), stat.providerVersion());
    }

    /** Takes ownership of a provider stream before any HTTP success metadata is returned. */
    InputStream admitRead(FileAccessDescriptor checked, InputStream stream) throws IOException {
        return admitRead(checked, stream, null);
    }

    private InputStream admitRead(FileAccessDescriptor checked, InputStream stream,
            FileReadWatchdog.Reservation reservation) throws IOException {
        try {
            require(checked, "read");
        } catch (RuntimeException | Error failure) {
            try {
                stream.close();
            } catch (IOException | RuntimeException | Error closeFailure) {
                if (reservation != null) reservation.failedCleanup(closeFailure);
                if (closeFailure != failure) failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
        return reservation == null ? reads.open(stream, checked.expiresAtEpochMillis(), clock)
                : reads.open(stream, checked.expiresAtEpochMillis(), clock, reservation);
    }

    void delete(FileAccessDescriptor descriptor, FileDeleteCondition condition) {
        operations.run(() -> {
            FileAccessDescriptor checked = require(descriptor, "delete");
            if (condition == null) {
                throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                        "Delete requires an observed object identity");
            }
            var accessor = accessor(checked);
            var location = location(checked);
            String version = condition.expectedVersion();
            if (condition.listedEtag() != null) {
                var selected = accessor.head(location, checked.path());
                if (!checked.path().equals(selected.path()) || !condition.listedEtag().equals(selected.etag())
                        || selected.providerVersion() == null || selected.providerVersion().isBlank()) {
                    throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                            "Listed object changed or has no conditional delete identity");
                }
                version = selected.providerVersion();
                require(checked, "delete");
            }
            accessor.delete(location, checked.path(), version);
            completed(checked, AuditEventType.FILE_DELETED, 0);
        });
    }

    MultipartUpload beginMultipart(FileAccessDescriptor descriptor, String contentType) {
        return operations.call(() -> {
            return startMultipart(descriptor, contentType).upload();
        });
    }

    private FileMultipartSessions.ActiveUpload startMultipart(FileAccessDescriptor descriptor, String contentType) {
        FileAccessDescriptor checked = require(descriptor, "write");
        MultipartUpload upload = accessor(checked).beginMultipart(
                location(checked), checked.path(), contentType);
        var active = new FileMultipartSessions.ActiveUpload(upload, checked,
                Math.addExact(clock.getAsLong(), MULTIPART_SESSION_MILLIS));
        multipartUploads.put(active);
        return active;
    }

    UploadedPart uploadPart(FileAccessDescriptor descriptor, String uploadId, int partNumber,
            long length, InputStream body) throws IOException {
        return operations.call(() -> {
            var admitted = requireUpload(descriptor, uploadId);
            if (length <= 0 || length > MULTIPART_PART_SIZE) {
                throw new PangrovaException(PangrovaErrorCode.FILE_LIMIT_EXCEEDED,
                        "Multipart part must declare a positive length within the advertised part size");
            }
            try (var ignored = multipartIngress.reserve(descriptor.tenantId())) {
                var exact = new FileUploadBody(body, length, () -> requireUploadActive(descriptor, admitted));
                return accessor(descriptor).uploadPart(admitted.upload(), partNumber, exact, length);
            }
        });
    }

    FileStat completeMultipart(FileAccessDescriptor descriptor, String uploadId,
            List<UploadedPart> parts) {
        return operations.call(() -> {
            MultipartUpload upload = requireUpload(descriptor, uploadId).upload();
            FileStat stat = accessor(descriptor).completeMultipart(upload, parts);
            forget(uploadId, upload.uploadId());
            completed(descriptor, AuditEventType.FILE_UPLOADED, 0);
            return stat;
        });
    }

    void abortMultipart(FileAccessDescriptor descriptor, String uploadId) {
        operations.run(() -> {
            MultipartUpload upload = requireUpload(descriptor, uploadId).upload();
            accessor(descriptor).abortMultipart(upload);
            forget(uploadId, upload.uploadId());
        });
    }

    /**
     * Resolves the session opened for this exact space and path. The descriptor
     * is verified on every call; a session token alone cannot authorize a transfer.
     * Fresh write grants can resume the session until its independent absolute expiry.
     *
     * <p>The client normally sends a signed session token, so a part upload,
     * completion, or abort may land on any Worker in the cluster. Tokens are
     * bound to the space root and path, which is what stops a retarget. Raw
     * provider ids are accepted only from the Worker that opened the session.</p>
     */
    private FileMultipartSessions.ActiveUpload requireUpload(FileAccessDescriptor descriptor, String uploadId) {
        FileAccessDescriptor checked = require(descriptor, "write");
        var signed = signedUpload(uploadId, checked);
        if (signed != null) {
            requireUploadActive(checked, signed);
            return signed;
        }
        FileMultipartSessions.ActiveUpload active = uploadId == null ? null : multipartUploads.get(uploadId);
        if (active == null) {
            throw new PangrovaException(PangrovaErrorCode.FILE_UPLOAD_STATE_INVALID,
                    "Unknown or already finished multipart upload");
        }
        MultipartUpload upload = active.upload();
        requireUploadActive(checked, active);
        if (!sessionPayload(active.authority(), upload.uploadId(), active.expiresAt())
                .equals(sessionPayload(checked, upload.uploadId(), active.expiresAt()))) {
            throw new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                    "Multipart upload belongs to a different space or path");
        }
        return active;
    }

    private void requireUploadActive(FileAccessDescriptor grant, FileMultipartSessions.ActiveUpload original) {
        long now = clock.getAsLong();
        grant.requireUnexpired(now);
        if (original.expiresAt() <= now) {
            throw new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                    "Multipart upload session has expired");
        }
    }

    /** Binds a provider upload, exact storage scope and absolute session lifetime. */
    private String sessionToken(FileAccessDescriptor descriptor, String providerUploadId, long expiresAt) {
        String encoded = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(providerUploadId.getBytes(StandardCharsets.UTF_8));
        return encoded + '.' + expiresAt + '.' + FileAccessSignature.sign(signingSecret,
                sessionPayload(descriptor, providerUploadId, expiresAt));
    }

    /** Returns only authenticated session identities; old or malformed tokens cannot reach storage. */
    private FileMultipartSessions.ActiveUpload signedUpload(String uploadId, FileAccessDescriptor descriptor) {
        if (uploadId == null || uploadId.length() > MAX_SESSION_TOKEN_LENGTH) {
            return null;
        }
        String[] fields = uploadId.split("\\.", -1);
        if (fields.length != 3) {
            return null;
        }
        String providerId;
        long expiresAt;
        try {
            providerId = new String(Base64.getUrlDecoder().decode(fields[0]), StandardCharsets.UTF_8);
            expiresAt = Long.parseLong(fields[1]);
            if (providerId.isEmpty() || !Long.toString(expiresAt).equals(fields[1])) return null;
        } catch (IllegalArgumentException malformed) {
            return null;
        }
        try {
            FileAccessSignature.requireValid(signingSecret,
                    sessionPayload(descriptor, providerId, expiresAt), fields[2]);
        } catch (PangrovaException tamperedOrRetargeted) {
            return null;
        }
        return new FileMultipartSessions.ActiveUpload(
                new MultipartUpload(providerId, location(descriptor), descriptor.path()), descriptor, expiresAt);
    }

    private String sessionPayload(FileAccessDescriptor descriptor, String providerUploadId, long expiresAt) {
        try {
            // JSON frames every field, including profile identity, bucket, endpoint and path;
            // newline concatenation would permit ambiguous scope boundaries.
            return "multipart-v3:" + mapper.writeValueAsString(List.of(descriptor.profile(),
                    descriptor.baseKey(), descriptor.path(), descriptor.spaceId(), descriptor.subject(),
                    descriptor.tenantId(), descriptor.profileIncarnationId(), descriptor.profileRevision(),
                    providerUploadId, expiresAt));
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalStateException("Multipart scope cannot be serialized", failure);
        }
    }

    /** One ordinary bounded maintenance cycle, also used by deterministic lifecycle tests. */
    FileMultipartSessions.CleanupResult cleanupExpiredMultipartUploads() {
        return multipartUploads.cleanupExpired();
    }

    private void forget(String... uploadIds) {
        for (String uploadId : uploadIds) {
            if (uploadId == null) {
                continue;
            }
            multipartUploads.forget(uploadId);
        }
    }

    /** Reports confirmed provider operations and completed HTTP writes after their commit boundary. */
    private void completed(FileAccessDescriptor grant, AuditEventType type, long bytesRead) {
        var event = new AuditEvent(UUID.randomUUID().toString(), type,
                java.time.Instant.ofEpochMilli(clock.getAsLong()), grant.subject(),
                null, null, null, null, null, null, null, List.of(), true, null, 0, 0, bytesRead,
                Map.of("tenant_id", grant.tenantId(), "space_id", grant.spaceId(), "path", grant.path(),
                        "grant_operation", grant.operation(), "storage_profile", grant.profileName()));
        try {
            audit.write(event);
        } catch (RuntimeException failure) {
            LOG.error("event=file_audit_write_failed eventId={} eventType={} failureType={}",
                    event.eventId(), type, failure.getClass().getSimpleName());
        }
    }

    private FileAccessDescriptor require(FileAccessDescriptor descriptor, String operation) {
        FileAccessDescriptor checked = descriptor.requireUnexpired(clock.getAsLong());
        if (!operation.equals(checked.operation())) {
            throw new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                    "File access descriptor allows '" + checked.operation()
                            + "', not '" + operation + "'");
        }
        return checked;
    }

    private ObjectStoreAccessor accessor(FileAccessDescriptor descriptor) {
        return accessors.accessor(descriptor.profile());
    }

    private static ObjectLocation location(FileAccessDescriptor descriptor) {
        return new ObjectLocation(descriptor.profile(), descriptor.baseKey());
    }

    /** Verifies the signature before parsing, so unsigned input never reaches storage. */
    FileAccessDescriptor verified(String encoded, String signature) {
        FileAccessSignature.requireValid(signingSecret, encoded, signature);
        return decode(encoded);
    }

    FileAccessDescriptor decode(String encoded) {
        if (encoded == null || encoded.isBlank()) {
            throw new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                    "File access descriptor is required");
        }
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(encoded);
            return mapper.readValue(decoded, FileAccessDescriptor.class);
        } catch (IOException | IllegalArgumentException failure) {
            throw new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                    "File access descriptor is not valid", failure);
        }
    }

    /** Listing request body; the descriptor path is the prefix. */
    public record ListRequest(String descriptor, String signature, String pageToken,
            int pageSize) {
    }

    /** Multipart begin request; {@code contentType} may be null. */
    public record BeginMultipartRequest(String descriptor, String signature,
            String contentType) {
    }

    /** Multipart session handed back to the client for part uploads. */
    public record MultipartSession(String uploadId, String descriptor, String signature,
            long partSize, long expiresAtEpochMillis) {
    }

    /** Multipart completion request with the provider ETags of each part. */
    public record CompleteMultipartRequest(String descriptor, String signature, String uploadId,
            List<MultipartPart> parts) {
        public CompleteMultipartRequest {
            parts = List.copyOf(java.util.Objects.requireNonNull(parts, "parts"));
        }
    }

    /** One accepted part as reported by the client. */
    public record MultipartPart(int partNumber, String etag, long size) {
    }

    /** Signed-URL request; {@code read=false} asks for an upload URL. */
    public record PresignRequest(String descriptor, String signature, boolean read,
            long ttlSeconds) {
    }

    /** Signed URL and its admitted provider-reported expiry bound. */
    public record PresignedUrl(String url, long expiresAtEpochMillis) {
        /** Omits bearer credentials from diagnostics. */
        @Override public String toString() {
            return "PresignedUrl[expiresAtEpochMillis=" + expiresAtEpochMillis + "]";
        }
    }

    /** One resolved range with metadata sized to the returned window. */
    public record RangeRead(FileStat stat, InputStream stream, boolean partial,
            long totalSize, long offset) {
    }
}
