package org.pangrova.filesystem.s3.object;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import org.pangrova.filesystem.s3.transfer.S3ReservedEncryption;

import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.ExactObjectReclaimVerifier;
import org.pangrova.filesystem.api.object.ExactUploadStream;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartPartManifest;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.PresignedObjectUrl;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.object.enums.ExactDeleteFailure;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.transfer.S3MutationOutcome;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ObjectLockEventHold;
import software.amazon.awssdk.services.s3.model.ObjectLockMode;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PutObjectPresignRequest;

/**
 * S3-compatible implementation of the file-plane transfer layer.
 *
 * <p>Range reads first pin the current version with a HEAD, then request that
 * exact version so two plans never splice different object versions. Write
 * receipts likewise pin the provider's acknowledged version. ETags remain
 * provider identity evidence and are never inferred to be content MD5.</p>
 */
public final class S3ObjectStoreAccessor implements ObjectStoreAccessor {
    private static final long RESERVED_PUT_LIMIT = 5L * 1024 * 1024 * 1024;
    private static final int HTTP_OK = 200;
    private static final int HTTP_NO_CONTENT = 204;
    private static final int HTTP_PARTIAL_CONTENT = 206;
    private static final Pattern CONTENT_RANGE = Pattern.compile(
            "bytes ([0-9]+)-([0-9]+)/([0-9]+)", Pattern.CASE_INSENSITIVE);

    private static final int NOT_FOUND = 404;
    private static final int PRECONDITION_FAILED = 412;

    private final S3Client client;
    private final S3ObjectMultipartTransfer multipart;
    private final S3Presigner presigner;
    private final java.util.Set<String> conditionalDeleteEndpoints;
    private final java.util.function.Supplier<S3Client> conditionalCreateClient;
    private final StorageProfile exactProfile;
    private final java.util.Set<String> conditionalCreateEndpoints;

    public S3ObjectStoreAccessor(S3Client client) {
        this(client, null);
    }

    /**
     * Borrows the owner's thread-safe SDK client and optional presigner; the owner closes them.
     * Without a presigner, {@code presign} stays unavailable.
     */
    public S3ObjectStoreAccessor(S3Client client, S3Presigner presigner) {
        this(client, presigner, java.util.Set.of());
    }

    /**
     * Borrows SDK resources and installs exact custom endpoints qualified to enforce conditional DELETE.
     * Other custom endpoints can delete only immutable version IDs; an If-Match header alone is not proof.
     */
    public S3ObjectStoreAccessor(S3Client client, S3Presigner presigner,
            java.util.Set<String> conditionalDeleteEndpoints) {
        this(client, presigner, conditionalDeleteEndpoints, null, java.util.Set.of(), null);
    }

    S3ObjectStoreAccessor(S3Client client, S3Presigner presigner,
            java.util.Set<String> conditionalDeleteEndpoints,
            java.util.function.Supplier<S3Client> conditionalCreateClient,
            java.util.Set<String> conditionalCreateEndpoints, StorageProfile exactProfile) {
        this.client = java.util.Objects.requireNonNull(client, "client");
        this.multipart = new S3ObjectMultipartTransfer(client);
        this.presigner = presigner;
        this.conditionalDeleteEndpoints = java.util.Set.copyOf(conditionalDeleteEndpoints);
        this.conditionalCreateClient = conditionalCreateClient;
        this.conditionalCreateEndpoints = java.util.Set.copyOf(conditionalCreateEndpoints);
        this.exactProfile = exactProfile;
    }

    /**
     * Borrows an explicitly scoped SDK client for adapter integration. The owner
     * must configure transport and credentials; normal consumers use the provider SPI.
     */
    public static S3ObjectStoreAccessor forScopedClient(S3Client client, StorageProfile profile) {
        var config = client.serviceClientConfiguration();
        if (profile.type() != StorageType.S3 || profile.region().isBlank() || profile.endpoint().isBlank()
                || !profile.region().equals(config.region().id())
                || !java.util.Optional.of(java.net.URI.create(profile.endpoint())).equals(config.endpointOverride())) {
            throw new IllegalArgumentException("Borrowed SDK client differs from its exact S3 route");
        }
        return new S3ObjectStoreAccessor(client, null, java.util.Set.of(), null, java.util.Set.of(), profile);
    }

    @Override
    public PresignedObjectUrl presign(ObjectLocation location, String path, java.time.Duration ttl,
            boolean read) {
        requireProfile(location);
        if (location.profile().expectedBucketOwner() != null) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Signed URL does not carry the required S3 bucket owner header");
        }
        if (presigner == null) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "S3 signed URLs are not enabled by this owner");
        }
        if (ttl == null || ttl.isZero() || ttl.isNegative()) {
            throw new PangrovaException(PangrovaErrorCode.VALIDATION_INVALID_ARGUMENT,
                    "Signed URL lifetime must be positive");
        }
        String key = location.key(path);
        String bucket = location.profile().bucket();
        try {
            var signed = read
                    ? presigner.presignGetObject(GetObjectPresignRequest.builder()
                        .signatureDuration(ttl)
                        .getObjectRequest(request -> request.bucket(bucket).key(key))
                        .build())
                    : presigner.presignPutObject(PutObjectPresignRequest.builder()
                    .signatureDuration(ttl)
                    .putObjectRequest(request -> request.bucket(bucket).key(key))
                    .build());
            return new PresignedObjectUrl(signed.url().toString(), signed.expiration().toEpochMilli());
        } catch (SdkException failure) {
            throw storageFailure("Failed to sign a URL for '" + path + "'", failure);
        }
    }

    @Override
    public StorageType storageType() {
        return StorageType.S3;
    }

    @Override
    public FileStat head(ObjectLocation location, String path) {
        String key = location.key(path);
        return stat(path, headObject(location, key));
    }

    @Override
    public InputStream openRange(ObjectLocation location, String path, long offset, long length,
            String expectedVersion) throws IOException {
        String key = location.key(path);
        HeadObjectResponse pinned = headObject(location, key);
        FileStat current = stat(path, pinned);
        if (expectedVersion != null && !expectedVersion.equals(current.providerVersion())) {
            throw precondition("Version precondition failed for '" + path + "'");
        }
        return openPinnedRange(location, current, offset, length);
    }

    private InputStream openPinnedRange(ObjectLocation location, FileStat current, long offset, long length)
            throws IOException {
        return openPinnedRange(location, new RangeIdentity(current.path(), current.size(),
                current.immutableVersionId(), current.etag()), offset, length, false);
    }

    @Override
    public boolean supportsExactVersionReads() { return exactProfile != null; }

    @Override
    public boolean supportsReservedPut(ObjectLocation location) {
        if (exactProfile == null || !exactProfile.equals(location.profile())) return false;
        return S3ReservedEncryption.from(exactProfile).supported();
    }

    private boolean matchesProfile(ObjectLocation location) {
        return location.profile().type() == StorageType.S3
                && (exactProfile == null || exactProfile.equals(location.profile()));
    }

    private void requireProfile(ObjectLocation location) {
        if (!matchesProfile(location)) {
            throw precondition("S3 operation differs from the accessor storage profile");
        }
    }

    private void requireExactProfile(ObjectLocation location) {
        if (!supportsExactVersionReads() || !exactProfile.equals(location.profile())) {
            throw precondition("S3 revision requires its own scoped storage accessor");
        }
    }

    @Override
    public ExactObjectRevision headExactVersion(ObjectLocation location, String path) {
        requireExactProfile(location);
        return ObjectStoreAccessor.super.headExactVersion(location, path);
    }

    @Override
    public FileStat statRevision(ObjectLocation location, ExactObjectRevision receipt) {
        return statExactRevision(location, receipt, false);
    }

    private FileStat statExactRevision(ObjectLocation location, ExactObjectRevision receipt,
            boolean verifyEncryption) {
        var exact = headRevision(location, receipt);
        if (verifyEncryption) requireReservedEncryption(location.profile(), exact.response());
        return exact.stat();
    }

    @Override
    public Instant requireImmutableRetentionThrough(ObjectLocation location, ExactObjectRevision receipt,
            Instant through) {
        Objects.requireNonNull(through, "Original immutable retention horizon");
        return requireFixedRetention(headRevision(location, receipt).response(), through);
    }

    @Override
    public Instant requireImmutableRetentionThrough(ObjectLocation location, ExactObjectRevision receipt,
            Instant through, Duration maxIo) {
        Objects.requireNonNull(through, "Original immutable retention horizon");
        return requireFixedRetention(headRevision(location, receipt, requireIoBudget(maxIo)).response(), through);
    }

    @Override
    public DefaultComplianceRetention requireDefaultComplianceRetention(ObjectLocation location,
            Instant requiredThrough, Duration maxIo) {
        requireComplianceBucketOwner(location);
        Objects.requireNonNull(requiredThrough, "Original required retention");
        long started = System.nanoTime();
        requireIoBudget(maxIo);
        Instant observed = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        requireVersionedBucket(location, remainingIo(started, maxIo));
        try {
            var response = client.getObjectLockConfiguration(request -> request
                    .bucket(location.profile().bucket()).expectedBucketOwner(location.profile().expectedBucketOwner())
                    .overrideConfiguration(config -> exactIo(config, remainingIo(started, maxIo))));
            var lock = response.objectLockConfiguration();
            var rule = lock == null ? null : lock.rule();
            var retained = rule == null ? null : rule.defaultRetention();
            if (response.sdkHttpResponse().statusCode() != HTTP_OK || lock == null
                    || lock.objectLockEnabled() != software.amazon.awssdk.services.s3.model.ObjectLockEnabled.ENABLED
                    || retained == null
                    || retained.mode() != software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode.COMPLIANCE
                    || retained.defaultEventHold() != null) {
                throw precondition("Original S3 bucket has no fixed COMPLIANCE default");
            }
            var proof = DefaultComplianceRetention.fixed(observed, retained.days(), retained.years(), requiredThrough);
            remainingIo(started, maxIo);
            return proof;
        } catch (SdkException | IllegalArgumentException | java.time.DateTimeException | ArithmeticException failure) {
            throw storageFailure("Original S3 default COMPLIANCE retention unavailable", failure);
        }
    }

    @Override
    public Instant extendImmutableRetentionThrough(ObjectLocation location, ExactObjectRevision receipt,
            Instant priorRequiredThrough, Instant requiredThrough, Duration maxIo) {
        Objects.requireNonNull(priorRequiredThrough, "Original fixed retention commitment");
        Objects.requireNonNull(requiredThrough, "New fixed retention commitment");
        if (!requiredThrough.isAfter(priorRequiredThrough)) {
            throw new IllegalArgumentException("Immutable retention extension must advance original horizon");
        }
        long started = System.nanoTime();
        requireIoBudget(maxIo);
        var prior = headRevision(location, receipt, remainingIo(started, maxIo));
        requireReservedEncryption(location.profile(), prior.response());
        Instant retained = requireFixedRetention(prior.response(), priorRequiredThrough);
        if (!retained.isAfter(Instant.now())) {
            throw precondition("Exact original S3 compliance retention is no longer active");
        }
        if (!retained.isBefore(requiredThrough)) {
            remainingIo(started, maxIo);
            return retained;
        }
        try {
            var result = client.putObjectRetention(
                    software.amazon.awssdk.services.s3.model.PutObjectRetentionRequest.builder()
                            .bucket(location.profile().bucket())
                            .expectedBucketOwner(location.profile().expectedBucketOwner())
                            .key(receipt.objectKey()).versionId(receipt.versionId())
                            .retention(software.amazon.awssdk.services.s3.model.ObjectLockRetention.builder()
                                    .mode(software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode.COMPLIANCE)
                                    .retainUntilDate(requiredThrough).build())
                            .overrideConfiguration(config -> exactIo(config, remainingIo(started, maxIo))).build());
            if (result.sdkHttpResponse().statusCode() != HTTP_OK) {
                throw precondition("Exact original S3 retention extension acknowledgement unavailable");
            }
            var observed = headRevision(location, receipt, remainingIo(started, maxIo));
            requireReservedEncryption(location.profile(), observed.response());
            Instant readback = requireFixedRetention(observed.response(), requiredThrough);
            if (readback.isBefore(retained)) throw precondition("Exact original S3 retention regressed");
            remainingIo(started, maxIo);
            return readback;
        } catch (S3Exception failure) {
            throw translate("Original exact S3 retention extension outcome unavailable", failure);
        } catch (SdkException failure) {
            throw storageFailure("Original exact S3 retention extension outcome unavailable", failure);
        }
    }

    private static Instant requireFixedRetention(HeadObjectResponse response, Instant through) {
        var retained = response.objectLockRetainUntilDate();
        var eventHold = response.objectLockEventHold();
        // An active event hold reports a computed (moving) date, not a fixed date.
        // Compliance evidence must be for the actual version even with no mutable bucket default.
        if (response.sdkHttpResponse().statusCode() != HTTP_OK
                || response.objectLockMode() != ObjectLockMode.COMPLIANCE
                || (eventHold != null && eventHold != ObjectLockEventHold.OFF)
                || response.objectLockEventHoldDurationDays() != null
                || response.objectLockEventHoldDurationYears() != null
                || retained == null || retained.isBefore(through)) {
            throw precondition("Exact S3 revision has no fixed compliance retention through the original horizon");
        }
        return retained;
    }

    private void requireComplianceBucketOwner(ObjectLocation location) {
        requireExactProfile(location);
        if (location.profile().expectedBucketOwner() == null) {
            throw precondition("Fixed S3 backup retention requires its explicitly configured bucket owner");
        }
    }

    private record ExactHead(FileStat stat, HeadObjectResponse response) {}

    private ExactHead headRevision(ObjectLocation location, ExactObjectRevision receipt) {
        return headRevision(location, receipt, null);
    }

    private ExactHead headRevision(ObjectLocation location, ExactObjectRevision receipt, Duration maxIo) {
        requireExactProfile(location);
        String path = location.requireRevisionPath(storageType(), receipt);
        try {
            var response = client.headObject(HeadObjectRequest.builder()
                    .bucket(location.profile().bucket()).expectedBucketOwner(location.profile().expectedBucketOwner())
                    .key(location.key(path))
                    .versionId(receipt.versionId())
                    .overrideConfiguration(config -> exactIo(config, maxIo)).build());
            var observed = stat(path, response);
            if (Boolean.TRUE.equals(response.deleteMarker())
                    || !receipt.versionId().equals(observed.immutableVersionId())
                    || observed.size() != receipt.sizeBytes()) {
                throw precondition("Exact S3 revision identity or size changed");
            }
            return new ExactHead(observed, response);
        } catch (S3Exception failure) {
            throw translate("Failed to stat exact S3 revision", failure);
        } catch (SdkException failure) {
            throw storageFailure("Failed to stat exact S3 revision", failure);
        }
    }

    @Override
    public FileStat statReservedRevision(ObjectLocation location, ExactObjectRevision receipt) {
        return statExactRevision(location, receipt, true);
    }

    @Override
    public FileStat statReservedRevision(ObjectLocation location, ExactObjectRevision receipt, Duration maxIo) {
        var exact = headRevision(location, receipt, requireIoBudget(maxIo));
        requireReservedEncryption(location.profile(), exact.response());
        return exact.stat();
    }

    @Override
    public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision receipt,
            long offset, long length) throws IOException {
        requireExactProfile(location);
        String path = location.requireRevisionPath(storageType(), receipt);
        return openPinnedRange(location, new RangeIdentity(path, receipt.sizeBytes(), receipt.versionId(), null),
                offset, length, true);
    }

    @Override
    public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision receipt,
            long offset, long length, Duration maxOpenIo) throws IOException {
        requireExactProfile(location);
        String path = location.requireRevisionPath(storageType(), receipt);
        return openPinnedRange(location, new RangeIdentity(path, receipt.sizeBytes(), receipt.versionId(), null),
                offset, length, true, requireIoBudget(maxOpenIo));
    }

    private static Duration requireIoBudget(Duration budget) {
        if (budget == null || budget.isNegative() || budget.isZero()) {
            throw new IllegalArgumentException("Exact S3 provider call requires a positive budget");
        }
        return budget;
    }

    private static void exactIo(software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration.Builder config,
            Duration maxIo) {
        singleAttempt(config);
        if (maxIo != null) config.apiCallTimeout(maxIo).apiCallAttemptTimeout(maxIo);
    }

    static void singleAttempt(software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration.Builder config) {
        config.addPlugin(owner -> owner.overrideConfiguration(owner.overrideConfiguration().toBuilder()
                .retryStrategy(software.amazon.awssdk.retries.StandardRetryStrategy.builder().maxAttempts(1).build())
                .build()));
    }

    // Legacy current-object reads may use an ETag; historical receipt reads never do.
    private record RangeIdentity(String path, long size, String versionId, String etag) {}

    private InputStream openPinnedRange(ObjectLocation location, RangeIdentity current,
            long offset, long length, boolean exactReceipt) throws IOException {
        return openPinnedRange(location, current, offset, length, exactReceipt, null);
    }

    private InputStream openPinnedRange(ObjectLocation location, RangeIdentity current,
            long offset, long length, boolean exactReceipt, Duration maxOpenIo) throws IOException {
        String path = current.path();
        String key = location.key(path);
        long expectedLength = checkedRangeLength(current, offset, length);
        if (expectedLength == 0) return InputStream.nullInputStream();
        long end = offset + expectedLength - 1;
        var request = GetObjectRequest.builder().bucket(location.profile().bucket())
                .expectedBucketOwner(location.profile().expectedBucketOwner()).key(key)
                .range("bytes=" + offset + "-" + end);
        if (current.versionId() != null) {
            request.versionId(current.versionId());
        } else if (current.etag() != null && !current.etag().isBlank()) {
            request.ifMatch(current.etag());
        } else {
            throw precondition("S3 byte range requires an immutable version or ETag");
        }
        if (exactReceipt) request.overrideConfiguration(config -> exactIo(config, maxOpenIo));
        try {
            ResponseInputStream<GetObjectResponse> stream = client.getObject(request.build());
            try {
                if (exactReceipt && stream.response().sdkHttpResponse().statusCode() != HTTP_PARTIAL_CONTENT) {
                    throw precondition("Exact S3 response was not partial content");
                }
                verifyRangeResponse(stream, current, offset, end, expectedLength);
                return new ExactObjectReadStream(stream, stream::abort, expectedLength);
            } catch (RuntimeException | Error failure) {
                abortOnFailure(stream, failure);
                throw failure;
            }
        } catch (S3Exception failure) {
            throw translate("Failed to read '" + path + "'", failure);
        } catch (SdkException failure) {
            throw storageFailure("Failed to read '" + path + "'", failure);
        }
    }

    private static long checkedRangeLength(RangeIdentity current, long offset, long length) {
        if (offset < 0 || offset > current.size() || length < -1 || length > current.size() - offset) {
            throw new PangrovaException(PangrovaErrorCode.FILE_PATH_INVALID,
                    "Requested range is outside '" + current.path() + "'");
        }
        return length < 0 ? current.size() - offset : length;
    }

    private static void verifyRangeResponse(ResponseInputStream<GetObjectResponse> stream, RangeIdentity current,
            long offset, long end, long expectedLength) {
        GetObjectResponse response = stream.response();
        String versionId = current.versionId();
        if (Boolean.TRUE.equals(response.deleteMarker())
                || (versionId != null && !versionId.equals(response.versionId()))) {
            throw precondition("Object version changed while opening '" + current.path() + "'");
        }
        if (versionId == null && !current.etag().equals(response.eTag())) {
            throw precondition("Object ETag changed while opening '" + current.path() + "'");
        }
        if (!Long.valueOf(expectedLength).equals(response.contentLength())
                || !matchesRange(response.contentRange(), offset, end, current.size())) {
            throw precondition("Object response did not prove the requested byte window");
        }
    }

    private static boolean matchesRange(String header, long offset, long end, long size) {
        if (header == null) return false;
        var range = CONTENT_RANGE.matcher(header);
        if (!range.matches()) return false;
        try {
            return Long.parseLong(range.group(1)) == offset && Long.parseLong(range.group(2)) == end
                    && Long.parseLong(range.group(3)) == size;
        } catch (NumberFormatException invalid) {
            return false;
        }
    }

    @Override
    public boolean supportsExactConditionalCreate(ObjectLocation location) {
        return conditionalCreateClient != null && matchesProfile(location)
                && qualifiesConditionalCreate(location.profile(), conditionalCreateEndpoints);
    }

    static boolean qualifiesConditionalCreate(org.pangrova.filesystem.api.profile.StorageProfile profile,
            java.util.Set<String> qualifiedEndpoints) {
        if (profile.type() != StorageType.S3) return false;
        return S3ClientRoutes.isStandardAwsRoute(profile) || qualifiedEndpoints.contains(profile.endpoint());
    }

    @Override
    public java.util.Optional<FileStat> createIfAbsent(ObjectLocation location, String path,
            InputStream data, long size, String contentType) throws IOException {
        if (!supportsExactConditionalCreate(location)) {
            throw new UnsupportedOperationException("S3 endpoint lacks qualified immutable conditional create");
        }
        if (size < 0) throw new IllegalArgumentException("Conditional object size must be known");
        String key = location.key(path);
        var input = new ExactUploadStream(data, size);
        requireVersionedBucket(location);
        var request = PutObjectRequest.builder()
                .bucket(location.profile().bucket()).expectedBucketOwner(location.profile().expectedBucketOwner())
                .key(key).contentLength(size).ifNoneMatch("*");
        if (contentType != null && !contentType.isBlank()) request.contentType(contentType);
        PutObjectResponse response;
        try {
            // The owner supplies a dedicated no-retry client. A lost response
            // must not turn a replay's 412 into a false first-attempt conflict.
            response = conditionalCreateClient.get().putObject(
                    request.build(), RequestBody.fromInputStream(input, size));
            input.requireConsumed();
        } catch (S3Exception failure) {
            if (failure.statusCode() == PRECONDITION_FAILED) return java.util.Optional.empty();
            throw storageFailure("S3 conditional creation is unacknowledged", failure);
        } catch (SdkException failure) {
            throw storageFailure("S3 conditional creation is unacknowledged", failure);
        }
        if (realVersionId(response.versionId()) == null) {
            throw storageFailure("S3 conditional creation returned no immutable version", null);
        }
        var result = committedStat(location, path, response.versionId(), response.eTag(), size);
        if (result.size() != size || result.immutableVersionId() == null) {
            throw storageFailure("S3 conditional creation did not prove the acknowledged version and length", null);
        }
        return java.util.Optional.of(result);
    }

    private void requireVersionedBucket(ObjectLocation location) {
        requireVersionedBucket(location, null);
    }

    private void requireVersionedBucket(ObjectLocation location, Duration maxIo) {
        try {
            var versioning = client.getBucketVersioning(request -> {
                request.bucket(location.profile().bucket())
                        .expectedBucketOwner(location.profile().expectedBucketOwner());
                if (maxIo != null) request.overrideConfiguration(config -> exactIo(config, maxIo));
            });
            if (versioning.status() != software.amazon.awssdk.services.s3.model.BucketVersioningStatus.ENABLED) {
                throw storageFailure("Exact S3 writes require enabled bucket versioning", null);
            }
        } catch (SdkException failure) {
            throw storageFailure("S3 versioning status unavailable", failure);
        }
    }

    @Override
    public ExactObjectRevision.Target requireReservedPutTarget(ObjectLocation location, String path, long size) {
        requireExactProfile(location);
        if (size > RESERVED_PUT_LIMIT) {
            throw new IllegalArgumentException("Reservation-addressed S3 objects require a single PUT");
        }
        requireUploadSize(path, size);
        var target = location.exactTarget(path, size);
        if (!supportsReservedPut(location)) {
            throw new IllegalArgumentException("Unsupported reserved S3 PUT encryption policy");
        }
        return target;
    }

    @Override
    public ExactObjectRevision putReservedRevision(ObjectLocation location, String path, InputStream data,
            long size, String contentType) throws IOException {
        return putReservedRevisionWithin(location, path, data, size, contentType, null, null);
    }

    @Override
    public ExactObjectRevision putReservedRevision(ObjectLocation location, String path, InputStream data,
            long size, String contentType, Duration maxIo) throws IOException {
        return putReservedRevisionWithin(location, path, data, size, contentType, requireIoBudget(maxIo), null);
    }

    @Override
    public ExactObjectRevision putReservedComplianceRevision(ObjectLocation location, String path, InputStream data,
            long size, String contentType, Instant retainThrough, Duration maxIo) throws IOException {
        requireComplianceBucketOwner(location);
        Objects.requireNonNull(retainThrough, "Original fixed retention");
        if (!retainThrough.isAfter(Instant.now())) throw new IllegalArgumentException("Expired retained PUT horizon");
        return putReservedRevisionWithin(location, path, data, size, contentType,
                requireIoBudget(maxIo), retainThrough);
    }

    private ExactObjectRevision putReservedRevisionWithin(ObjectLocation location, String path, InputStream data,
            long size, String contentType, Duration maxIo, Instant retainThrough) throws IOException {
        long started = System.nanoTime();
        var target = requireReservedPutTarget(location, path, size);
        var input = new ExactUploadStream(data, target.sizeBytes());
        var request = putRequest(location.profile(), target.objectKey(), target.sizeBytes(), contentType);
        S3ReservedEncryption.from(location.profile()).apply(request::serverSideEncryption, request::ssekmsKeyId);
        if (retainThrough != null) {
            request.objectLockMode(ObjectLockMode.COMPLIANCE).objectLockRetainUntilDate(retainThrough)
                    .checksumAlgorithm(software.amazon.awssdk.services.s3.model.ChecksumAlgorithm.SHA256);
        }
        requireVersionedBucket(location, remainingIo(started, maxIo));
        request.overrideConfiguration(config -> exactIo(config, remainingIo(started, maxIo)));
        try {
            var result = client.putObject(request.build(), RequestBody.fromInputStream(input, target.sizeBytes()));
            input.requireConsumed();
            String version = realVersionId(result.versionId());
            if (result.sdkHttpResponse().statusCode() != HTTP_OK || version == null) {
                throw precondition("Reserved S3 PUT returned no immutable authored version");
            }
            remainingIo(started, maxIo);
            return target.acknowledged(version);
        } catch (SdkException failure) {
            throw storageFailure("Reserved S3 PUT lacks an acknowledged revision for '" + path + "'", failure);
        }
    }

    private static Duration remainingIo(long started, Duration budget) {
        if (budget == null) return null;
        long remaining = budget.toNanos() - (System.nanoTime() - started);
        if (remaining <= 0) throw storageFailure("Reserved S3 provider deadline expired", null);
        return Duration.ofNanos(remaining);
    }

    private static void requireReservedEncryption(StorageProfile profile, HeadObjectResponse response) {
        if (!S3ReservedEncryption.from(profile).matches(response.serverSideEncryptionAsString(),
                response.ssekmsKeyId())) {
            throw precondition("Exact S3 revision does not prove the configured encryption policy");
        }
    }

    private static void requireUploadSize(String path, long size) {
        if (size < 0) {
            throw new PangrovaException(PangrovaErrorCode.FILE_LIMIT_EXCEEDED,
                    "Upload size must be known before writing '" + path + "'");
        }
    }

    private static PutObjectRequest.Builder putRequest(StorageProfile profile, String key, long size,
            String contentType) {
        var request = PutObjectRequest.builder().bucket(profile.bucket())
                .expectedBucketOwner(profile.expectedBucketOwner()).key(key).contentLength(size);
        if (contentType != null && !contentType.isBlank()) request.contentType(contentType);
        return request;
    }

    @Override
    public FileStat put(ObjectLocation location, String path, InputStream data, long size,
            String contentType) throws IOException {
        requireProfile(location);
        requireUploadSize(path, size);
        var input = new ExactUploadStream(data, size);
        var request = putRequest(location.profile(), location.key(path), size, contentType)
                .overrideConfiguration(S3ObjectStoreAccessor::singleAttempt);
        PutObjectResponse response;
        try {
            // Borrowed input is a single bounded window, as in the multipart
            // path. A provider retry cannot rewind or consume its next object.
            response = client.putObject(request.build(), RequestBody.fromInputStream(input, size));
            input.requireConsumed();
        } catch (S3Exception failure) {
            throw translate("Failed to write '" + path + "'", failure);
        } catch (SdkException failure) {
            throw storageFailure("Failed to write '" + path + "'", failure);
        }
        return committedStat(location, path, response.versionId(), response.eTag(), size);
    }

    @Override
    public boolean supportsReservedMultipart(ObjectLocation location) {
        return supportsReservedPut(location) && S3ReservedEncryption.qualifiesManaged(location.profile());
    }

    @Override
    public ExactObjectRevision.Target requireReservedMultipartTarget(ObjectLocation location, String path,
            long sizeBytes) {
        requireExactProfile(location);
        ReservedMultipartUpload.requireSize(sizeBytes);
        if (!supportsReservedMultipart(location)) {
            throw new IllegalArgumentException("Reserved S3 multipart requires explicit owner and encryption");
        }
        return location.exactTarget(path, sizeBytes);
    }

    @Override
    public ReservedMultipartUpload beginReservedMultipart(ObjectLocation location, String path,
            long sizeBytes, String contentType) {
        var target = requireReservedMultipartTarget(location, path, sizeBytes);
        requireVersionedBucket(location);
        return multipart.beginReserved(location, path, target, contentType);
    }

    @Override
    public UploadedPart uploadReservedPart(ObjectLocation location, String path, ReservedMultipartUpload upload,
            int partNumber, InputStream data, long size) throws IOException {
        requireReservedMultipartTarget(location, path, upload.target().sizeBytes());
        var resolved = upload.resolve(location, path);
        MultipartPartManifest.requireReservedPart(upload, partNumber, size);
        return multipart.part(resolved, partNumber, data, size, true);
    }

    @Override
    public ExactObjectRevision completeReservedMultipart(ObjectLocation location, String path,
            ReservedMultipartUpload upload, List<UploadedPart> parts) {
        requireReservedMultipartTarget(location, path, upload.target().sizeBytes());
        var resolved = upload.resolve(location, path);
        var manifest = MultipartPartManifest.forReservedTarget(upload, parts);
        return multipart.completeReserved(resolved, upload, manifest);
    }

    @Override
    public MultipartUpload beginMultipart(ObjectLocation location, String path, String contentType) {
        requireProfile(location);
        return multipart.begin(location, path, contentType);
    }

    @Override
    public UploadedPart uploadPart(MultipartUpload upload, int partNumber, InputStream data, long size)
            throws IOException {
        requireProfile(upload.location());
        return multipart.part(upload, partNumber, data, size, false);
    }

    @Override
    public FileStat completeMultipart(MultipartUpload upload, List<UploadedPart> parts) {
        requireProfile(upload.location());
        var manifest = MultipartPartManifest.of(parts);
        var response = multipart.complete(upload, manifest, false);
        return committedStat(upload.location(), upload.path(), response.versionId(), response.eTag(),
                manifest.sizeBytes());
    }

    @Override
    public void abortMultipart(MultipartUpload upload) {
        requireProfile(upload.location());
        multipart.abort(upload);
    }

    @Override
    public FileListing list(ObjectLocation location, String prefix, String pageToken, int pageSize) {
        requireProfile(location);
        if (pageSize < 1) {
            throw new IllegalArgumentException("pageSize must be positive");
        }
        FileListing.requireToken(pageToken);
        String keyPrefix = location.key(prefix == null ? "" : prefix);
        String rawPrefix = keyPrefix;
        final String scopedPrefix = rawPrefix.isEmpty() || rawPrefix.endsWith("/")
                ? rawPrefix : rawPrefix + "/";
        try {
            ListObjectsV2Request.Builder request = ListObjectsV2Request.builder()
                    .bucket(location.profile().bucket())
                    .expectedBucketOwner(location.profile().expectedBucketOwner())
                    .prefix(scopedPrefix)
                    .maxKeys(pageSize);
            if (pageToken != null) {
                request.continuationToken(pageToken);
            }
            return validatedListing(location, scopedPrefix, pageSize, pageToken, client.listObjectsV2(request.build()));
        } catch (S3Exception failure) {
            throw translate("Failed to list '" + scopedPrefix + "'", failure);
        } catch (SdkException failure) {
            throw storageFailure("Failed to list '" + scopedPrefix + "'", failure);
        }
    }

    private static FileListing validatedListing(ObjectLocation location, String scopedPrefix, int pageSize,
            String previous, ListObjectsV2Response response) {
        if (response.contents().size() > pageSize) {
            throw storageFailure("S3 list exceeded its requested page size", null);
        }
        var files = new ArrayList<FileStat>();
        for (S3Object object : response.contents()) {
            if (!object.key().startsWith(scopedPrefix)) {
                throw storageFailure("S3 list returned an object outside its exact scope", null);
            }
            if (!object.key().endsWith("/")) {
                files.add(listing(location, object));
            }
        }
        return FileListing.providerPage(files, previous, response.isTruncated(), response.nextContinuationToken());
    }

    @Override
    public void delete(ObjectLocation location, String path, String expectedVersion) {
        String key = location.key(path);
        HeadObjectResponse pinned = headObject(location, key);
        FileStat current = stat(path, pinned);
        // ListObjectsV2 reports no version id, so a caller that listed the object
        // holds its ETag instead; both identify the same bytes.
        if (expectedVersion != null && !expectedVersion.equals(current.providerVersion())
                && !expectedVersion.equals(current.etag())) {
            throw precondition("Version precondition failed for '" + path + "'");
        }
        var request = DeleteObjectRequest.builder()
                .bucket(location.profile().bucket())
                .expectedBucketOwner(location.profile().expectedBucketOwner())
                .key(key);
        String versionId = realVersionId(pinned.versionId());
        if (versionId != null) {
            request.versionId(versionId);
        } else if (!location.profile().endpoint().isEmpty()
                && !conditionalDeleteEndpoints.contains(location.profile().endpoint())) {
            throw storageFailure("Mutable-version deletion requires a qualified conditional-delete endpoint", null);
        } else if (current.etag() != null && !current.etag().isBlank()) {
            // The pinned SDK models the condition and signs it in its normal
            // HTTP pipeline. Endpoint qualification remains mandatory.
            request.ifMatch(current.etag());
        } else {
            throw storageFailure("S3 returned no identity for conditional deletion of '" + path + "'", null);
        }
        try {
            client.deleteObject(request.build());
        } catch (S3Exception failure) {
            throw translate("Failed to delete '" + path + "'", failure);
        } catch (SdkException failure) {
            throw storageFailure("Failed to delete '" + path + "'", failure);
        }
    }

    @Override
    public void reclaimRevision(ObjectLocation location, ExactObjectRevision receipt, String sha256)
            throws IOException {
        reclaimRevisionWithEvidence(location, receipt, sha256);
    }

    @Override
    public ExactObjectReclaimEvidence reclaimRevisionWithEvidence(ObjectLocation location,
            ExactObjectRevision receipt, String sha256) throws IOException {
        return reclaimRevisionWithEvidence(location, receipt, sha256, () -> {});
    }

    @Override
    public ExactObjectReclaimEvidence reclaimRevisionWithEvidence(ObjectLocation location,
            ExactObjectRevision receipt, String sha256, Runnable requireOwner) throws IOException {
        var request = reclaimRequest(location, receipt, sha256);
        var absent = observeRevisionAbsence(request, receipt, sha256, requireOwner);
        if (absent.isPresent()) return absent.orElseThrow();
        try {
            var confirmed = ExactObjectReclaimVerifier.deleteAndConfirmAbsence(requireOwner,
                    () -> deleteVerifiedVersion(request), S3ObjectStoreAccessor::classifyDeleteFailure,
                    () -> confirmExactAbsence(request));
            return new ExactObjectReclaimEvidence(receipt, sha256, ExactObjectReclaimObservation.AFTER_DELETE_REQUEST,
                    confirmed);
        } catch (S3Exception failure) {
            throw translate("Failed to reclaim exact S3 storage generation", failure);
        } catch (SdkException failure) {
            throw storageFailure("Failed to reclaim exact S3 storage generation", failure);
        }
    }

    @Override
    public Optional<ExactObjectReclaimEvidence> observeRevisionAbsence(ObjectLocation location,
            ExactObjectRevision receipt, String sha256, Runnable requireOwner) throws IOException {
        return observeRevisionAbsence(reclaimRequest(location, receipt, sha256), receipt, sha256, requireOwner);
    }

    private GetObjectRequest reclaimRequest(ObjectLocation location, ExactObjectRevision receipt, String sha256) {
        requireExactProfile(location);
        location.requireRevisionPath(storageType(), receipt);
        if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(sha256)) {
            throw precondition("Exact S3 reclaim requires an immutable byte receipt");
        }
        return GetObjectRequest.builder().bucket(location.profile().bucket())
                .expectedBucketOwner(location.profile().expectedBucketOwner())
                .key(receipt.objectKey()).versionId(receipt.versionId())
                .overrideConfiguration(S3ObjectStoreAccessor::singleAttempt).build();
    }

    private Optional<ExactObjectReclaimEvidence> observeRevisionAbsence(GetObjectRequest request,
            ExactObjectRevision receipt, String sha256, Runnable requireOwner) throws IOException {
        ExactObjectReclaimVerifier.checkpoint(requireOwner);
        var absent = verifyOrObserveAbsence(request, receipt, sha256, requireOwner);
        ExactObjectReclaimVerifier.checkpoint(requireOwner);
        return absent.map(reason -> new ExactObjectReclaimEvidence(receipt, sha256,
                ExactObjectReclaimObservation.ALREADY_ABSENT, reason));
    }

    private void deleteVerifiedVersion(GetObjectRequest request) {
        var deleted = client.deleteObject(DeleteObjectRequest.builder().bucket(request.bucket())
                .expectedBucketOwner(request.expectedBucketOwner())
                .key(request.key()).versionId(request.versionId())
                .overrideConfiguration(S3ObjectStoreAccessor::singleAttempt).build());
        if (deleted.sdkHttpResponse().statusCode() != HTTP_NO_CONTENT || Boolean.TRUE.equals(deleted.deleteMarker())
                || (deleted.versionId() != null && !request.versionId().equals(deleted.versionId()))) {
            throw precondition("S3 delete did not acknowledge the requested data version");
        }
    }

    private static ExactDeleteFailure classifyDeleteFailure(RuntimeException failure) {
        if (failure instanceof S3Exception service && exactAbsenceReason(service).isPresent()) {
            return ExactDeleteFailure.EXACT_ABSENCE;
        }
        return failure instanceof SdkException sdk && S3MutationOutcome.isAmbiguous(sdk)
                ? ExactDeleteFailure.AMBIGUOUS : ExactDeleteFailure.TERMINAL;
    }

    private Optional<ExactObjectAbsenceReason> verifyOrObserveAbsence(GetObjectRequest request, ExactObjectRevision
            receipt,
            String sha256, Runnable requireOwner) throws IOException {
        // Only the initial exact GET may prove absence. Owner cancellation or an
        // error reading an already returned response cannot stand in for this observation.
        ResponseInputStream<GetObjectResponse> data;
        try {
            data = client.getObject(request);
        } catch (S3Exception failedRead) {
            var absent = exactAbsenceReason(failedRead);
            if (absent.isPresent()) return absent;
            throw translate("Failed to verify exact S3 storage generation", failedRead);
        } catch (SdkException failure) {
            throw storageFailure("Failed to verify exact S3 storage generation", failure);
        }
        var response = data.response();
        if (response.sdkHttpResponse().statusCode() != HTTP_OK || response.contentRange() != null
                || Boolean.TRUE.equals(response.deleteMarker())
                || !receipt.versionId().equals(realVersionId(response.versionId()))
                || !java.util.Objects.equals(response.contentLength(), receipt.sizeBytes())) {
            var failure = precondition("Exact S3 reclaim object version or size differs");
            abortOnFailure(data, failure);
            throw failure;
        }
        try (var stream = new ExactObjectReadStream(data, data::abort, receipt.sizeBytes())) {
            if (!ExactObjectReclaimVerifier.matches(stream, receipt.sizeBytes(), sha256, requireOwner)) {
                throw precondition("Exact S3 reclaim object checksum differs");
            }
        }
        return Optional.empty();
    }

    private ExactObjectAbsenceReason confirmExactAbsence(GetObjectRequest request) {
        // A HEAD 404 has no provider error body. Use the exact GET and abort immediately
        // if any object is returned; never consume the full object a second time.
        try {
            var data = client.getObject(request);
            data.abort();
            throw storageFailure("Exact S3 storage generation is still present after reclaim", null);
        } catch (S3Exception failure) {
            return exactAbsenceReason(failure).orElseThrow(() ->
                    translate("Failed to confirm exact S3 storage generation reclaim", failure));
        } catch (SdkException failure) {
            throw storageFailure("Failed to confirm exact S3 storage generation reclaim", failure);
        }
    }

    private static Optional<ExactObjectAbsenceReason> exactAbsenceReason(S3Exception failure) {
        if (failure.statusCode() != NOT_FOUND) {
            return Optional.empty();
        }
        var details = failure.awsErrorDetails();
        if (details == null || details.sdkHttpResponse() == null
                || details.sdkHttpResponse().firstMatchingHeader("x-amz-delete-marker")
                        .map("true"::equalsIgnoreCase).orElse(false)) {
            return Optional.empty();
        }
        // An exact GET must not acknowledge latest-key absence due to a delete marker.
        return ExactObjectAbsenceReason.fromProviderCode(details.errorCode());
    }

    private HeadObjectResponse headObject(ObjectLocation location, String key) {
        requireProfile(location);
        try {
            return client.headObject(HeadObjectRequest.builder()
                    .bucket(location.profile().bucket()).expectedBucketOwner(location.profile().expectedBucketOwner())
                    .key(key).build());
        } catch (S3Exception failure) {
            throw translate("Object not found: " + key, failure);
        } catch (SdkException failure) {
            throw storageFailure("Failed to stat '" + key + "'", failure);
        }
    }

    /** Reads the completed write's identity; a later writer's current HEAD is not its receipt. */
    private FileStat committedStat(ObjectLocation location, String path, String reportedVersion, String etag,
            long expectedSize) {
        String version = realVersionId(reportedVersion);
        if (version == null && (etag == null || etag.isBlank())) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "S3 committed the write but returned no object identity for '" + path + "'");
        }
        var request = HeadObjectRequest.builder().bucket(location.profile().bucket())
                .expectedBucketOwner(location.profile().expectedBucketOwner()).key(location.key(path));
        if (version != null) request.versionId(version);
        if (etag != null && !etag.isBlank()) request.ifMatch(etag);
        HeadObjectResponse metadata;
        try {
            metadata = client.headObject(request.build());
        } catch (SdkException failure) {
            // The provider already acknowledged the write. Metadata failure is not
            // rollback evidence and must not cause this method to replay the write.
            throw storageFailure("S3 committed the write but its metadata could not be verified for '"
                    + path + "'", failure);
        }
        if (!java.util.Objects.equals(version, realVersionId(metadata.versionId()))
                || (etag != null && !etag.isBlank() && !etag.equals(metadata.eTag()))
                || !java.util.Objects.equals(expectedSize, metadata.contentLength())
                || metadata.lastModified() == null) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "S3 committed the write but its returned identity could not be verified for '" + path + "'");
        }
        return stat(path, metadata);
    }

    private static FileStat stat(String path, HeadObjectResponse response) {
        Long size = response.contentLength();
        Instant modified = response.lastModified();
        if (size == null || modified == null) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "S3 returned incomplete metadata for '" + path + "'");
        }
        String etag = response.eTag();
        String version = realVersionId(response.versionId());
        // ETag shape does not prove content MD5: encryption, multipart and
        // compatible providers have different semantics. Keep checksum unknown.
        return new FileStat(path, size, modified, etag, response.contentType(),
                version != null ? version : etag, null, version);
    }

    private static FileStat listing(ObjectLocation location, S3Object object) {
        String key = object.key();
        String base = location.baseKey();
        if (!base.isEmpty() && !key.startsWith(base + "/")) {
            throw storageFailure("S3 list returned an object outside its warehouse", null);
        }
        String path = base.isEmpty() ? key : key.substring(base.length() + 1);
        if (!location.key(path).equals(key)) {
            throw storageFailure("S3 list returned an invalid object key", null);
        }
        // ListObjectsV2 does not report version ids, so the ETag is the only
        // provider identity available for recovery until a HEAD pins one.
        return new FileStat(path, object.size(), object.lastModified(), object.eTag(),
                null, object.eTag(), null);
    }

    private static String realVersionId(String versionId) {
        return versionId == null || versionId.isBlank() || "null".equals(versionId)
                ? null : versionId;
    }

    private static void abortOnFailure(ResponseInputStream<?> stream, Throwable failure) {
        try {
            stream.abort();
        } catch (RuntimeException | Error cleanup) {
            if (failure != cleanup) failure.addSuppressed(cleanup);
        }
    }

    static PangrovaException translate(String message, S3Exception failure) {
        if (failure.statusCode() == NOT_FOUND) {
            return new PangrovaException(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND, message, failure);
        }
        if (failure.statusCode() == PRECONDITION_FAILED) {
            return precondition(message);
        }
        return storageFailure(message, failure);
    }

    private static PangrovaException precondition(String message) {
        return new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED, message);
    }

    static PangrovaException storageFailure(String message, Throwable cause) {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE, message, cause);
    }
}
