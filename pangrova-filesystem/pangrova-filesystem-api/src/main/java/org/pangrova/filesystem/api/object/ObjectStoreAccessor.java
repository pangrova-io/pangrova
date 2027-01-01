package org.pangrova.filesystem.api.object;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;

/**
 * Byte-level access to one object storage backend.
 *
 * <p>This is the shared transfer layer behind the Files API and the Stage
 * commands. Implementations never buffer a whole object in memory, never invent
 * hashes, and bind range reads to the provider version they were planned with.</p>
 *
 * <p>Failures use {@code FILE-*} error codes: missing objects, failed
 * preconditions, unavailable storage, and exceeded limits are distinguishable so
 * callers can map them to HTTP status without inspecting messages.</p>
 */
@Experimental
public interface ObjectStoreAccessor {

    /** Returns the backend this accessor serves. */
    StorageType storageType();

    /** Returns object metadata, or throws {@code FILE-0001} when absent. */
    FileStat head(ObjectLocation location, String path);

    /**
     * Opens a byte range of an object.
     *
     * @param offset          first byte to read
     * @param length          bytes to read, or {@code -1} to read to the end; smaller values are invalid
     * @param expectedVersion version returned by {@link #head}; a mismatch fails
     *                        with {@code FILE-0002} instead of splicing versions
     */
    InputStream openRange(ObjectLocation location, String path, long offset, long length,
            String expectedVersion) throws IOException;

    /**
     * Adapter capability, independent of atomic creation or reclamation.
     * Each observation and read must still prove an immutable provider version.
     */
    default boolean supportsExactVersionReads() { return false; }

    /**
     * Observe an exact historical-read receipt using the provider's genuine HEAD.
     * Conditional-only identities and mutable null versions are not exact receipts.
     */
    default ExactObjectRevision headExactVersion(ObjectLocation location, String path) {
        if (!supportsExactVersionReads()) {
            throw new UnsupportedOperationException("Typed exact object revision reads are unavailable");
        }
        if (storageType() != location.profile().type() || path == null || path.startsWith("/") || path.isEmpty()) {
            throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                    "Exact object observation requires its provider and relative path");
        }
        FileStat observed = head(location, path);
        if (!path.equals(observed.path())) {
            throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                    "Exact object observation returned a different path");
        }
        return location.observedRevision(observed);
    }

    /**
     * Observes the admitted historical version without resolving latest. This verifies
     * existence, version, size and provider scope even for a zero-byte object.
     */
    default FileStat statRevision(ObjectLocation location, ExactObjectRevision receipt) {
        throw new UnsupportedOperationException("Typed exact object revision stat is unavailable");
    }

    /**
     * Read-only proof that the exact admitted immutable revision cannot be removed or overwritten
     * before a fixed horizon. Return the actual provider-confirmed minimum retain-until time.
     * Implementations must use the original scoped version metadata, not mutable current objects,
     * bucket defaults, revocable holds or an inferred retention policy. This is not a grant, a
     * write, or a replacement for the original durable snapshot owner.
     */
    default Instant requireImmutableRetentionThrough(ObjectLocation location, ExactObjectRevision receipt,
            Instant through) {
        throw new UnsupportedOperationException("Exact immutable retention evidence is unavailable");
    }

    /**
     * Current read-only bucket default for newly authored versioned objects.
     * A bucket default is not an exact-version retention receipt or permission
     * to write. The selected original backup authority still admits exactly one
     * PUT and independently verifies its actual immutable version afterward.
     */
    record DefaultComplianceRetention(Instant observedAt, Instant availableThrough, Duration maximumDefaultDuration) {
        private static final long MIN_DAYS_PER_YEAR = 365L;
        private static final long MAX_DAYS_PER_YEAR = 366L;

        public DefaultComplianceRetention {
            if (observedAt == null || availableThrough == null || !availableThrough.isAfter(observedAt)
                    || maximumDefaultDuration == null || maximumDefaultDuration.isNegative()
                    || maximumDefaultDuration.isZero()
                    || maximumDefaultDuration.compareTo(Duration.between(observedAt, availableThrough)) < 0) {
                throw new IllegalArgumentException("Invalid current bucket compliance retention observation");
            }
        }

        /** One conservative day/year duration; no leap-year or variable/event hold inference. */
        public static DefaultComplianceRetention fixed(Instant observedAt, Integer days, Integer years,
                Instant requiredThrough) {
            if ((days == null) == (years == null) || days != null && days <= 0 || years != null && years <= 0
                    || requiredThrough == null || !requiredThrough.isAfter(observedAt)) {
                throw new IllegalArgumentException("Missing, invalid or non-fixed default compliance duration");
            }
            long totalDays = days != null ? days.longValue() : Math.multiplyExact(years.longValue(), MIN_DAYS_PER_YEAR);
            Instant available = observedAt.plus(Duration.ofDays(totalDays));
            if (available.isBefore(requiredThrough)) {
                throw new IllegalArgumentException("Current bucket compliance default cannot cover required horizon");
            }
            long maximumDays = days != null ? days.longValue()
                    : Math.multiplyExact(years.longValue(), MAX_DAYS_PER_YEAR);
            return new DefaultComplianceRetention(observedAt, available, Duration.ofDays(maximumDays));
        }
    }

    /** Exact selected provider bucket, enabled versioning, fixed COMPLIANCE default; no writes. */
    default DefaultComplianceRetention requireDefaultComplianceRetention(ObjectLocation location,
            Instant requiredThrough, Duration maxIo) {
        throw new UnsupportedOperationException("Exact bucket default compliance retention is unavailable");
    }

    /** Existing exact retention check with a bounded provider-call budget for a signed response window. */
    default Instant requireImmutableRetentionThrough(ObjectLocation location, ExactObjectRevision receipt,
            Instant through, Duration maxIo) {
        throw new UnsupportedOperationException("Deadline-bound immutable retention evidence is unavailable");
    }

    /**
     * Extends the original already-active fixed COMPLIANCE retention of this exact version.
     * The external durable owner must have exclusively admitted the original extension before this
     * method is called. No content write, governance bypass, bucket policy or retry on unknown ACK.
     * Return a fresh actual fixed version readback; if already covered, perform read-only verification.
     * Providers without this explicit capability fail closed.
     */
    default Instant extendImmutableRetentionThrough(ObjectLocation location, ExactObjectRevision receipt,
            Instant priorRequiredThrough, Instant requiredThrough, Duration maxIo) {
        throw new UnsupportedOperationException("Exact immutable retention extension is unavailable");
    }

    /**
     * Reads only the provider generation and size recorded by an admitted receipt.
     * Empty byte windows have no body; use statRevision when existence must be verified.
     * Implementations must validate scope before provider I/O, including empty ranges.
     */
    default InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision receipt,
            long offset, long length) throws IOException {
        throw new UnsupportedOperationException("Typed exact object revision reads are unavailable");
    }

    /** Opens a versioned range within the provider-call budget; the caller owns body cancellation. */
    default InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision receipt,
            long offset, long length, Duration maxOpenIo) throws IOException {
        throw new UnsupportedOperationException("Deadline-bound exact object revision reads are unavailable");
    }

    /** Reports a qualified immutable conditional-create contract, not generic PUT support. */
    default boolean supportsExactConditionalCreate(ObjectLocation location) {
        return false;
    }

    /**
     * Creates an object atomically only when there is no current live object
     * at the key and returns its acknowledged immutable provider version.
     * Historical versions or delete markers do not prove the key was never used.
     * Empty means a definitive first-attempt precondition
     * conflict only; an uncertain write throws. Never implement as HEAD+PUT.
     */
    default java.util.Optional<FileStat> createIfAbsent(ObjectLocation location, String path,
            InputStream data, long size, String contentType) throws IOException {
        throw new UnsupportedOperationException("Exact immutable conditional create is unavailable");
    }

    /**
     * Reports that this scoped adapter implements an original single-PUT acknowledgement and
     * exact reserved-revision verification for the location. This is a local capability check,
     * not a remote bucket/versioning probe or permission grant. Exact reads, ordinary PUT and
     * conditional create do not imply this contract. Each operation must still validate the
     * actual provider configuration and response.
     */
    default boolean supportsReservedPut(ObjectLocation location) { return false; }

    /**
     * Pure local validation of a complete single-PUT target before durable write reservation.
     * Validate the scoped provider, exact canonical key and applicable provider limits. Never
     * perform network I/O, reserve an object, or infer a permission from this check. A provider
     * that only implements exact reads or ordinary PUT does not qualify.
     */
    default ExactObjectRevision.Target requireReservedPutTarget(ObjectLocation location, String path, long size) {
        throw new UnsupportedOperationException("Reservation-addressed PUT target validation is unavailable");
    }

    /** Bound pure target-validation port for an authority that generates the actual reservation key. */
    @FunctionalInterface
    interface TargetPreflight {
        ExactObjectRevision.Target require(String relativePath, long sizeBytes);
    }

    /**
     * Submits one PUT to a newly allocated, never-reused reservation key. The caller must enforce
     * single submission durably before invoking. Return only the version acknowledged by this
     * write; never infer authorship from latest HEAD, an ETag, or a byte-identical object. This is
     * not a conditional create. Failure is ambiguous; do not repeat the PUT to this key.
     * The input is borrowed and exactly the declared byte window is consumed; no bytes
     * beyond that window may be read and a short input must not yield a receipt.
     * Validate the complete canonical target, scope and length before provider I/O;
     * only the original acknowledged version is supplied after the write. The returned receipt
     * proves original authorship, not subsequent readability or the complete configured write
     * encryption policy. Persist it before any further I/O, then use statReservedRevision and
     * exact content readback before publishing. A verification failure must not replay the PUT.
     */
    default ExactObjectRevision putReservedRevision(ObjectLocation location, String path, InputStream data,
            long size, String contentType) throws IOException {
        throw new UnsupportedOperationException("Reservation-addressed writes are unavailable");
    }

    /** Same single submission, bounded by one provider-call budget including versioning preflight. */
    default ExactObjectRevision putReservedRevision(ObjectLocation location, String path, InputStream data,
            long size, String contentType, Duration maxIo) throws IOException {
        throw new UnsupportedOperationException("Deadline-bound reservation-addressed writes are unavailable");
    }

    /**
     * The same original one-shot admitted reserved PUT, with fixed COMPLIANCE
     * retention explicitly on that new immutable version in the original SDK
     * request. No separate retention mutation, new attempt or fallback to a
     * generic write. Preserve the original ACK before exact version readback.
     */
    default ExactObjectRevision putReservedComplianceRevision(ObjectLocation location, String path, InputStream data,
            long size, String contentType, Instant retainThrough, Duration maxIo) throws IOException {
        throw new UnsupportedOperationException("Explicit retained reservation-addressed write is unavailable");
    }

    /** Qualified original-ACK multipart capability; generic multipart support does not imply it. */
    default boolean supportsReservedMultipart(ObjectLocation location) { return false; }

    /** Pure scoped provider size and key validation before reserving a multipart upload. No provider I/O. */
    default ExactObjectRevision.Target requireReservedMultipartTarget(ObjectLocation location, String path,
            long sizeBytes) {
        throw new UnsupportedOperationException("Reservation-addressed multipart target validation is unavailable");
    }

    /**
     * Initiates one durable, never-reused reservation. The caller must persist initiation intent
     * before I/O and retain the originally acknowledged upload identity before sending any part.
     * Ambiguous initiation cannot be retried on the same reservation.
     */
    default ReservedMultipartUpload beginReservedMultipart(ObjectLocation location, String path,
            long sizeBytes, String contentType) {
        throw new UnsupportedOperationException("Reservation-addressed multipart uploads are unavailable");
    }

    /**
     * Submits one exact byte window to the admitted upload. The caller owns durable per-part intent,
     * original ACK custody and drained-owner resume. The provider must not replay the input.
     */
    default UploadedPart uploadReservedPart(ObjectLocation location, String path, ReservedMultipartUpload upload,
            int partNumber, InputStream data, long size) throws IOException {
        throw new UnsupportedOperationException("Reservation-addressed multipart parts are unavailable");
    }

    /**
     * Submits completion exactly once with the complete set of originally acknowledged parts.
     * Caller persists completion intent before I/O. Return only the original provider's immutable
     * completion version, without HEAD, listing, re-completion, or interpreting an absent upload
     * as authored success. An uncertain response must leave the reservation held.
     */
    default ExactObjectRevision completeReservedMultipart(ObjectLocation location, String path,
            ReservedMultipartUpload upload, List<UploadedPart> parts) {
        throw new UnsupportedOperationException("Reservation-addressed multipart completion is unavailable");
    }

    /**
     * Positive verification of the already acknowledged reserved revision's exact metadata.
     * The configured write encryption policy must be established from the original ACK and/or
     * that exact metadata, never from a mutable key. The input is a durable original reservation
     * ACK, not an arbitrary observed revision. Verification is separate from original authorship.
     */
    default FileStat statReservedRevision(ObjectLocation location, ExactObjectRevision receipt) {
        throw new UnsupportedOperationException("Reservation-addressed revision verification is unavailable");
    }

    /** Exact acknowledged version and configured encryption check within one provider-call budget. */
    default FileStat statReservedRevision(ObjectLocation location, ExactObjectRevision receipt, Duration maxIo) {
        throw new UnsupportedOperationException("Deadline-bound reserved revision verification is unavailable");
    }

    /** Writes a complete object and returns its observed metadata. */
    FileStat put(ObjectLocation location, String path, InputStream data, long size,
            String contentType) throws IOException;

    /** Starts a multipart upload for objects larger than the single-request limit. */
    MultipartUpload beginMultipart(ObjectLocation location, String path, String contentType);

    /** Uploads one part of an open multipart upload. */
    UploadedPart uploadPart(MultipartUpload upload, int partNumber, InputStream data, long size)
            throws IOException;

    /** Completes a multipart upload and returns the resulting object metadata. */
    FileStat completeMultipart(MultipartUpload upload, List<UploadedPart> parts);

    /** Aborts a multipart upload, releasing staged parts. */
    void abortMultipart(MultipartUpload upload);

    /**
     * Lists objects under a space-relative prefix.
     *
     * <p>Empty pages with a non-null token are legal; absence of an object is only
     * meaningful after the final page.</p>
     *
     * @param prefix    space-relative prefix, or null/empty for the space root
     * @param pageToken continuation token from the previous page, or null to start
     * @param pageSize  maximum entries requested per page
     */
    FileListing list(ObjectLocation location, String prefix, String pageToken, int pageSize);

    /**
     * Deletes an object.
     *
     * @param expectedVersion version returned by {@link #head}; a mismatch fails
     *                        with {@code FILE-0002}
     */
    void delete(ObjectLocation location, String path, String expectedVersion);

    /**
     * Reclaims the exact immutable version named in a previously authorized retirement receipt.
     * This is a provider operation, not proof that readers have drained: the durable owner must
     * authorize retirement before calling it. The provider must validate scope before I/O,
     * verify size and content digest before deletion, and prove exact absence before returning.
     * Generic not-found responses, uncertain deletes, and latest-key absence are not evidence.
     */
    default void reclaimRevision(ObjectLocation location, ExactObjectRevision receipt, String sha256)
            throws IOException {
        throw new UnsupportedOperationException("Typed exact object revision reclaim is unavailable");
    }

    /**
     * Reclaims the authorized revision and returns the actual provider's exact
     * absence observation. No default adapter may synthesize evidence from a
     * successful void operation, generic 404, ETag or latest-key lookup.
     */
    default ExactObjectReclaimEvidence reclaimRevisionWithEvidence(ObjectLocation location,
            ExactObjectRevision receipt, String sha256) throws IOException {
        throw new UnsupportedOperationException("Exact object absence evidence is unavailable");
    }

    /**
     * The existing exact retirement operation with a live owner/deadline checkpoint.
     * Implementations must invoke the callback before provider I/O, throughout bounded
     * verification reads, immediately before mutation, and before accepting absence.
     * Callback failure must stop further mutation and evidence issuance. A provider
     * without these checkpoints cannot adapt its unchecked legacy operation.
     * A request already in flight may still require later exact reconciliation.
     */
    default ExactObjectReclaimEvidence reclaimRevisionWithEvidence(ObjectLocation location,
            ExactObjectRevision receipt, String sha256, Runnable requireOwner) throws IOException {
        throw new UnsupportedOperationException("Owner-checked exact object reclaim is unavailable");
    }

    /**
     * Reconciles an unresolved retirement by reading only its original exact version.
     * Empty means the original bytes were verified and remain present. An ambiguous
     * provider response or owner loss must fail, never acknowledge absence or retry deletion.
     */
    default java.util.Optional<ExactObjectReclaimEvidence> observeRevisionAbsence(ObjectLocation location,
            ExactObjectRevision receipt, String sha256, Runnable requireOwner) throws IOException {
        throw new UnsupportedOperationException("Read-only exact object reconciliation is unavailable");
    }

    /**
     * Returns a time-limited URL for one object, or fails when the backend cannot
     * sign URLs.
     *
     * <p>The URL grants exactly one method and one key until the TTL elapses. It
     * is a delivery convenience, not an authorization replacement: callers must
     * still authorize the request before asking for a URL.</p>
     *
     * @param ttl  positive requested lifetime of the signed URL
     * @param read true for a download URL, false for an upload URL
     * @return the actual provider URL and its signing-operation expiry bound
     */
    default PresignedObjectUrl presign(ObjectLocation location, String path, java.time.Duration ttl,
            boolean read) {
        throw new org.pangrova.common.exception.PangrovaException(
                org.pangrova.common.enums.PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                storageType() + " storage cannot issue signed URLs");
    }
}
