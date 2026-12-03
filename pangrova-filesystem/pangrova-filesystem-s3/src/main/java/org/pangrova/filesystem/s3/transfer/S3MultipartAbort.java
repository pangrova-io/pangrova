package org.pangrova.filesystem.s3.transfer;

import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.ListPartsRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeoutException;

/** Exact incomplete-upload convergence. This result proves neither object absence nor object deletion. */
public final class S3MultipartAbort {
    private static final int HTTP_NOT_FOUND = 404;
    private static final int HTTP_SERVER_ERROR = 500;
    private static final int HTTP_SERVER_ERROR_END = 600;
    private static final int MAX_CAUSE_DEPTH = 16;

    private S3MultipartAbort() { }

    /** Join one abort and verify definitive absence of that same incomplete upload. */
    public static void requireAbsent(S3Client client, AbortMultipartUploadRequest abort, ListPartsRequest probe)
            throws IOException {
        requireSameUpload(abort, probe);
        IOException uncertainAbort = null;
        try {
            S3MultipartOperations.abort(client, abort);
        } catch (S3Exception failure) {
            if (!noSuchUpload(failure)) {
                if (!ambiguousService(failure)) throw abortUnknown(failure);
                uncertainAbort = abortUnknown(failure);
            }
        } catch (SdkException failure) {
            if (!ambiguousTransport(failure)) throw abortUnknown(failure);
            uncertainAbort = abortUnknown(failure);
        }
        if (Thread.currentThread().isInterrupted()) {
            throw unresolved(uncertainAbort, new IOException("Managed multipart absence probe cancelled"));
        }
        // Even successful Abort may leave a part or have raced completion. Only an independently
        // authenticated, exact ListParts NoSuchUpload settles the incomplete upload identity.
        try {
            client.listParts(probe);
        } catch (S3Exception failure) {
            if (noSuchUpload(failure)) return;
            throw unresolved(uncertainAbort, new IOException("Managed multipart absence unknown", failure));
        } catch (SdkException failure) {
            throw unresolved(uncertainAbort, new IOException("Managed multipart absence unknown", failure));
        }
        throw unresolved(uncertainAbort, new IOException("Managed multipart upload remains present after abort"));
    }

    private static void requireSameUpload(AbortMultipartUploadRequest abort, ListPartsRequest probe) {
        if (abort.bucket() == null || abort.bucket().isBlank() || abort.key() == null || abort.key().isBlank()
                || abort.uploadId() == null || abort.uploadId().isBlank()
                || !abort.bucket().equals(probe.bucket()) || !abort.key().equals(probe.key())
                || !abort.uploadId().equals(probe.uploadId())
                || !Objects.equals(abort.expectedBucketOwner(), probe.expectedBucketOwner())
                || !Integer.valueOf(1).equals(probe.maxParts())) {
            throw new IllegalArgumentException("Managed multipart absence requires the same exact bounded upload");
        }
    }

    private static boolean noSuchUpload(S3Exception failure) {
        return failure.statusCode() == HTTP_NOT_FOUND && failure.awsErrorDetails() != null
                && "NoSuchUpload".equals(failure.awsErrorDetails().errorCode());
    }

    private static boolean ambiguousService(S3Exception failure) {
        // Permission denial and generic 404 are not ambiguous success and never trigger a probe.
        return failure.statusCode() >= HTTP_SERVER_ERROR && failure.statusCode() < HTTP_SERVER_ERROR_END;
    }

    private static boolean ambiguousTransport(SdkException failure) {
        if (!(failure instanceof SdkClientException) || Thread.currentThread().isInterrupted()) {
            return false;
        }
        boolean transport = false;
        Throwable cause = failure;
        for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++, cause = cause.getCause()) {
            if (cause instanceof InterruptedException) return false;
            transport |= cause instanceof IOException || cause instanceof TimeoutException
                    || cause instanceof ApiCallTimeoutException || cause instanceof ApiCallAttemptTimeoutException;
        }
        return transport;
    }

    private static IOException abortUnknown(SdkException cause) {
        return new IOException("Managed multipart abort unknown", cause);
    }

    private static IOException unresolved(IOException abortFailure, IOException probeFailure) {
        if (abortFailure == null) return probeFailure;
        abortFailure.addSuppressed(probeFailure);
        return abortFailure;
    }
}
