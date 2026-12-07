package org.pangrova.filesystem.s3.transfer;

import org.pangrova.common.api.annotation.Internal;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.util.concurrent.TimeoutException;

/** Only provider mutations with an uncertain result may be reconciled without replay. */
@Internal
public final class S3MutationOutcome {
    private static final int HTTP_SERVER_ERROR = 500;
    private static final int HTTP_SERVER_ERROR_END = 600;
    private static final int MAX_CAUSE_DEPTH = 16;

    private S3MutationOutcome() {}

    /** Classifies the original SDK failure, never a missing object or a positive receipt. */
    public static boolean isAmbiguous(SdkException failure) {
        if (Thread.currentThread().isInterrupted()) return false;
        if (failure instanceof S3Exception service) {
            return service.statusCode() >= HTTP_SERVER_ERROR && service.statusCode() < HTTP_SERVER_ERROR_END;
        }
        if (!(failure instanceof SdkClientException)) return false;
        boolean transport = false;
        Throwable cause = failure;
        for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++, cause = cause.getCause()) {
            if (cause instanceof InterruptedException) return false;
            transport |= cause instanceof IOException || cause instanceof TimeoutException
                    || cause instanceof ApiCallTimeoutException || cause instanceof ApiCallAttemptTimeoutException;
        }
        return transport;
    }
}
