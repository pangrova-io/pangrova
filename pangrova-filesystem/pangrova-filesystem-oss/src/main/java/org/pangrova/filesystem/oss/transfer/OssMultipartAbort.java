package org.pangrova.filesystem.oss.transfer;

import com.aliyun.sdk.service.oss2.OSSClient;
import com.aliyun.sdk.service.oss2.OperationOptions;
import com.aliyun.sdk.service.oss2.exceptions.ServiceException;
import com.aliyun.sdk.service.oss2.models.AbortMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.ListPartsRequest;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

/** Settles only an exact incomplete upload; never evidence of object absence or deletion. */
public final class OssMultipartAbort {
    private static final OperationOptions ONCE = OperationOptions.newBuilder().retryMaxAttempts(1).build();
    private static final int NO_CONTENT = 204;
    private static final int NOT_FOUND = 404;
    private static final int MAX_UPLOAD_ID_CHARS = 4096;

    private OssMultipartAbort() { }

    /** Confirms the end of this upload ID, not the absence of its target object. */
    public static void requireAbsent(OSSClient client, String bucket, String key, String uploadId) {
        if (uploadId.isBlank() || uploadId.length() > MAX_UPLOAD_ID_CHARS
                || uploadId.codePoints().anyMatch(Character::isISOControl)) {
            throw new PangrovaException(PangrovaErrorCode.FILE_UPLOAD_STATE_INVALID, "Invalid OSS upload identity");
        }
        // Both requests are constructed from the same admitted route, not from a latest object lookup.
        var abort = AbortMultipartUploadRequest.newBuilder().bucket(bucket).key(key).uploadId(uploadId).build();
        var probe = ListPartsRequest.newBuilder().bucket(bucket).key(key).uploadId(uploadId).maxParts(1L).build();
        RuntimeException uncertain = null;
        try {
            var result = client.abortMultipartUpload(abort, ONCE);
            if (result.statusCode() != NO_CONTENT) {
                throw unavailable("OSS multipart abort returned an unexpected status", null);
            }
        } catch (RuntimeException failure) {
            if (!noSuchUpload(failure)) {
                if (!OssMutationOutcome.isAmbiguous(failure)) throw failure;
                uncertain = unavailable("OSS multipart abort outcome unknown", failure);
            }
        }
        confirmAbsent(client, probe, uncertain);
    }

    private static void confirmAbsent(OSSClient client, ListPartsRequest probe, RuntimeException uncertain) {
        if (Thread.currentThread().isInterrupted()) {
            throw unresolved(uncertain, unavailable("OSS multipart absence observation interrupted", null));
        }
        // A successful abort may race in-flight parts or completion. Only provider-definitive
        // exact ListParts NoSuchUpload closes the handle; even an empty successful listing does not.
        try {
            client.listParts(probe, ONCE);
        } catch (RuntimeException failure) {
            if (noSuchUpload(failure)) return;
            throw unresolved(uncertain, unavailable("OSS multipart absence unknown", failure));
        }
        throw unresolved(uncertain, unavailable("OSS multipart upload remains present after abort", null));
    }

    private static boolean noSuchUpload(Throwable failure) {
        var service = ServiceException.asCause(failure);
        return service != null && service.statusCode() == NOT_FOUND && "NoSuchUpload".equals(service.errorCode());
    }

    private static PangrovaException unavailable(String message, Throwable cause) {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE, message, cause);
    }

    private static RuntimeException unresolved(RuntimeException uncertain, RuntimeException observation) {
        if (uncertain == null) return observation;
        uncertain.addSuppressed(observation);
        return uncertain;
    }
}
