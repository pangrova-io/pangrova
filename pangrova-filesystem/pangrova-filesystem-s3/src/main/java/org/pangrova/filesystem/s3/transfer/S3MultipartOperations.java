package org.pangrova.filesystem.s3.transfer;

import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

/** Shared provider-side multipart primitives; the caller owns publication policy and durable lifecycle. */
public final class S3MultipartOperations {
    private static final int MAX_PARTS = 10_000;

    private S3MultipartOperations() {}

    public static CreateMultipartUploadResponse begin(S3Client client, CreateMultipartUploadRequest request) {
        return client.createMultipartUpload(request);
    }

    /** Uploads one part inside the provider's part-number domain. */
    public static UploadPartResponse part(S3Client client, UploadPartRequest request, RequestBody body) {
        if (request.partNumber() <= 0 || request.partNumber() > MAX_PARTS) {
            throw new IllegalArgumentException("S3 multipart part number outside provider limit");
        }
        return client.uploadPart(request, body);
    }

    /** Completes only an ordered acknowledged part cohort. */
    public static CompleteMultipartUploadResponse complete(S3Client client, CompleteMultipartUploadRequest request) {
        var parts = request.multipartUpload().parts();
        if (parts.isEmpty() || parts.size() > MAX_PARTS) {
            throw new IllegalArgumentException("S3 multipart completion exceeds provider limit");
        }
        int number = 1;
        for (var part : parts) {
            if (part.partNumber() != number++ || part.eTag() == null || part.eTag().isBlank()) {
                throw new IllegalArgumentException("S3 multipart completion requires contiguous acknowledged parts");
            }
        }
        return client.completeMultipartUpload(request);
    }

    public static void abort(S3Client client, AbortMultipartUploadRequest request) {
        client.abortMultipartUpload(request);
    }
}
