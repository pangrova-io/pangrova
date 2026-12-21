package org.pangrova.filesystem.s3.object;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactUploadStream;
import org.pangrova.filesystem.api.object.MultipartPartManifest;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.s3.transfer.S3MultipartAbort;
import org.pangrova.filesystem.s3.transfer.S3MultipartOperations;
import org.pangrova.filesystem.s3.transfer.S3ReservedEncryption;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumType;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.ListPartsRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.zip.CRC32;
import java.util.zip.CheckedInputStream;

/** Shared actual SDK transfer calls for ordinary and reservation-addressed S3 multipart uploads. */
final class S3ObjectMultipartTransfer {
    private static final int HTTP_OK = 200;
    private final S3Client client;

    S3ObjectMultipartTransfer(S3Client client) {
        this.client = client;
    }

    MultipartUpload begin(ObjectLocation location, String path, String contentType) {
        var response = initiate(location, path, contentType, false);
        if (response.uploadId() == null || response.uploadId().isBlank()) {
            throw S3ObjectStoreAccessor.storageFailure("S3 did not acknowledge a multipart upload identifier", null);
        }
        return new MultipartUpload(response.uploadId(), location, path);
    }

    ReservedMultipartUpload beginReserved(ObjectLocation location, String path,
            ExactObjectRevision.Target target, String contentType) {
        var response = initiate(location, path, contentType, true);
        if (!successful(response.sdkHttpResponse().statusCode())
                || !location.profile().bucket().equals(response.bucket())
                || !target.objectKey().equals(response.key())) {
            throw S3ObjectStoreAccessor.storageFailure(
                    "S3 reserved multipart initiation did not acknowledge its target", null);
        }
        try {
            return new ReservedMultipartUpload(target, response.uploadId());
        } catch (IllegalArgumentException failure) {
            throw S3ObjectStoreAccessor.storageFailure(
                    "S3 reserved multipart initiation has no valid original upload ACK", failure);
        }
    }

    private CreateMultipartUploadResponse initiate(ObjectLocation location, String path, String contentType,
            boolean reserved) {
        var profile = location.profile();
        var request = CreateMultipartUploadRequest.builder().bucket(profile.bucket())
                .expectedBucketOwner(profile.expectedBucketOwner()).key(location.key(path))
                .overrideConfiguration(S3ObjectStoreAccessor::singleAttempt);
        if (contentType != null && !contentType.isBlank()) request.contentType(contentType);
        if (reserved) {
            S3ReservedEncryption.from(profile).apply(request::serverSideEncryption, request::ssekmsKeyId);
            // FULL_OBJECT still requires a CRC32 on each completed part for some S3 implementations.
            request.checksumAlgorithm(ChecksumAlgorithm.CRC32).checksumType(ChecksumType.FULL_OBJECT);
        }
        try {
            return S3MultipartOperations.begin(client, request.build());
        } catch (SdkException failure) {
            throw S3ObjectStoreAccessor.storageFailure("S3 multipart initiation unacknowledged", failure);
        }
    }

    UploadedPart part(MultipartUpload upload, int partNumber, InputStream data, long size, boolean reserved)
            throws IOException {
        if (size < 0) {
            throw new PangrovaException(PangrovaErrorCode.FILE_LIMIT_EXCEEDED,
                    "Multipart part size must be known");
        }
        Objects.requireNonNull(data, "data");
        CRC32 crc = reserved ? new CRC32() : null;
        var input = new ExactUploadStream(crc == null ? data : new CheckedInputStream(data, crc), size);
        var profile = upload.location().profile();
        var request = UploadPartRequest.builder().bucket(profile.bucket())
                .expectedBucketOwner(profile.expectedBucketOwner())
                .key(upload.location().key(upload.path())).uploadId(upload.uploadId()).partNumber(partNumber)
                .contentLength(size).overrideConfiguration(S3ObjectStoreAccessor::singleAttempt);
        if (reserved) request.checksumAlgorithm(ChecksumAlgorithm.CRC32);
        try {
            var response = S3MultipartOperations.part(client, request.build(),
                    RequestBody.fromInputStream(input, size));
            input.requireConsumed();
            if (!successful(response.sdkHttpResponse().statusCode()) || response.eTag() == null
                    || response.eTag().isBlank()) {
                throw S3ObjectStoreAccessor.storageFailure("S3 multipart part has no original ETag ACK", null);
            }
            if (crc != null && (!validReservedEtag(response.eTag())
                    || !crc32Value(crc.getValue()).equals(response.checksumCRC32()))) {
                throw S3ObjectStoreAccessor.storageFailure("S3 reserved part lacks its exact checksum ACK", null);
            }
            return new UploadedPart(partNumber, response.eTag(), size,
                    crc == null ? OptionalLong.empty() : OptionalLong.of(crc.getValue()));
        } catch (S3Exception failure) {
            throw S3ObjectStoreAccessor.translate("Failed to upload multipart part " + partNumber, failure);
        } catch (SdkException failure) {
            throw S3ObjectStoreAccessor.storageFailure("Failed to upload multipart part " + partNumber, failure);
        }
    }

    CompleteMultipartUploadResponse complete(MultipartUpload upload, MultipartPartManifest manifest,
            boolean reserved) {
        List<CompletedPart> completed = manifest.parts().stream().map(part -> {
            var entry = CompletedPart.builder().partNumber(part.partNumber()).eTag(part.etag());
            if (reserved) {
                long crc = part.crc32().orElseThrow(() -> S3ObjectStoreAccessor.storageFailure(
                        "S3 reserved completion requires each original part CRC32", null));
                entry.checksumCRC32(crc32Value(crc));
            }
            return entry.build();
        }).toList();
        var profile = upload.location().profile();
        var request = CompleteMultipartUploadRequest.builder().bucket(profile.bucket())
                .expectedBucketOwner(profile.expectedBucketOwner()).key(upload.location().key(upload.path()))
                .uploadId(upload.uploadId())
                .multipartUpload(CompletedMultipartUpload.builder().parts(completed).build())
                .overrideConfiguration(S3ObjectStoreAccessor::singleAttempt);
        if (reserved) request.checksumType(ChecksumType.FULL_OBJECT);
        try {
            return S3MultipartOperations.complete(client, request.build());
        } catch (S3Exception failure) {
            // A vanished upload cannot become a positive authored completion.
            if (reserved) throw S3ObjectStoreAccessor.storageFailure("S3 reserved completion ACK unavailable", failure);
            throw S3ObjectStoreAccessor.translate("Failed to complete multipart upload for '" + upload.path() + "'",
                    failure);
        } catch (SdkException failure) {
            throw S3ObjectStoreAccessor.storageFailure("S3 multipart completion unacknowledged", failure);
        }
    }

    ExactObjectRevision completeReserved(MultipartUpload upload, ReservedMultipartUpload reservation,
            MultipartPartManifest manifest) {
        var response = complete(upload, manifest, true);
        if (!successful(response.sdkHttpResponse().statusCode())
                || !upload.location().profile().bucket().equals(response.bucket())
                || !reservation.target().objectKey().equals(response.key()) || response.eTag() == null
                || response.eTag().isBlank()) {
            throw S3ObjectStoreAccessor.storageFailure("S3 reserved completion did not acknowledge its exact target",
                    null);
        }
        try {
            // This is the original completion response only. No latest HEAD or replay.
            return reservation.target().acknowledged(response.versionId());
        } catch (IllegalArgumentException failure) {
            throw S3ObjectStoreAccessor.storageFailure(
                    "S3 reserved completion lacks its original version ACK", failure);
        }
    }

    void abort(MultipartUpload upload) {
        var profile = upload.location().profile();
        String key = upload.location().key(upload.path());
        var abort = AbortMultipartUploadRequest.builder().bucket(profile.bucket())
                .expectedBucketOwner(profile.expectedBucketOwner())
                .key(key).uploadId(upload.uploadId()).overrideConfiguration(S3ObjectStoreAccessor::singleAttempt)
                .build();
        var probe = ListPartsRequest.builder().bucket(profile.bucket())
                .expectedBucketOwner(profile.expectedBucketOwner())
                .key(key).uploadId(upload.uploadId()).maxParts(1)
                .overrideConfiguration(S3ObjectStoreAccessor::singleAttempt)
                .build();
        try {
            S3MultipartAbort.requireAbsent(client, abort, probe);
        } catch (IOException failure) {
            throw S3ObjectStoreAccessor.storageFailure("S3 multipart abort outcome unknown", failure);
        }
    }

    private static boolean validReservedEtag(String value) {
        return value.length() <= 256 && value.codePoints().noneMatch(Character::isISOControl)
                && java.nio.charset.StandardCharsets.UTF_8.newEncoder().canEncode(value);
    }

    private static String crc32Value(long checksum) {
        return Base64.getEncoder().encodeToString(ByteBuffer.allocate(Integer.BYTES)
                .putInt((int) checksum).array());
    }

    private static boolean successful(int status) {
        return status == HTTP_OK;
    }
}
