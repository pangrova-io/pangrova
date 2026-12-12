package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;

import java.security.MessageDigest;
import java.util.Arrays;

/** Exact original successful local SDK retirement; absence is not equivalent evidence. */
public final class LanceBlobStageRetirement {
    private static final int MAX_BYTES = 1024;

    private LanceBlobStageRetirement() {}

    /** Verify canonical bytes of the result from the originally issued Worker invocation. */
    public static LanceBlobStageControlResult verify(SourcePrepareInvocation invocation, byte[] response) {
        if (response == null || response.length == 0 || response.length > MAX_BYTES) {
            throw new IllegalArgumentException("Blob stage retirement response exceeds its bound");
        }
        try {
            var result = LanceBlobStageControlResult.parseFrom(response);
            if (!Arrays.equals(result.toByteArray(), response) || !result.getUnknownFields().asMap().isEmpty()
                    || result.getState() != LanceBlobStageControlResult.State.RETIRED || result.hasInventory()
                    || !result.getInvocationId().equals(invocation.invocationId())
                    || !MessageDigest.isEqual(result.getRequestSha256().toByteArray(), invocation.requestSha256())) {
                throw new IllegalArgumentException("Blob stage retirement differs from its original invocation");
            }
            return result;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Blob stage retirement", malformed);
        }
    }
}
