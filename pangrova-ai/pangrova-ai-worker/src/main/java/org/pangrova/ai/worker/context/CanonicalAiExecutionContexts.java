package org.pangrova.ai.worker.context;

import org.pangrova.ai.api.enums.AiFailureCategory;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.ExecutionCallbackContext;
import org.pangrova.ai.api.exception.AiInvocationException;

/** Maps the validated canonical authority without a second schema or identity decoder. */
final class CanonicalAiExecutionContexts {
    private CanonicalAiExecutionContexts() {}

    static AiExecutionContext decode(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            throw invalidAuthority("Native callback task authority is absent", null);
        }
        try {
            return fromCanonical(ExecutionCallbackContext.parseFrom(bytes));
        } catch (InvalidProtocolBufferException failure) {
            throw invalidAuthority("Native callback task authority is invalid: " + failure.getMessage(), failure);
        }
    }

    static AiExecutionContext fromCanonical(ExecutionCallbackContext callback) {
        try {
            CanonicalTaskRequests.validateCallback(callback);
            return map(callback);
        } catch (IllegalArgumentException failure) {
            throw invalidAuthority("Native callback task authority is invalid: " + failure.getMessage(), failure);
        }
    }

    private static AiExecutionContext map(ExecutionCallbackContext callback) {
        var security = callback.getSecurity();
        var attempt = callback.getAttempt();
        var grant = callback.getResourceGrant();
        // Include the active roles as well as the compiler-observed policy and model revisions.
        String scope = Sha256Digests.isSha256Hex(security.getPolicyContextHash())
                ? Sha256Digests.sha256Hex(security.toByteArray()) : "";
        return new AiExecutionContext(security.getTenantId(), security.getPrincipal(), scope,
                attempt.getQueryOrJobId(), attempt.getTaskId(), callback.getTraceContext().getTraceId(),
                callback.getDeadlineEpochMs(), grant.getProviderConcurrency(), grant.getProviderItems(),
                grant.getProviderAttempts(), grant.getProviderRequestBytes(), grant.getProviderResponseBytes(),
                grant.getMediaBytes(), attempt);
    }

    private static AiInvocationException invalidAuthority(String message, Throwable cause) {
        return new AiInvocationException(AiFailureCategory.AUTHORIZATION, false, message, cause);
    }
}
