package org.pangrova.client.http;

import org.pangrova.common.client.exception.PangrovaClientException;

/** A mutation was attempted without conclusive acknowledged and durably recorded evidence. */
public final class MultipartOutcomeUncertain extends PangrovaClientException {
    private final MultipartReceipt receipt;

    MultipartOutcomeUncertain(String message, MultipartReceipt receipt, Throwable cause) {
        super("MULTIPART_OUTCOME_UNCERTAIN", message, cause);
        this.receipt = receipt;
    }

    public MultipartReceipt receipt() {
        return receipt;
    }
}
