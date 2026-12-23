package org.pangrova.client.http.exception;

import org.pangrova.client.http.file.MultipartReceipt;
import org.pangrova.common.client.exception.PangrovaClientException;

/** The authorized Worker rejected a part before provider I/O; this receipt can resume the same part. */
public final class MultipartPartNotAdmitted extends PangrovaClientException {
    private final MultipartReceipt receipt;

    public MultipartPartNotAdmitted(MultipartReceipt receipt) {
        super("FILE-0008", "Worker did not admit the multipart part", null);
        this.receipt = receipt;
    }

    public MultipartReceipt receipt() {
        return receipt;
    }
}
