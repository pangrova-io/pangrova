package org.pangrova.client.http;

import java.io.IOException;

/** Application responsibility: atomically and durably preserve the supplied sensitive upload receipt. */
@FunctionalInterface
public interface MultipartReceiptWriter {
    void write(MultipartReceipt receipt) throws IOException;
}
