package org.pangrova.client.cli;

import org.pangrova.client.http.FileClient;
import org.pangrova.client.http.FileLocation;
import org.pangrova.client.http.MultipartReceipt;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;

/** Explicit abort of an observed multipart session before attempted completion. */
record FileAbortUploadCommand(FileLocation location, Path receiptPath) implements FileOperationCommand {
    FileAbortUploadCommand {
        Objects.requireNonNull(location, "FILE location");
        receiptPath = LocalFileReceiptStore.absoluteFile(receiptPath);
    }

    @Override
    public Map<String, Object> execute(FileClient files) throws IOException {
        LocalFileReceiptStore.requireDistinct(receiptPath, LocalFileReceiptStore.lockPath(receiptPath));
        try (var store = new LocalFileReceiptStore(receiptPath, MultipartReceipt.MAX_JSON_BYTES)) {
            var receipt = MultipartReceipt.fromJson(store.load());
            if (!location.equals(receipt.location())) {
                throw new IOException("Multipart receipt differs from the requested FILE location");
            }
            if (receipt.completionAttempted()) {
                throw new IOException("Multipart completion already attempted; reconcile instead of aborting");
            }
            files.abortUpload(receipt);
            return Map.of("location", location, "aborted", true);
        }
    }
}
