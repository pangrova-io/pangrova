package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.core.StreamingOutput;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.DatasetExternalMediaWindowBatch;
import org.pangrova.coordinator.feature.TrainingDatasetReadService.ExternalMediaWindows;
import org.pangrova.file.api.access.StageObjectRetention.Window;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** Length-delimited ordered receipts followed by original binary slices. */
record DatasetMediaWindowEnvelope(int length, StreamingOutput output) {
    static final String MEDIA_TYPE = "application/vnd.pangrova.dataset-media-windows";
    private static final byte[] VERSION = "PGMW0001".getBytes(StandardCharsets.US_ASCII);
    private static final int MAX_RECEIPT_BYTES = 40 * 1024;

    static DatasetMediaWindowEnvelope create(ExternalMediaWindows result) throws IOException {
        var mapper = JsonMapperFactory.create();
        var receipt = mapper.createObjectNode().put("manifestSha256", result.manifestSha256())
                .put("mediaRootSha256", result.mediaRootSha256());
        var entries = receipt.putArray("windows");
        int payloadBytes = 0;
        var parts = result.windows();
        if (parts.isEmpty() || parts.size() > DatasetExternalMediaWindowBatch.MAX_WINDOWS) {
            throw new IllegalArgumentException("Dataset media output window count exceeds its bound");
        }
        for (var selected : parts) {
            var part = selected.part();
            if (part.length() <= 0 || part.length() > Window.MAX_BYTES
                    || part.length() > DatasetExternalMediaWindowBatch.MAX_RESPONSE_BYTES - payloadBytes) {
                throw new IllegalArgumentException("Dataset media output exceeds its byte budget");
            }
            entries.addObject().put("memberId", selected.memberId()).put("requestId", part.requestId())
                    .put("offset", part.offset())
                    .put("length", part.length()).put("windowSha256", part.windowSha256())
                    .put("status", part.status());
            payloadBytes += part.length();
        }
        byte[] metadata = mapper.writeValueAsBytes(receipt);
        if (metadata.length > MAX_RECEIPT_BYTES) {
            throw new IllegalArgumentException("Dataset media output exceeds its bound");
        }
        return new DatasetMediaWindowEnvelope(VERSION.length + Integer.BYTES + metadata.length + payloadBytes,
                stream -> {
                    var target = new DataOutputStream(stream);
                    target.write(VERSION);
                    target.writeInt(metadata.length);
                    target.write(metadata);
                    for (var selected : parts) {
                        target.write(selected.part().data());
                    }
                });
    }
}
