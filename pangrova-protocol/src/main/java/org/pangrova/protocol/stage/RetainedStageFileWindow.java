package org.pangrova.protocol.stage;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CompactionStageFrames;

import java.io.IOException;
import java.io.InputStream;

import java.util.Objects;
import java.util.UUID;

/** One bounded FILE window belonging to a distinct held query task, never a provider locator. */
@Internal
public record RetainedStageFileWindow(UUID issuance, String admissionSha256, long offset, int bytes) {
    public static final String PATH = "/v1/task/retained-stage-file/window";
    public static final int MAX_BYTES = 1024 * 1024;
    public static final int MAX_REQUEST_BYTES = 4096;
    public static final int MAX_REPLY_BYTES = ((MAX_BYTES + 2) / 3) * 4 + MAX_REQUEST_BYTES;

    public RetainedStageFileWindow {
        Objects.requireNonNull(issuance);
        Sha256Digests.requireSha256(admissionSha256, "retained Stage FILE admission");
        if (offset < 0 || bytes <= 0 || bytes > MAX_BYTES || offset > Long.MAX_VALUE - bytes) {
            throw new IllegalArgumentException("Invalid retained Stage FILE window");
        }
    }

    public static RetainedStageFileWindow decode(InputStream body) throws IOException {
        var request = CompactionStageFrames.read(body, MAX_REQUEST_BYTES, RetainedStageFileWindow.class);
        if (request == null) throw new IOException("Missing retained Stage FILE window");
        return request;
    }

    @Override public String toString() { return "RetainedStageFileWindow[identity=REDACTED]"; }

    /** Response bytes become visible only after the original provider and claim have joined. */
    public record Joined(RetainedStageFileWindow window, byte[] content) {
        public Joined {
            Objects.requireNonNull(window);
            if (content == null || content.length != window.bytes()) {
                throw new IllegalArgumentException("Incomplete original Stage FILE window");
            }
            content = content.clone();
        }

        @Override public byte[] content() { return content.clone(); }

        public void require(RetainedStageFileWindow original) {
            if (!window.equals(original)) {
                throw new IllegalStateException("Retained FILE window differs from its issued read");
            }
        }

        @Override public String toString() { return "Joined[bytes=" + content.length + ", identity=REDACTED]"; }
    }
}
