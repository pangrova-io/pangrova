package org.pangrova.protocol.stage;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.IOException;
import java.util.Objects;

/** Private reverse exchange. No storage location or capability is carried in an initiating Worker request. */
@Internal
public final class RetainedStageFileExchange {
    public static final String CLAIM = "/v1/internal/retained-stage-file-claim";
    public static final String CHECK = "/v1/internal/retained-stage-file-check";
    public static final String CLOSE = "/v1/internal/retained-stage-file-close";
    public static final int MAX_BYTES = 96 * 1024;

    private static final int MAX_MIME_CHARS = 255;

    private RetainedStageFileExchange() {}

    public record Opened(RetainedStageFileWindow window, byte[] seal,
            RetainedStageFileAdmission.Identity identity, String locator, String mimeType) {
        public Opened {
            Objects.requireNonNull(window);
            Objects.requireNonNull(identity);
            if (seal == null || seal.length == 0 || seal.length > 32 * 1024
                    || locator == null || locator.isBlank() || locator.length() > 512
                    || mimeType == null || mimeType.isBlank() || mimeType.length() > MAX_MIME_CHARS) {
                throw new IllegalArgumentException("Incomplete retained FILE response");
            }
            seal = seal.clone();
        }

        @Override public byte[] seal() { return seal.clone(); }

        /** Reconstructs the exact committed assignment and checks the original task window. */
        public RetainedStageFileAdmission require(RetainedStageFileWindow original) throws IOException {
            var bound = new RetainedStageFileAdmission(TaskAdmissionSealRequest.parseFrom(seal), identity);
            if (!window.equals(original) || !bound.window(original.issuance()).equals(original)) {
                throw new IOException("Retained FILE authority differs from its original window");
            }
            return bound;
        }

        @Override public String toString() { return "RetainedStageFileExchange.Opened[identity=REDACTED]"; }
    }

    public record Acknowledged(RetainedStageFileWindow window) {
        public Acknowledged { Objects.requireNonNull(window); }

        public void require(RetainedStageFileWindow original) throws IOException {
            if (!window.equals(original)) throw new IOException("Retained FILE acknowledgement differs from its task");
        }
    }
}
