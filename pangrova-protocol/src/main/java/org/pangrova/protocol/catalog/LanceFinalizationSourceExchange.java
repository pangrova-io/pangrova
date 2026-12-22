package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.io.IOException;
import java.util.Objects;

/** Read-only original source inventory on the previously assigned qualified finalization channel. */
@Internal
public final class LanceFinalizationSourceExchange {
    public static final String PATH = "/v1/internal/lance-finalization-source";
    public static final int MAX_FRAME_BYTES = 6 * 1024 * 1024;

    private LanceFinalizationSourceExchange() {}

    public record Opened(LanceCompactionFinalCommand locator, LanceOriginalSourceInventory inventory) {
        public Opened {
            Objects.requireNonNull(locator);
            Objects.requireNonNull(inventory);
        }

        /** Reopens only the source already named by the original plan and exact role invocation. */
        public LanceCompactionAuthority.StageSource reopen(LanceCompactionFinalCommand expected,
                LanceFinalizationPlanContext.Expected context) throws IOException {
            context.role().requireOriginal(expected);
            if (!locator.equals(expected)) throw new IOException("Finalization source changed its original invocation");
            var source = inventory.reopen(context.request());
            if (!source.accepted().equals(SourceSnapshotCodec.encode(context.source(), context.request().catalog()))) {
                throw new IOException("Finalization source is not the original accepted snapshot");
            }
            return source;
        }
    }
}
