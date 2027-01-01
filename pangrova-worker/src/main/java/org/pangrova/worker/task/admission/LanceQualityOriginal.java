package org.pangrova.worker.task.admission;

import org.pangrova.protocol.catalog.LanceQualityTaskContract;

/** One borrowed child, bound to the issued task and current Worker. */
public record LanceQualityOriginal(LanceReadBinding binding, Runnable requireCurrent) {
    public LanceQualityOriginal {
        if (requireCurrent == null || !binding.approval().startsWith(LanceQualityTaskContract.MARKER)) {
            throw new SecurityException("Different Lance quality task role");
        }
    }
}
