package org.pangrova.worker.task.admission;

import org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract;

/** Whole-table scalar selection authorized for this specific network task. */
public record OrdinaryLanceOriginal(LanceReadBinding binding, Runnable requireCurrent) {
    public OrdinaryLanceOriginal {
        if (requireCurrent == null || !binding.approval().startsWith(OrdinaryLanceScalarTaskContract.MARKER)
                || binding.projection().stream().anyMatch(name -> name.startsWith("$"))) {
            throw new SecurityException("Different ordinary Lance read role or projection");
        }
    }
}
