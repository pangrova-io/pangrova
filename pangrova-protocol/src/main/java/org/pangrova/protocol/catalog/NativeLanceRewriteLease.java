package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.util.Optional;

/** Optional private ordinary Native rewrite role; generic maintenance and other formats remain independent. */
@Internal
public interface NativeLanceRewriteLease extends CompactionWorkerResources.Lease {
    /** Original host suballocation for the SDK stage, not a second task or grant. */
    record Budget(long nativeBytes) {
        public Budget {
            if (nativeBytes <= 0) throw new IllegalArgumentException("Original Native rewrite budget is absent");
        }
        public void requireWithin(StageResourceGrant grant) {
            if (nativeBytes > grant.getNativeMemoryBytes()) {
                throw new IllegalArgumentException("Native rewrite exceeds its original task grant");
            }
        }
    }

    /** Worker-owned actual Native SDK output and original V306 physical transfer. No terminal/drain claim. */
    interface Resources {
        CompactionStage.Receipt rewrite(LanceCompactionAuthority.Stage original, Runnable requireActive);
    }

    Optional<Budget> nativeRewriteBudget();

    CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive, Resources resources);
}
