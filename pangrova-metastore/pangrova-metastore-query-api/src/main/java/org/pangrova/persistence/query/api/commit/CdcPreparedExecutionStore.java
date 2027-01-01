package org.pangrova.persistence.query.api.commit;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.util.List;

/** The original prepared CDC execution authority, independent of its storage implementation. */
@Internal
public interface CdcPreparedExecutionStore {
    /** Atomically retains every original joined task or none; no connector side effect is authorized here. */
    void record(CdcPreparedExecution prepared);

    /** One original retained receipt, with its immutable original ownership and commit identity. */
    record RetainedTask(String originalOwner, String originalIncarnation, long originalToken,
            String commitFingerprint, CdcPreparedExecution.JoinedTask joinedTask) { }

    /** Bounded observation; neither a mutation grant nor proof of a missing execution is inferred. */
    List<RetainedTask> observe(String executionId);

    /** Rechecks the original cohort and checkpoint in the same transaction as confirming recovery. */
    boolean confirmRecovered(ExecutionAnchor claim, List<RetainedTask> observed);
}
