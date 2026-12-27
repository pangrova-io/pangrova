package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerResponse;

import java.time.Instant;

/** One immutable entered mutation. Missing on a current read cut does not close an unknown original proposal. */
@Internal
public final class ExecutionOwnerOperation {
    private final ExecutionOwnerClient client;
    private final ExecutionOwnerMutationRequest original;
    private boolean entered;
    private boolean settled;

    ExecutionOwnerOperation(ExecutionOwnerClient client, ExecutionOwnerMutationRequest original) {
        this.client = client;
        this.original = original;
    }

    public ExecutionOwnerMutationRequest original() { return original.toBuilder().build(); }

    /** One original submission only; transport loss never resends. */
    public synchronized ExecutionOwnerMutationResponse submit() {
        if (entered) throw new IllegalStateException("Original execution owner operation already entered");
        client.claim(this, original.getExecutionId());
        entered = true;
        var result = client.mutate(original);
        settled = result.hasReceipt() || result.hasRejected();
        if (settled) client.releaseClaim(this, original.getExecutionId());
        return result;
    }

    /** Fresh status deadline, exact immutable original bytes. Missing/unavailable leaves it entered. */
    public synchronized ResolveExecutionOwnerResponse resolve(Instant deadline) {
        if (!entered || settled) throw new IllegalStateException("No unresolved execution owner operation");
        var status = client.resolve(original, deadline);
        if (status.hasReceipt()) {
            settled = true;
            client.releaseClaim(this, original.getExecutionId());
        }
        return status;
    }

    public synchronized boolean unresolved() { return entered && !settled; }
}
