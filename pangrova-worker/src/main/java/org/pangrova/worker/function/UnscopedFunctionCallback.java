package org.pangrova.worker.function;

import org.pangrova.function.api.runtime.FunctionCallbackCosts;
import org.pangrova.function.api.runtime.FunctionCallbackScope;

import java.util.function.Supplier;

/** Default scope for ordinary functions when no capability scope is installed. */
final class UnscopedFunctionCallback implements FunctionCallbackScope {
    @Override
    public <T> T call(byte[] canonicalExecutionContext, FunctionCallbackCosts costs, Supplier<T> callback) {
        return callback.get();
    }
}
