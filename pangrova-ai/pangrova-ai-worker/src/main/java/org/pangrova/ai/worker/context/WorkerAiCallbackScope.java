/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.ai.worker.context;

import org.pangrova.function.api.runtime.FunctionCallbackCosts;
import org.pangrova.function.api.runtime.FunctionCallbackScope;

import java.util.function.Supplier;

/** Binds the canonical Native callback authority for AI SQL function evaluation. */
public final class WorkerAiCallbackScope implements FunctionCallbackScope {

    private static final ThreadLocal<FunctionCallbackCosts> CURRENT = new ThreadLocal<>();

    /** Captures the owner before dispatch to provider threads. */
    public static FunctionCallbackCosts currentCosts() {
        return CURRENT.get();
    }

    @Override
    public <T> T call(byte[] canonicalExecutionContext, FunctionCallbackCosts costs, Supplier<T> callback) {
        var previous = CURRENT.get();
        CURRENT.set(java.util.Objects.requireNonNull(costs));
        try {
            return AiExecutionContext.callWith(
                    AiExecutionContext.fromCanonicalCallback(canonicalExecutionContext), callback);
        } finally {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        }
    }
}
