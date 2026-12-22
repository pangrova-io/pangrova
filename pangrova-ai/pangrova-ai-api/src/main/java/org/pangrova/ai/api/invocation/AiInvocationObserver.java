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
package org.pangrova.ai.api.invocation;

import org.pangrova.ai.api.exception.AiInvocationException;
import org.pangrova.common.api.annotation.Experimental;

/**
 * Receives terminal events for unified AI invocations. Optional observers implement this
 * contract using the AI API alone and register through {@link java.util.ServiceLoader}.
 * The Worker retains responsibility for its built-in observer and for delivery.
 */
@Experimental
public interface AiInvocationObserver {

    void onSuccess(AiInvocationRequest request, AiInvocationResult result);

    void onFailure(AiInvocationRequest request, AiInvocationException failure);

    /** Returns an observer that deliberately discards terminal events. */
    static AiInvocationObserver noop() {
        return new AiInvocationObserver() {
            @Override
            public void onSuccess(AiInvocationRequest request, AiInvocationResult result) {}

            @Override
            public void onFailure(AiInvocationRequest request, AiInvocationException failure) {}
        };
    }
}
