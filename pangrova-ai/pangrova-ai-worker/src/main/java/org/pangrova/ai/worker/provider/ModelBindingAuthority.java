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
package org.pangrova.ai.worker.provider;

import org.pangrova.ai.api.enums.AiOperation;

/**
 * The Worker's live answer to "which serving deployment do I currently bind this
 * model operation to". A durable plan carries the digest that was advertised at
 * dispatch time; executing it against a different provider route, credential
 * reference or capability contract must be refused rather than silently served.
 */
@FunctionalInterface
public interface ModelBindingAuthority {

    /** Computes the exact deployment binding digest for one live configured model operation. */
    byte[] bindingContract(String modelName, AiOperation operation);
}
