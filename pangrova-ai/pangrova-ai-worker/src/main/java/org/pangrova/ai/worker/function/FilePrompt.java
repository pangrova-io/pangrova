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
package org.pangrova.ai.worker.function;

import org.pangrova.ai.api.enums.AiFailureCategory;
import org.pangrova.ai.api.enums.Modality;
import org.pangrova.ai.api.exception.AiInvocationException;
import org.pangrova.ai.api.invocation.ContentPart;
import org.pangrova.ai.api.invocation.MultimodalPrompt;
import org.pangrova.ai.worker.function.file.FileStruct;
import org.pangrova.types.value.ColumnValue;

/** Constructs a prompt from the SQL scalar arguments and their governed FILE reference. */
final class FilePrompt {
    private FilePrompt() {}

    /** A specialized media function must not send an unrelated FILE modality to inference. */
    static MultimodalPrompt forMedia(String function, String text, ColumnValue file, Modality modality) {
        var reference = FileStruct.decodeReference(file);
        String mime = reference.mimeType();
        boolean matches = switch (modality) {
            case IMAGE -> mime.startsWith("image/");
            case DOCUMENT -> mime.startsWith("application/") || mime.startsWith("text/");
            case AUDIO -> mime.startsWith("audio/");
            default -> throw new IllegalArgumentException("Unsupported media function modality: " + modality);
        };
        if (!matches) {
            throw new AiInvocationException(AiFailureCategory.CAPABILITY_MISMATCH, false,
                    function + " requires " + modality + " FILE content; got " + mime);
        }
        return MultimodalPrompt.of(text, new ContentPart.FileRef(reference));
    }

    static MultimodalPrompt from(String text, ColumnValue file) {
        var reference = FileStruct.decodeReference(file);
        return reference == null ? MultimodalPrompt.ofText(text)
                : MultimodalPrompt.of(text, new ContentPart.FileRef(reference));
    }
}
