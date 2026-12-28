/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.semantic.api.version;

import org.pangrova.semantic.api.identity.SemanticViewId;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.semantic.api.enums.SemanticViewValidationState;
import org.pangrova.semantic.validation.SemanticViewDefinitionValidator;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Immutable, validated definition version of a governed Semantic View. */
public record SemanticViewVersion(
        SemanticViewId id,
        long version,
        String ownerPrincipal,
        String definitionJson,
        String definitionSha256,
        SemanticViewValidationState validationState,
        String validationMessage,
        Instant createdAt) {

    /** Derive source identities only from the original canonical definition with a matching content digest. */
    public List<QualifiedTableName> requireCanonicalSources() {
        var verified = new SemanticViewDefinitionValidator().validate(definitionJson);
        if (!verified.canonicalJson().equals(definitionJson) || !verified.sha256().equals(definitionSha256)) {
            throw new PangrovaException(PangrovaErrorCode.SEMANTIC_STORE_ERROR,
                    "Semantic View does not match its canonical definition and checksum");
        }
        return verified.sources();
    }

    public SemanticViewVersion {
        Objects.requireNonNull(id, "id must not be null");
        if (version <= 0) {
            throw new IllegalArgumentException("version must be positive");
        }
        requireText(ownerPrincipal, "ownerPrincipal");
        requireText(definitionJson, "definitionJson");
        Sha256Digests.requireSha256(definitionSha256, "definitionSha256");
        Objects.requireNonNull(validationState, "validationState must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        if (validationState == SemanticViewValidationState.VALIDATED) {
            if (validationMessage != null) {
                throw new IllegalArgumentException(
                        "validated Semantic View must not have a validationMessage");
            }
        } else {
            requireText(validationMessage, "validationMessage");
        }
    }
}
