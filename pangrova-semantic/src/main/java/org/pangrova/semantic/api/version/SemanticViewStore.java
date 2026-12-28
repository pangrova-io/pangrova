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
import org.pangrova.semantic.api.publication.SemanticViewPublication;

import org.pangrova.common.api.annotation.Experimental;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/** Durable metadata contract for immutable Semantic View versions and their active pointer. */
@Experimental
public interface SemanticViewStore {

    /** Return only an acknowledged version, preserving the original author and timestamp on a matched race. */
    SemanticViewVersion createVersion(SemanticViewVersion version, boolean ifNotExists);

    /** The operation selects the privilege and the permitted authoritative read. */
    enum Purpose { CREATE, PUBLISH }

    Optional<SemanticViewVersion> findVersion(SemanticViewId id, long version, Purpose purpose);

    /** Return the bounded status projection, or fail if a complete result cannot fit. */
    List<SemanticViewVersionStatus> listVersionStatuses(
            String tenantId, String catalogName, String schemaName, int limit);

    /**
     * Publishes a validated version under compare-and-set semantics.
     * An empty expectation means the caller requires no current publication.
     * Returns the exact committed publication, or empty when the fence did not match.
     */
    Optional<SemanticViewPublication> publishVersion(
            SemanticViewVersion target,
            OptionalLong expectedPublicationEpoch,
            String publishedBy,
            Instant publishedAt);
}
