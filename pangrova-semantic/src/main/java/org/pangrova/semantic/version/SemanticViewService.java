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
package org.pangrova.semantic.version;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.semantic.api.exception.SemanticStoreException;
import org.pangrova.semantic.api.identity.SemanticViewId;
import org.pangrova.semantic.api.publication.SemanticViewPublication;
import org.pangrova.semantic.api.enums.SemanticViewValidationState;
import org.pangrova.semantic.api.version.SemanticViewAccess;
import org.pangrova.semantic.api.version.SemanticViewOperations;
import org.pangrova.semantic.api.version.SemanticViewStore;
import org.pangrova.semantic.api.version.SemanticViewVersion;
import org.pangrova.semantic.api.version.SemanticViewVersionStatus;
import org.pangrova.semantic.validation.SemanticViewDefinitionValidator;

import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;

/** Governed Semantic View metadata operations; this service never reads table data. */
public final class SemanticViewService implements SemanticViewOperations {

    private static final int MAX_SHOW_ROWS = 10_000;

    private final SemanticViewStore store;
    private final SemanticViewAccess access;
    private final SemanticViewDefinitionValidator definitionValidator;
    private final Clock clock;

    public SemanticViewService(
            SemanticViewStore store,
            AccessControl accessControl) {
        this(store, new SemanticViewPolicy(accessControl),
                new SemanticViewDefinitionValidator(), Clock.systemUTC());
    }

    /** The caller must bind the store and the selected policy to this statement only. */
    public static SemanticViewService forStatement(SemanticViewStore store, SemanticViewAccess access) {
        return new SemanticViewService(store, access, new SemanticViewDefinitionValidator(), Clock.systemUTC());
    }

    private SemanticViewService(
            SemanticViewStore store,
            SemanticViewAccess access,
            SemanticViewDefinitionValidator definitionValidator,
            Clock clock) {
        this.store = Objects.requireNonNull(store, "store");
        this.access = Objects.requireNonNull(access, "access");
        this.definitionValidator = Objects.requireNonNull(
                definitionValidator, "definitionValidator must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public SemanticViewVersion create(
            UserIdentity user, SemanticViewId id, long version, String definitionJson, boolean ifNotExists) {
        access.requireActor(user, id.tenantId());
        access.checkCreate(user, id);
        var validated = definitionValidator.validate(definitionJson);
        authorizeSources(user, id.tenantId(), validated.sources());
        SemanticViewVersion candidate = new SemanticViewVersion(
                id, version, user.principal(),
                validated.canonicalJson(), validated.sha256(),
                SemanticViewValidationState.VALIDATED, null, clock.instant().truncatedTo(ChronoUnit.MICROS));
        return createIdempotently(user, candidate, ifNotExists);
    }

    @Override
    public SemanticViewPublication publish(
            UserIdentity user, SemanticViewId id, long version, OptionalLong expectedPublicationEpoch) {
        access.requireActor(user, id.tenantId());
        access.checkPublish(user, id);
        SemanticViewVersion stored = store.findVersion(id, version, SemanticViewStore.Purpose.PUBLISH)
                .orElseThrow(() -> invalid("Semantic View version does not exist"));
        if (stored.validationState() != SemanticViewValidationState.VALIDATED) {
            throw invalid("Semantic View version is not validated");
        }
        var validated = definitionValidator.validate(stored.definitionJson());
        if (!validated.sha256().equals(stored.definitionSha256())) {
            throw invalid("Semantic View definition checksum is invalid");
        }
        authorizeSources(user, id.tenantId(), validated.sources());
        return store.publishVersion(
                stored, expectedPublicationEpoch,
                user.principal(), clock.instant().truncatedTo(ChronoUnit.MICROS))
                .orElseThrow(() -> new PangrovaException(
                        PangrovaErrorCode.METADATA_STALE_EPOCH,
                        "Semantic View publication epoch changed; refresh and retry"));
    }

    @Override
    public List<SemanticViewVersionStatus> show(
            UserIdentity user, String tenantId, String catalog, String schema) {
        access.requireActor(user, tenantId);
        access.checkShow(user, tenantId, catalog, schema);
        List<SemanticViewVersionStatus> statuses = store.listVersionStatuses(
                tenantId, catalog, schema, MAX_SHOW_ROWS + 1);
        access.requireActor(user, tenantId);
        if (statuses.size() > MAX_SHOW_ROWS) {
            throw new PangrovaException(
                    PangrovaErrorCode.COORDINATOR_MEMORY_EXCEEDED,
                    "SHOW SEMANTIC VIEWS exceeds the 10000-row control-plane limit");
        }
        return statuses;
    }

    private SemanticViewVersion createIdempotently(
            UserIdentity user, SemanticViewVersion candidate, boolean ifNotExists) {
        var existing = store.findVersion(
                candidate.id(), candidate.version(), SemanticViewStore.Purpose.CREATE);
        access.requireActor(user, candidate.id().tenantId());
        if (existing.isPresent()) {
            return acceptExisting(existing.orElseThrow(), candidate, ifNotExists);
        }
        try {
            var created = store.createVersion(candidate, ifNotExists);
            access.requireActor(user, candidate.id().tenantId());
            return created;
        } catch (SemanticStoreException race) {
            if (ifNotExists) {
                access.requireActor(user, candidate.id().tenantId());
                var raced = store.findVersion(
                        candidate.id(), candidate.version(), SemanticViewStore.Purpose.CREATE);
                access.requireActor(user, candidate.id().tenantId());
                if (raced.isPresent()) {
                    return acceptExisting(raced.orElseThrow(), candidate, true);
                }
            }
            throw race;
        }
    }

    private static SemanticViewVersion acceptExisting(
            SemanticViewVersion existing,
            SemanticViewVersion candidate,
            boolean ifNotExists) {
        if (ifNotExists && existing.definitionSha256().equals(candidate.definitionSha256())) {
            return existing;
        }
        throw invalid("Semantic View version already exists with different content");
    }

    private void authorizeSources(UserIdentity user, String tenantId, List<QualifiedTableName> sources) {
        for (QualifiedTableName source : sources) {
            access.checkSource(user, tenantId, source);
        }
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
