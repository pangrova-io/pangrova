package org.pangrova.coordinator.feature;

import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;

/**
 * Reads the exact current registered identity of one governed model from its owning registry.
 * Implementations must reject an absent, revoked, foreign or superseded revision; they must never
 * synthesize an incarnation or a configuration version the registry does not hold.
 */
@FunctionalInterface
public interface FeatureExportModelIdentity {

    /**
     * Returns the current immutable identity of one registered model.
     *
     * @param tenantId authenticated tenant of the original export request
     * @param user     authenticated principal that must still hold current model usage
     * @param kind     exact model kind required by the planned invocation
     * @param logicalName exact logical model name compiled into the export plan
     * @param deadline absolute request deadline; implementations must not extend it
     * @throws RuntimeException when the model is absent, unreadable, of another kind or not registered for export
     */
    ModelSnapshot require(String tenantId, UserIdentity user, AiModelKind kind, String logicalName,
            Instant deadline);
}
