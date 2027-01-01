package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.ai.control.exception.ModelNotFoundException;
import org.pangrova.coordinator.feature.FeatureExportModelIdentity;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Exact current model identity for one governed export, read from the Meta model registry under
 * the original export tenant, principal and deadline. The same owner read answers live SQL model
 * usage; this never widens it and never synthesizes a revision the registry does not hold.
 */
final class MetaExportModelIdentity implements FeatureExportModelIdentity {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;

    MetaExportModelIdentity(CoordinatorMetaRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "Export model identity requires MetaServer");
    }

    @Override
    public ModelSnapshot require(String tenantId, UserIdentity user, AiModelKind kind,
                                 String logicalName, Instant deadline) {
        Objects.requireNonNull(user, "Authenticated export model principal required");
        Objects.requireNonNull(kind, "Export model kind required");
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        if (kind == AiModelKind.EMBEDDING) {
            var rows = runtime.embeddingAuthority().read(tenantId, user.principal(), Optional.of(logicalName),
                    false, deadline, workflow).orElseThrow(() ->
                        new AuthorizationDeniedException("Export model requires USAGE_MODEL"));
            if (rows.size() != 1) throw new ModelNotFoundException(logicalName);
            var selected = MetaEmbeddingRegistry.decode(rows.get(0));
            workflow.requireLive();
            var descriptor = selected.descriptor();
            return new ModelSnapshot(descriptor.name(), selected.incarnationId(), descriptor.version(),
                    descriptor.deploymentVersion(), descriptor.deploymentSignatureSha256());
        }
        var expected = MetaAiModelRegistry.protoKind(kind);
        var rows = runtime.aiModelAuthority().read(tenantId, user.principal(), Optional.of(logicalName),
                Optional.of(expected), false, deadline, workflow).orElseThrow(() ->
                    new AuthorizationDeniedException("Export model requires USAGE_MODEL"));
        if (rows.size() != 1 || rows.get(0).getKind() != expected) {
            throw new ModelNotFoundException(logicalName);
        }
        var selected = MetaAiModelRegistry.decode(rows.get(0));
        workflow.requireLive();
        var descriptor = selected.descriptor();
        if (descriptor.kind() != kind) throw new ModelNotFoundException(logicalName);
        return new ModelSnapshot(descriptor.name(), selected.incarnationId(), descriptor.version(),
                descriptor.deploymentVersion(), descriptor.deploymentSignatureSha256());
    }
}
