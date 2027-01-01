package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.ai.control.exception.VersionConflictException;
import org.pangrova.ai.control.model.AiModelAlterTarget;
import org.pangrova.ai.control.model.AiModelExecutionAdmission;
import org.pangrova.ai.control.model.AiModelRegistry;
import org.pangrova.ai.control.model.AiModelRevision;
import org.pangrova.ai.control.model.AiModelUpdateRequest;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.parser.api.ast.statement.AlterAiModelStatement;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.ModelAvailability;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;

/** Executes a version-fenced ALTER and persists a newly bound Worker deployment. */
public final class AlterAiModelTask implements MetadataTask<AlterAiModelStatement> {

    private static final String EXPECTED_VERSION = "expected_version";
    private static final Set<String> SUPPORTED_PROPERTIES = Set.of(
            EXPECTED_VERSION, "endpoint", "api_key_secret",
            "max_batch_size", "max_requests_per_second");

    private final AiModelRegistry registry;
    private final BiFunction<String, CapabilityRef, ModelAvailability> modelResolver;

    /** Binds catalog publication and Worker deployment resolution to their owning authorities. */
    public AlterAiModelTask(
            AiModelRegistry registry,
            BiFunction<String, CapabilityRef, ModelAvailability> modelResolver) {
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        this.modelResolver = Objects.requireNonNull(
                modelResolver, "modelResolver must not be null");
    }

    @Override
    public StatementResult execute(
            AlterAiModelStatement statement,
            StatementExecutionContext context) {
        UserIdentity user = AiModelDdlSupport.requireIdentity(context, "ALTER AI MODEL");
        AiModelAlterTarget target = registry.prepareAlter(statement.modelName(), user);
        Map<String, String> properties = statement.properties();
        AiModelDdlSupport.requireSupportedProperties(properties, SUPPORTED_PROPERTIES, "AI model");
        int expectedVersion = AiModelDdlSupport.parseNonNegativeInt(
                AiModelDdlSupport.requireProperty(properties, EXPECTED_VERSION, "AI model"),
                EXPECTED_VERSION, "AI model");
        AiModelCatalogDescriptor current = target.descriptor();
        if (current.version() != expectedVersion) {
            throw new VersionConflictException(
                    statement.modelName(), expectedVersion, current.version());
        }
        AiModelUpdateRequest update = updateRequest(properties);
        AiModelCatalogDescriptor requested = AiModelRevision.applyUpdate(current, update);
        ModelAvailability availability = modelResolver.apply(
                statement.modelName(), AiModelExecutionAdmission.capability(current.kind()));
        AiModelCatalogDescriptor bound = AiModelExecutionAdmission.bind(requested, availability);
        AiModelCatalogDescriptor stored = registry.alter(target, bound, user);
        return result(stored);
    }

    private static AiModelUpdateRequest updateRequest(Map<String, String> properties) {
        return new AiModelUpdateRequest(
                optional(properties, "endpoint"),
                optional(properties, "api_key_secret"),
                optionalPositiveInt(properties, "max_batch_size"),
                optionalPositiveInt(properties, "max_requests_per_second"));
    }

    private static Optional<String> optional(Map<String, String> properties, String name) {
        return Optional.ofNullable(properties.get(name));
    }

    private static Optional<Integer> optionalPositiveInt(
            Map<String, String> properties, String name) {
        return optional(properties, name).map(value ->
                AiModelDdlSupport.parsePositiveInt(value, name, "AI model"));
    }

    private static StatementResult result(AiModelCatalogDescriptor stored) {
        TypedRow row = TypedRow.builder()
                .putString("result", "AI model '" + stored.name()
                        + "' altered to version " + stored.version())
                .build();
        return new StatementResult(
                List.of(row), List.of("result"), null, StatementCategory.DDL);
    }
}
