package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.ai.control.model.AiModelExecutionAdmission;
import org.pangrova.ai.control.model.AiModelRegistry;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.parser.api.ast.statement.CreateAiModelStatement;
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
import java.util.Set;
import java.util.function.BiFunction;

/**
 * Executes CREATE AI MODEL by binding the requested configuration to one exact
 * active Worker deployment and registering it in the {@link AiModelRegistry}.
 */
public final class CreateAiModelTask implements MetadataTask<CreateAiModelStatement> {

    private static final Set<String> SUPPORTED_PROPERTIES = Set.of(
            "kind", "provider", "endpoint", "model", "capabilities",
            "max_output_tokens", "max_media_bytes", "authentication", "api_key_secret",
            "max_batch_size", "max_requests_per_second");
    private static final int DEFAULT_MAX_REQUESTS_PER_SECOND = 100;

    private final AiModelRegistry registry;
    private final BiFunction<String, CapabilityRef, ModelAvailability> modelResolver;

    /** Binds catalog publication and Worker deployment resolution to their owning authorities. */
    public CreateAiModelTask(
            AiModelRegistry registry,
            BiFunction<String, CapabilityRef, ModelAvailability> modelResolver) {
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        this.modelResolver = Objects.requireNonNull(
                modelResolver, "modelResolver must not be null");
    }

    @Override
    public StatementResult execute(
            CreateAiModelStatement statement,
            StatementExecutionContext context) {
        UserIdentity user = AiModelDdlSupport.requireIdentity(context, "CREATE AI MODEL");
        registry.authorizeCreate(statement.modelName(), user);
        Map<String, String> props = statement.properties();
        AiModelDdlSupport.requireSupportedProperties(props, SUPPORTED_PROPERTIES, "AI model");
        String provider = AiModelDdlSupport.requireProperty(props, "provider", "AI model");
        String endpoint = AiModelDdlSupport.requireProperty(props, "endpoint", "AI model");
        String upstreamModel = AiModelDdlSupport.requireProperty(props, "model", "AI model");
        AiModelKind kind = AiModelDdlSupport.kind(
                AiModelDdlSupport.requireProperty(props, "kind", "AI model"));
        List<String> capabilities = AiModelDdlSupport.capabilities(
                AiModelDdlSupport.requireProperty(props, "capabilities", "AI model"));
        int maxOutputTokens = AiModelDdlSupport.parsePositiveInt(
                AiModelDdlSupport.requireProperty(props, "max_output_tokens", "AI model"),
                "max_output_tokens", "AI model");
        long maxMediaBytes = maxMediaBytes(props, kind);
        String apiKeySecret = AiModelDdlSupport.apiKeySecret(props);
        Integer requestedMaxBatchSize = props.containsKey("max_batch_size")
                ? AiModelDdlSupport.parsePositiveInt(
                        props.get("max_batch_size"), "max_batch_size", "AI model")
                : null;
        int maxRequestsPerSecond = AiModelDdlSupport.parsePositiveInt(
                props.getOrDefault("max_requests_per_second",
                        Integer.toString(DEFAULT_MAX_REQUESTS_PER_SECOND)),
                "max_requests_per_second", "AI model");

        ModelAvailability availability = modelResolver.apply(
                statement.modelName(), AiModelExecutionAdmission.capability(kind));
        int maxBatchSize = requestedMaxBatchSize != null
                ? requestedMaxBatchSize
                : Math.toIntExact(availability.getLimits().getMaxBatchItems());
        AiModelCatalogDescriptor requested = new AiModelCatalogDescriptor(
                statement.modelName(), kind,
                new AiModelCatalogDescriptor.ProviderRoute(provider, endpoint, apiKeySecret),
                new AiModelCatalogDescriptor.GenerationContract(
                        upstreamModel, capabilities, maxOutputTokens, maxMediaBytes),
                new AiModelCatalogDescriptor.ServingLimits(maxBatchSize, maxRequestsPerSecond),
                0,
                AiModelCatalogDescriptor.DeploymentFence.unbound());
        AiModelCatalogDescriptor descriptor =
                AiModelExecutionAdmission.bind(requested, availability);
        registry.create(descriptor, user);

        TypedRow row = TypedRow.builder()
                .putString("result", "AI model '" + statement.modelName() + "' created")
                .build();
        return new StatementResult(List.of(row), List.of("result"), null, StatementCategory.DDL);
    }

    private static long maxMediaBytes(Map<String, String> properties, AiModelKind kind) {
        String configured = properties.get("max_media_bytes");
        long maxMediaBytes = configured == null ? 0L : AiModelDdlSupport.parseNonNegativeLong(
                configured, "max_media_bytes", "AI model");
        if (kind == AiModelKind.MULTIMODAL) {
            if (configured == null || maxMediaBytes <= 0) {
                throw new IllegalArgumentException(
                        "MULTIMODAL model property max_media_bytes must be positive");
            }
            return maxMediaBytes;
        }
        if (maxMediaBytes != 0) {
            throw new IllegalArgumentException(
                    "AI_COMPLETE model must not declare a media-byte limit");
        }
        return 0L;
    }
}
