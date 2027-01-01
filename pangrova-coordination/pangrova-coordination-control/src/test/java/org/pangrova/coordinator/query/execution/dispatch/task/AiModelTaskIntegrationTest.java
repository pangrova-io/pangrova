package org.pangrova.coordinator.query.execution.dispatch.task;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.ai.control.exception.EmbeddingRegistryAccessDeniedException;
import org.pangrova.ai.control.exception.ModelAlreadyExistsException;
import org.pangrova.ai.control.exception.VersionConflictException;
import org.pangrova.ai.control.model.AiModelExecutionAdmission;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.testinfra.InMemoryAiModelRegistry;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.statement.AlterAiModelStatement;
import org.pangrova.parser.api.ast.statement.CreateAiModelStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.v2.CapabilityLimits;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.ModelAvailability;
import org.pangrova.protocol.v2.ModelCapabilityContract;
import org.pangrova.protocol.v2.VersionedRef;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;

import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.result.CoordinatorResultTestAccess.withControlResult;

class AiModelTaskIntegrationTest {

    private static final UserIdentity ADMIN = new UserIdentity(
            "admin", Set.of("ai_admin"), Map.of("tenant_id", "tenant-1"), Instant.now());
    private static final UserIdentity USER = new UserIdentity(
            "reader", Set.of("ai_user"), Map.of("tenant_id", "tenant-1"), Instant.now());

    @Test
    void parserToCreateTaskPersistsBoundCompleteModel() {
        InMemoryAiModelRegistry registry = registry();
        ModelAvailability availability = availability(
                "catalog_chat", AiModelKind.AI_COMPLETE, 1024, 0, 16, "model-v7", 4);
        CreateAiModelTask task = new CreateAiModelTask(
                registry, (model, capability) -> availability);
        CreateAiModelStatement statement = (CreateAiModelStatement) new AntlrSqlParser()
                .parse("CREATE AI MODEL catalog_chat ("
                        + "kind = 'AI_COMPLETE', "
                        + "provider = 'openai-compatible', "
                        + "endpoint = 'https://example.test/v1/chat', "
                        + "model = 'upstream-chat', "
                        + "capabilities = 'text-generation,json-output', "
                        + "max_output_tokens = 1024, "
                        + "api_key_secret = 'vault://chat-key', "
                        + "max_batch_size = 16, "
                        + "max_requests_per_second = 50)");

        StatementResult result = task.execute(statement, context(ADMIN));

        withControlResult(result, root -> {
            assertThat(root.getRowCount()).isOne();
            assertThat(root.getVector("result").getObject(0).toString())
                    .contains("AI model 'catalog_chat' created");
        });
        AiModelCatalogDescriptor stored = registry.find("catalog_chat", ADMIN).orElseThrow();
        assertThat(stored.kind()).isEqualTo(AiModelKind.AI_COMPLETE);
        assertThat(stored.provider()).isEqualTo("openai-compatible");
        assertThat(stored.model()).isEqualTo("upstream-chat");
        assertThat(stored.capabilities()).containsExactly("json-output", "text-generation");
        assertThat(stored.maxOutputTokens()).isEqualTo(1024);
        assertThat(stored.maxMediaBytes()).isZero();
        assertThat(stored.maxBatchSize()).isEqualTo(16);
        assertThat(stored.maxRequestsPerSecond()).isEqualTo(50);
        assertThat(stored.version()).isZero();
        assertThat(stored.deploymentVersion()).isEqualTo("model-v7");
        assertThat(stored.deploymentSignatureSha256()).isEqualTo("04" + "00".repeat(31));
    }

    @Test
    void parserToCreateTaskPersistsMultimodalMediaContract() {
        InMemoryAiModelRegistry registry = registry();
        ModelAvailability availability = availability(
                "catalog_vision", AiModelKind.MULTIMODAL, 2048, 4096, 8, "vision-v3", 3);
        CreateAiModelTask task = new CreateAiModelTask(
                registry, (model, capability) -> availability);
        CreateAiModelStatement statement = (CreateAiModelStatement) new AntlrSqlParser()
                .parse("CREATE AI MODEL catalog_vision ("
                        + "kind = 'MULTIMODAL', "
                        + "provider = 'openai-compatible', "
                        + "endpoint = 'https://example.test/v1/vision', "
                        + "model = 'upstream-vision', "
                        + "capabilities = 'vision', "
                        + "max_output_tokens = 2048, "
                        + "max_media_bytes = 4096, "
                        + "api_key_secret = 'vault://vision-key', "
                        + "max_batch_size = 8, "
                        + "max_requests_per_second = 25)");

        task.execute(statement, context(ADMIN));

        AiModelCatalogDescriptor stored = registry.find("catalog_vision", ADMIN).orElseThrow();
        assertThat(stored.kind()).isEqualTo(AiModelKind.MULTIMODAL);
        assertThat(stored.maxMediaBytes()).isEqualTo(4096);
        assertThat(stored.deploymentVersion()).isEqualTo("vision-v3");
    }

    @Test
    void createRejectsWrongOrIncompleteKindBeforeWorkerResolution() {
        AtomicBoolean resolverCalled = new AtomicBoolean();
        CreateAiModelTask task = new CreateAiModelTask(registry(), (model, capability) -> {
            resolverCalled.set(true);
            return availability("catalog_chat", AiModelKind.AI_COMPLETE, 1024, 0, 32, "v7", 4);
        });
        String base = "CREATE AI MODEL catalog_chat (provider = 'p', "
                + "endpoint = 'https://example.test/v1', model = 'm', "
                + "capabilities = 'text-generation', "
                + "api_key_secret = 'vault://key', ";
        assertThatThrownBy(() -> task.execute((CreateAiModelStatement) new AntlrSqlParser()
                .parse(base + "kind = 'EMBEDDING', max_output_tokens = 1024)"), context(ADMIN)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("AI_COMPLETE or MULTIMODAL");
        assertThatThrownBy(() -> task.execute((CreateAiModelStatement) new AntlrSqlParser()
                .parse(base + "kind = 'MULTIMODAL', max_output_tokens = 1024)"), context(ADMIN)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max_media_bytes");
        assertThatThrownBy(() -> task.execute((CreateAiModelStatement) new AntlrSqlParser()
                .parse(base + "kind = 'AI_COMPLETE', max_output_tokens = 1024, "
                        + "max_media_bytes = 8)"), context(ADMIN)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("media-byte");
        assertThatThrownBy(() -> task.execute((CreateAiModelStatement) new AntlrSqlParser()
                .parse(base + "kind = 'AI_COMPLETE', max_output_tokens = 0)"), context(ADMIN)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("positive");
        assertThat(resolverCalled).isFalse();
    }

    @Test
    void createBindsKindAndLimitsToWorkerAdvertisementOrRefuses() {
        InMemoryAiModelRegistry registry = registry();
        CreateAiModelTask wrongCapability = new CreateAiModelTask(registry,
                (model, capability) -> availability(
                        "catalog_chat", AiModelKind.MULTIMODAL, 1024, 0, 32, "v7", 4));
        assertThatThrownBy(() -> wrongCapability.execute(
                new CreateAiModelStatement("catalog_chat", createProperties()), context(ADMIN)))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("generation output");
        assertThat(registry.snapshot()).isEmpty();

        CreateAiModelTask wrongLimits = new CreateAiModelTask(registry,
                (model, capability) -> availability(
                        "catalog_chat", AiModelKind.AI_COMPLETE, 512, 0, 32, "v7", 4));
        assertThatThrownBy(() -> wrongLimits.execute(
                new CreateAiModelStatement("catalog_chat", createProperties()), context(ADMIN)))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("max output tokens");
        assertThat(registry.snapshot()).isEmpty();
    }

    @Test
    void unauthenticatedAndUnauthorizedCreatesFailBeforeWorkerResolution() {
        AtomicBoolean resolverCalled = new AtomicBoolean();
        CreateAiModelTask task = new CreateAiModelTask(registry(), (model, capability) -> {
            resolverCalled.set(true);
            return availability("catalog_chat", AiModelKind.AI_COMPLETE, 1024, 0, 32, "v7", 4);
        });
        assertAccessDenied(() -> task.execute(
                new CreateAiModelStatement("catalog_chat", createProperties()), context(null)));
        assertThatThrownBy(() -> task.execute(
                new CreateAiModelStatement("catalog_chat", createProperties()), context(USER)))
                .isInstanceOf(EmbeddingRegistryAccessDeniedException.class);
        assertThat(resolverCalled).isFalse();
    }

    @Test
    void crossTenantWriteIsDeniedBeforeWorkerResolution() {
        InMemoryAiModelRegistry registry = new InMemoryAiModelRegistry(user ->
                "tenant-1".equals(user.attributes().get("tenant_id"))
                        ? java.util.List.of(
                                PrivilegeGrant.of("model_grant_fixture", Privilege.MANAGE_MODEL,
                                        "MODEL", "*", null, null, null),
                                PrivilegeGrant.of("model_grant_fixture", Privilege.USAGE_MODEL,
                                        "MODEL", "*", null, null, null))
                        : java.util.List.of());
        AtomicBoolean resolverCalled = new AtomicBoolean();
        CreateAiModelTask task = new CreateAiModelTask(registry, (model, capability) -> {
            resolverCalled.set(true);
            return availability("catalog_chat", AiModelKind.AI_COMPLETE, 1024, 0, 32, "v7", 4);
        });
        UserIdentity foreignTenant = new UserIdentity(
                "admin", Set.of("ai_admin"), Map.of("tenant_id", "tenant-2"), Instant.now());

        assertThatThrownBy(() -> task.execute(
                new CreateAiModelStatement("catalog_chat", createProperties()),
                context(foreignTenant)))
                .isInstanceOf(EmbeddingRegistryAccessDeniedException.class);
        assertThat(resolverCalled).isFalse();
        assertThat(registry.snapshot()).isEmpty();
    }

    @Test
    void duplicateCreateFailsClosedWithoutReplacingExistingRevision() {
        InMemoryAiModelRegistry registry = registry();
        ModelAvailability availability = availability(
                "catalog_chat", AiModelKind.AI_COMPLETE, 1024, 0, 32, "v7", 4);
        CreateAiModelTask task = new CreateAiModelTask(registry, (model, capability) -> availability);
        CreateAiModelStatement statement = new CreateAiModelStatement(
                "catalog_chat", createProperties());
        task.execute(statement, context(ADMIN));
        AiModelCatalogDescriptor original = registry.find("catalog_chat", ADMIN).orElseThrow();

        assertThatThrownBy(() -> task.execute(statement, context(ADMIN)))
                .isInstanceOf(ModelAlreadyExistsException.class);
        assertThat(registry.find("catalog_chat", ADMIN)).contains(original);
    }

    @Test
    void anonymousLoopbackCreateOmitsSecretAndRejectsRemotePlaintext() {
        InMemoryAiModelRegistry registry = registry();
        CreateAiModelTask task = new CreateAiModelTask(registry,
                (model, capability) -> availability(
                        "catalog_chat", AiModelKind.AI_COMPLETE, 1024, 0, 32, "v7", 4));
        assertThatThrownBy(() -> task.execute((CreateAiModelStatement) new AntlrSqlParser()
                .parse("CREATE AI MODEL catalog_chat ("
                        + "kind = 'AI_COMPLETE', provider = 'openai-compatible', "
                        + "endpoint = 'https://example.test/v1/chat', model = 'upstream-chat', "
                        + "capabilities = 'text-generation', max_output_tokens = 1024, "
                        + "authentication = 'none', api_key_secret = 'vault://key')"), context(ADMIN)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not declare api_key_secret");
        assertThatThrownBy(() -> task.execute((CreateAiModelStatement) new AntlrSqlParser()
                .parse("CREATE AI MODEL catalog_chat ("
                        + "kind = 'AI_COMPLETE', provider = 'openai-compatible', "
                        + "endpoint = 'http://public.example/v1/chat', model = 'upstream-chat', "
                        + "capabilities = 'text-generation', max_output_tokens = 1024, "
                        + "authentication = 'none')"), context(ADMIN)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("anonymous loopback");
        assertThat(registry.snapshot()).isEmpty();
    }

    @Test
    void parserRejectsDuplicatePropertiesAndUnsupportedAlterFields() {
        assertThatThrownBy(() -> new AntlrSqlParser().parse(
                "ALTER AI MODEL catalog_chat SET (expected_version = 0, expected_version = 1)"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate AI model property: expected_version");
        AtomicBoolean resolverCalled = new AtomicBoolean();
        InMemoryAiModelRegistry registry = registry();
        registry.create(boundDescriptor(0, 32, "v7", 4), ADMIN);
        AlterAiModelTask task = new AlterAiModelTask(registry, (model, capability) -> {
            resolverCalled.set(true);
            return availability("catalog_chat", AiModelKind.AI_COMPLETE, 1024, 0, 32, "v8", 8);
        });
        assertThatThrownBy(() -> task.execute(
                new AlterAiModelStatement("catalog_chat",
                        Map.of("expected_version", "0", "kind", "MULTIMODAL")),
                context(ADMIN)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported AI model property: kind");
        assertThat(resolverCalled).isFalse();
    }

    @Test
    void parserToAlterTaskIncrementsRevisionAndPersistsNextFence() {
        InMemoryAiModelRegistry registry = registry();
        registry.create(boundDescriptor(0, 32, "model-v7", 4), ADMIN);
        ModelAvailability next = availability(
                "catalog_chat", AiModelKind.AI_COMPLETE, 1024, 0, 8, "model-v8", 8);
        AlterAiModelTask task = new AlterAiModelTask(registry, (model, capability) -> next);
        AlterAiModelStatement statement = (AlterAiModelStatement) new AntlrSqlParser()
                .parse("ALTER AI MODEL catalog_chat SET ("
                        + "expected_version = 0, "
                        + "endpoint = 'https://new.example.test/v1/chat', "
                        + "max_batch_size = 8)");

        StatementResult result = task.execute(statement, context(ADMIN));

        withControlResult(result, root -> assertThat(root.getVector("result").getObject(0).toString())
                .contains("AI model 'catalog_chat' altered to version 1"));
        AiModelCatalogDescriptor stored = registry.find("catalog_chat", ADMIN).orElseThrow();
        assertThat(stored.version()).isEqualTo(1);
        assertThat(stored.endpoint()).isEqualTo("https://new.example.test/v1/chat");
        assertThat(stored.maxBatchSize()).isEqualTo(8);
        assertThat(stored.kind()).isEqualTo(AiModelKind.AI_COMPLETE);
        assertThat(stored.deploymentVersion()).isEqualTo("model-v8");
        assertThat(stored.deploymentSignatureSha256()).isEqualTo("08" + "00".repeat(31));
    }

    @Test
    void alterRequiresIdentityPrivilegeVersionAndMatchingWorkerBeforeMutation() {
        InMemoryAiModelRegistry registry = registry();
        registry.create(boundDescriptor(0, 32, "model-v7", 4), ADMIN);
        AtomicBoolean resolverCalled = new AtomicBoolean();
        AlterAiModelTask task = new AlterAiModelTask(registry, (model, capability) -> {
            resolverCalled.set(true);
            return availability("catalog_chat", AiModelKind.AI_COMPLETE, 1024, 0, 8, "model-v8", 8);
        });
        Map<String, String> update = Map.of(
                "expected_version", "0", "max_batch_size", "8");
        assertAccessDenied(() -> task.execute(
                new AlterAiModelStatement("catalog_chat", update), context(null)));
        assertThatThrownBy(() -> task.execute(
                new AlterAiModelStatement("catalog_chat", update), context(USER)))
                .isInstanceOf(EmbeddingRegistryAccessDeniedException.class);
        assertThatThrownBy(() -> task.execute(
                new AlterAiModelStatement("catalog_chat",
                        Map.of("expected_version", "7", "max_batch_size", "8")), context(ADMIN)))
                .isInstanceOf(VersionConflictException.class)
                .hasMessageContaining("expected version 7");
        assertThat(resolverCalled).isFalse();

        AlterAiModelTask mismatched = new AlterAiModelTask(registry,
                (model, capability) -> availability(
                        "catalog_chat", AiModelKind.AI_COMPLETE, 1024, 0, 32, "model-v8", 8));
        assertThatThrownBy(() -> mismatched.execute(
                new AlterAiModelStatement("catalog_chat", update), context(ADMIN)))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("max batch size");
        assertThat(registry.find("catalog_chat", ADMIN).orElseThrow().version()).isZero();
    }

    private static Map<String, String> createProperties() {
        return Map.of(
                "kind", "AI_COMPLETE",
                "provider", "openai-compatible",
                "endpoint", "https://example.test/v1/chat",
                "model", "upstream-chat",
                "capabilities", "text-generation",
                "max_output_tokens", "1024",
                "api_key_secret", "vault://chat-key",
                "max_batch_size", "32",
                "max_requests_per_second", "50");
    }

    private static AiModelCatalogDescriptor boundDescriptor(
            int version, int maxBatchSize, String deploymentVersion, int signatureMarker) {
        byte[] signature = new byte[32];
        signature[0] = (byte) signatureMarker;
        return new AiModelCatalogDescriptor(
                "catalog_chat", AiModelKind.AI_COMPLETE,
                new AiModelCatalogDescriptor.ProviderRoute(
                        "openai-compatible", "https://example.test/v1/chat",
                        "vault://chat-key"),
                new AiModelCatalogDescriptor.GenerationContract(
                        "upstream-chat", java.util.List.of("text-generation"), 1024, 0),
                new AiModelCatalogDescriptor.ServingLimits(maxBatchSize, 50),
                version,
                new AiModelCatalogDescriptor.DeploymentFence(
                        deploymentVersion,
                        java.util.HexFormat.of().formatHex(signature)));
    }

    private static ModelAvailability availability(
            String name, AiModelKind kind, int maxOutputTokens, long maxMediaBytes,
            int maxBatchSize, String version, int signatureMarker) {
        byte[] signature = new byte[32];
        signature[0] = (byte) signatureMarker;
        return ModelAvailability.newBuilder()
                .setModel(VersionedRef.newBuilder()
                        .setId(name)
                        .setVersion(version)
                        .setSignatureSha256(ByteString.copyFrom(signature)))
                .addCapabilityContracts(ModelCapabilityContract.newBuilder()
                        .setCapability(AiModelExecutionAdmission.capability(kind))
                        .setOutputType(LogicalType.newBuilder().setCanonicalSql("VARCHAR")
                                .setSubstraitType(io.substrait.proto.Type.newBuilder()
                                        .setString(io.substrait.proto.Type.String.newBuilder()
                                                .setNullability(io.substrait.proto.Type.Nullability
                                                        .NULLABILITY_NULLABLE)))
                                .build())
                        .setBindingContractSha256(ByteString.copyFromUtf8("b".repeat(32))))
                .setLimits(CapabilityLimits.newBuilder()
                        .setMaxBatchItems(maxBatchSize)
                        .setMaxInputTokens(8_192)
                        .setMaxOutputTokens(maxOutputTokens)
                        .setMaxMediaBytes(maxMediaBytes)
                        .setMaxConcurrency(4)
                        .setMaxProviderItemsPerTask(100)
                        .setMaxProviderAttemptsPerTask(100)
                        .setMaxRequestBytes(1_048_576)
                        .setMaxResponseBytes(2_097_152))
                .build();
    }

    private static InMemoryAiModelRegistry registry() {
        return InMemoryAiModelRegistry.modelGrantRegistry(ADMIN.principal());
    }

    private static void assertAccessDenied(Runnable operation) {
        assertThatThrownBy(operation::run)
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.ACCESS_DENIED));
    }

    private static StatementExecutionContext context(UserIdentity identity) {
        return new StatementExecutionContext(
                null, "query-1",
                new QuerySession("query-1", Map.of(), identity, "tenant-1", java.util.Optional.empty(),
                        new OtelExecutionTraceContextFactory().capture(),
                        new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()),
                        Map.of(), false, java.util.OptionalLong.empty(),
                        java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()));
    }
}
