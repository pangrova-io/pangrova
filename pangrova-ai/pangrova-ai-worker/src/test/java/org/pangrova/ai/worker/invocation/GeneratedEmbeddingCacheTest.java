package org.pangrova.ai.worker.invocation;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.enums.AiExecutionMode;
import org.pangrova.ai.api.enums.AiFailureCategory;
import org.pangrova.ai.api.enums.AiOperation;
import org.pangrova.ai.api.exception.AiInvocationException;
import org.pangrova.ai.api.invocation.AiInvocationObserver;
import org.pangrova.ai.api.invocation.AiInvocationRequest;
import org.pangrova.ai.api.invocation.AiInvocationResult;
import org.pangrova.ai.worker.context.AiExecutionContext;
import org.pangrova.ai.worker.context.AiTestTaskAuthority;
import org.pangrova.ai.worker.context.WorkerAiCallbackScope;
import org.pangrova.ai.worker.function.AiFunctionFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.function.api.scalar.BatchableScalarFunction;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.function.GovernedBindingProjection;
import org.pangrova.protocol.function.GovernedScalarValue;
import org.pangrova.protocol.function.declaration.FunctionBindingDeclarations;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.OperatorBinding;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedEmbeddingCacheTest {
    private static final String POLICY = "a".repeat(64);
    private static final String SOURCE = "lake.docs.documents";
    private final AtomicInteger calls = new AtomicInteger();
    private final AtomicInteger checks = new AtomicInteger();
    private final AtomicInteger successes = new AtomicInteger();
    private HttpServer server;
    private GovernedAiTestModels models;
    private AiInvocationService service;
    private volatile boolean malformed;
    private boolean deny;
    private boolean failAudit;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/embeddings", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                int attempt = calls.incrementAndGet();
                String response = malformed ? "{}" : "{\"data\":[" + vector(0) + "," + vector(1) + "]}";
                var body = response.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("x-request-id", "call-" + attempt);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        models = new GovernedAiTestModels(endpoint(), true);
        service = models.service((request, capability) -> {
            checks.incrementAndGet();
            if (deny) throw new AiInvocationException(AiFailureCategory.AUTHORIZATION, false, "revoked");
        }, new AiInvocationObserver() {
            @Override public void onSuccess(AiInvocationRequest request, AiInvocationResult result) {
                if (failAudit) throw new IllegalStateException("audit");
                successes.incrementAndGet();
            }
            @Override public void onFailure(AiInvocationRequest request, AiInvocationException failure) {}
        });
    }

    private String endpoint() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private static String vector(int index) {
        return "{\"index\":" + index + ",\"embedding\":[" + (index + 1) + ",0".repeat(383) + "]}";
    }

    @AfterEach
    void close() {
        if (models != null) models.close();
        if (server != null) server.stop(0);
    }

    @Test
    void productionFunctionFactoryReusesOnlyTheIdenticalBatchThroughCanonicalCallbacks() throws Exception {
        var config = new java.util.HashMap<>(models.configuration());
        config.put("authorization.mode", "authenticated");
        config.put("authorization.allowed-models", "embed");
        config.put("authorization.allowed-capabilities", "embedding:embed");
        config.put("authorization.granted-permissions", "AI_MODEL_USAGE");
        try (var factory = new AiFunctionFactory()) {
            var function = (BatchableScalarFunction) factory.getScalarFunctions(config).stream()
                    .filter(candidate -> candidate.getMetadata().name().equals("ai_embed")).findFirst().orElseThrow();
            for (String snapshot : List.of("1", "2", "3")) {
                var task = models.generatedRequest("page-" + snapshot, "a", "alice", POLICY, "reader",
                        sink(snapshot, "file"));
                var context = AiTestTaskAuthority.register(task);
                try {
                    var model = task.getOperatorBindings(0);
                    var inputs = List.of(arguments(model, "one"), arguments(model,
                            snapshot.equals("3") ? "different" : "two"));
                    var costs = new org.pangrova.function.api.runtime.FunctionCallbackCosts();
                    var values = new WorkerAiCallbackScope().call(
                            CanonicalTaskRequests.callbackFor(task).toByteArray(), costs,
                            () -> function.invokeBatch(inputs));
                    assertThat(costs.governed()).isTrue();
                    if (snapshot.equals("2")) {
                        assertThat(costs.transportNanos()).isZero();
                    } else {
                        assertThat(costs.transportNanos()).isPositive();
                    }
                    assertThat(values).extracting(value -> ((ColumnValue.VectorValue) value).value()[0])
                            .containsExactly(1f, 2f);
                    assertThat(calls).hasValue(snapshot.equals("3") ? 2 : 1);
                } finally {
                    AiInvocationService.releaseTask(context.tenantId(), context.taskAttempt());
                }
            }
        }
    }

    private static List<ColumnValue> arguments(OperatorBinding binding, String text) {
        var layout = FunctionBindingDeclarations.governedLayout("AI_MODEL");
        var values = GovernedBindingProjection.values(layout.id(), binding);
        var arguments = new java.util.ArrayList<ColumnValue>();
        arguments.add(new ColumnValue.StringValue("embed"));
        arguments.add(new ColumnValue.StringValue(text));
        arguments.add(new ColumnValue.StringValue("DOCUMENT"));
        for (var field : layout.arguments()) {
            var value = values.get(field.name());
            String encoded;
            if (value instanceof GovernedScalarValue.Text string) {
                encoded = string.value();
            } else if (value instanceof GovernedScalarValue.Signature signature) {
                encoded = java.util.Base64.getEncoder().encodeToString(signature.value().toByteArray());
            } else if (value instanceof GovernedScalarValue.Flag flag) {
                encoded = Boolean.toString(flag.value());
            } else if (value instanceof GovernedScalarValue.Floating floating) {
                encoded = Double.toString(floating.value());
            } else {
                encoded = Long.toString(((GovernedScalarValue.Unsigned) value).value());
            }
            arguments.add(new ColumnValue.StringValue(encoded));
        }
        return arguments;
    }

    @Test
    void sameProtectedBatchUsesNewGrantAndAuditWithoutSendingOrBorrowingThePreviousReceipt() {
        register("first", "1");
        var first = invoke("first", "one", "two");
        assertThat(first.providerRequestId()).isEqualTo("call-1");
        ((AiInvocationResult.VectorOutput) first.outputs().get(0)).vector()[0] = 99;
        var second = register("second", "2");
        var hit = invoke("second", "one", "two");
        assertThat(hit.requestId()).isNotEqualTo(first.requestId());
        assertThat(hit.providerRequestId()).isEmpty();
        assertThat(hit.attributes()).containsEntry("generated_embedding_reuse", "exact");
        assertThat(hit.outputs()).extracting(output -> ((AiInvocationResult.VectorOutput) output).vector()[0])
                .containsExactly(1f, 2f);
        var usage = AiInvocationService.resourceUsage(second.tenantId(), second.taskAttempt());
        assertThat(usage.getProviderItems()).isEqualTo(2);
        assertThat(usage.getProviderAttempts()).isZero();
        assertThat(usage.getProviderRequestBytes()).isZero();
        assertThat(calls).hasValue(1);
        assertThat(checks).hasValue(2);
        assertThat(successes).hasValue(2);
        for (int i = 0; i < 3; i++) invoke("second", "one", "two");
        assertThatThrownBy(() -> invoke("second", "one", "two")).hasMessageContaining("remaining");
        assertThat(calls).hasValue(1);
    }

    @Test
    void requiresNewGenerationSameAuthorityObjectAndExactOrderedContent() {
        register("base", "1");
        invoke("base", "a", "bc");
        register("same", "1");
        invoke("same", "a", "bc");
        register("next", "2");
        invoke("next", "ab", "c");
        invoke("next", "bc", "a");
        for (String change : List.of("tenant", "principal", "policy", "role", "object", "missing")) {
            models.registerGenerated(change, change.equals("tenant") ? "b" : "a",
                    change.equals("principal") ? "bob" : "alice",
                    change.equals("policy") ? "b".repeat(64) : change.equals("missing") ? "" : POLICY,
                    change.equals("role") ? "writer" : "reader",
                    sink("2", change.equals("object") ? "new-file" : "file"));
            invoke(change, "a", "bc");
        }
        assertThat(calls).hasValue(10);
    }

    @Test
    void failedAuditNeverSeedsReuseAndRevocationOrCancellationBlocksHits() {
        register("failed", "1");
        failAudit = true;
        assertThatThrownBy(() -> invoke("failed", "a", "b")).hasMessageContaining("terminal audit");
        failAudit = false;
        register("valid", "2");
        invoke("valid", "a", "b");
        assertThat(calls).hasValue(2);
        var cancelled = register("revoked", "3");
        deny = true;
        assertThatThrownBy(() -> invoke("revoked", "a", "b")).hasMessageContaining("revoked");
        deny = false;
        AiInvocationService.cancelTask(cancelled.tenantId(), cancelled.taskAttempt());
        assertThatThrownBy(() -> invoke("revoked", "a", "b")).hasMessageContaining("revoked");
        assertThat(calls).hasValue(2);
        assertThat(successes).hasValue(1);
    }

    @Test
    void invalidProviderResponseDoesNotSeedAnotherGeneration() {
        register("invalid", "1");
        malformed = true;
        assertThatThrownBy(() -> invoke("invalid", "a", "b")).isInstanceOf(AiInvocationException.class);
        malformed = false;
        register("valid", "2");
        assertThat(invoke("valid", "a", "b").providerRequestId()).isEqualTo("call-2");
        assertThat(successes).hasValue(1);
    }

    @Test
    void disabledByDefault() {
        models.close();
        models = new GovernedAiTestModels(endpoint());
        service = models.service((request, capability) -> {}, AiInvocationObserver.noop());
        register("first", "1");
        register("second", "2");
        invoke("first", "one", "two");
        invoke("second", "one", "two");
        assertThat(calls).hasValue(2);
    }

    @Test
    void expiresAndEvictsIndependentlyOwnedVectorsWithinTheByteLimit() {
        var clock = new AtomicLong();
        var cache = new GeneratedEmbeddingCache(clock::get, 600);
        List<AiInvocationResult.Output> values = List.of(new AiInvocationResult.VectorOutput(new float[]{1}));
        cache.remember(new GeneratedEmbeddingCache.Key("x", "first", "1", 580), values);
        var next = new GeneratedEmbeddingCache.Key("x", "next", "2", 580);
        assertThat(cache.lookup(next)).contains(values);
        cache.remember(new GeneratedEmbeddingCache.Key("y", "first", "1", 580), values);
        assertThat(cache.lookup(next)).isEmpty();
        clock.addAndGet(Duration.ofMinutes(5).toNanos());
        assertThat(cache.lookup(new GeneratedEmbeddingCache.Key("y", "next", "2", 580))).isEmpty();
        cache.remember(new GeneratedEmbeddingCache.Key("x", "first", "1", 601), values);
        assertThat(cache.lookup(next)).isEmpty();
    }

    private AiExecutionContext register(String task, String snapshot) {
        return models.registerGenerated(task, "a", "alice", POLICY, "reader", sink(snapshot, "file"));
    }

    private AiInvocationResult invoke(String task, String first, String second) {
        var request = models.request(AiOperation.EMBEDDING, task, AiExecutionMode.BATCH, List.of(
                new AiInvocationRequest.TextInput(first), new AiInvocationRequest.TextInput(second)));
        return models.invoke(AiOperation.EMBEDDING, task, 8, () -> service.invoke(request));
    }

    private static OperatorBinding sink(String snapshot, String object) {
        var output = ArtifactWriteBinding.newBuilder().setArtifactId("column").setSourceId(SOURCE)
                .setSourceSnapshot(snapshot).setGeneration(Sha256Digests.sha256Hex(snapshot))
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setWorkKind(ArtifactWorkKind.ARTIFACT_WORK_KIND_SOURCE_MAP)
                .addExpectedSourceObjectIds(object).setWorkUnitId("page-" + snapshot).setPublicationFencingToken(1)
                .addDependencies(dependency("SOURCE_SNAPSHOT", snapshot))
                .addDependencies(dependency("SOURCE_SELECTION", "selected-" + snapshot))
                .addDependencies(dependency("SOURCE_OWNER", Sha256Digests.sha256Hex("owner-" + snapshot)));
        return OperatorBinding.newBuilder().setPlanNodeId("sink").setOutputArtifact(output)
                .setCapability(BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef()).build();
    }

    private static ArtifactDependency dependency(String kind, String value) {
        return ArtifactDependency.newBuilder().setKind(kind).setId(SOURCE).setVersion(value).build();
    }
}
