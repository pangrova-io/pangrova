package org.pangrova.ai.worker.invocation;

import org.pangrova.ai.api.capability.AiCapabilityDescriptor;
import org.pangrova.ai.api.enums.EmbeddingPurpose;
import org.pangrova.ai.api.invocation.AiInvocationRequest;
import org.pangrova.ai.api.invocation.AiInvocationResult;
import org.pangrova.ai.worker.context.AiExecutionContext;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.OperatorBinding;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.function.LongSupplier;

import static org.pangrova.common.crypto.Sha256Digests.updateUtf8Frame;

/**
 * Exact, independently owned model results for a newly scanned generated column.
 * The current source scan supplies both the protected input and every physical row
 * locator. No previous page, locator, pin, provider request ID or source text is kept.
 */
@ThreadSafe
final class GeneratedEmbeddingCache {
    private static final int MAX_BATCHES = 4096;
    private static final long TTL_NANOS = Duration.ofMinutes(5).toNanos();
    private final LinkedHashMap<String, Entry> batches = new LinkedHashMap<>();
    private final LongSupplier clock;
    private final long maxBytes;
    private long bytes;

    GeneratedEmbeddingCache() {
        this(System::nanoTime, 8L * 1024 * 1024);
    }

    GeneratedEmbeddingCache(LongSupplier clock, long maxBytes) {
        this.clock = clock;
        this.maxBytes = maxBytes;
    }

    static Optional<Scope> scope(AiExecutionContext context, List<OperatorBinding> bindings) {
        if (bindings.size() != 2 || !Sha256Digests.isSha256Hex(context.securityContextSha256())) {
            return Optional.empty();
        }
        var model = bindings.get(0).hasModel() ? bindings.get(0) : bindings.get(1);
        var sink = bindings.get(0).hasModel() ? bindings.get(1) : bindings.get(0);
        var output = sink.getOutputArtifact();
        if (!model.hasModel() || sink.hasModel() || model.hasOutputArtifact()
                || model.hasReusePolicy() || sink.hasReusePolicy()
                || !model.getCapability().equals(BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                || !sink.getCapability().equals(BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef())
                || !output.getFormat().equals(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                || output.getWorkKind() != ArtifactWorkKind.ARTIFACT_WORK_KIND_SOURCE_MAP
                || output.getPublicationFencingToken() <= 0 || output.getWorkUnitId().isBlank()
                || output.getExpectedSourceObjectIdsCount() != 1 || output.getExpectedSourceObjectIds(0).isBlank()
                || output.getArtifactId().isBlank() || output.getSourceId().isBlank()
                || !Sha256Digests.isSha256Hex(output.getGeneration()) || !hasPinnedSource(output)) {
            return Optional.empty();
        }
        var digest = Sha256Digests.sha256();
        updateUtf8Frame(digest, context.tenantId());
        updateUtf8Frame(digest, context.principal());
        updateUtf8Frame(digest, context.securityContextSha256());
        updateUtf8Frame(digest, output.getArtifactId());
        updateUtf8Frame(digest, output.getSourceId());
        updateUtf8Frame(digest, output.getExpectedSourceObjectIds(0));
        updateUtf8Frame(digest, Sha256Digests.sha256Hex(model.getModel().toByteArray()));
        for (var property : output.getPropertiesList()) {
            updateUtf8Frame(digest, Sha256Digests.sha256Hex(property.toByteArray()));
        }
        return Optional.of(new Scope(HexFormat.of().formatHex(digest.digest()),
                output.getGeneration(), Sha256Digests.sha256Hex(output.getSourceSnapshot())));
    }

    private static boolean hasPinnedSource(ArtifactWriteBinding output) {
        if (output.getDependenciesCount() != 3 || output.getSourceSnapshot().isBlank()) return false;
        boolean snapshot = false;
        boolean selection = false;
        boolean owner = false;
        for (var dependency : output.getDependenciesList()) {
            if (!dependency.getId().equals(output.getSourceId())) return false;
            switch (dependency.getKind()) {
                case "SOURCE_SNAPSHOT" -> snapshot = output.getSourceSnapshot().equals(dependency.getVersion());
                case "SOURCE_SELECTION" -> selection = !dependency.getVersion().isBlank();
                case "SOURCE_OWNER" -> owner = Sha256Digests.isSha256Hex(dependency.getVersion());
                default -> {
                    return false;
                }
            }
        }
        return snapshot && selection && owner;
    }

    record Scope(String digest, String generation, String snapshot) {
        Optional<Key> key(AiInvocationRequest request, AiCapabilityDescriptor capability, int dimensions) {
            if (!capability.deterministic() || request.embeddingPurpose().orElseThrow() != EmbeddingPurpose.DOCUMENT
                    || dimensions <= 0) {
                return Optional.empty();
            }
            var hash = Sha256Digests.sha256();
            updateUtf8Frame(hash, digest);
            updateUtf8Frame(hash, request.modelName());
            updateUtf8Frame(hash, request.modelVersion());
            hash.update(request.modelSignatureSha256());
            updateUtf8Frame(hash, request.capabilityVersion());
            updateUtf8Frame(hash, request.executionMode().name());
            updateUtf8Frame(hash, Integer.toString(dimensions));
            var encoder = StandardCharsets.UTF_8.newEncoder();
            for (var input : request.inputs()) {
                if (!(input instanceof AiInvocationRequest.TextInput text)
                        || text.text().isEmpty() || !encoder.canEncode(text.text())) return Optional.empty();
                updateUtf8Frame(hash, text.text());
            }
            long weight = 512L + request.inputs().size() * (64L + Float.BYTES * (long) dimensions);
            return Optional.of(new Key(HexFormat.of().formatHex(hash.digest()), generation, snapshot, weight));
        }
    }

    record Key(String digest, String generation, String snapshot, long bytes) {}

    private record Entry(Key key, List<AiInvocationResult.Output> vectors, long created) {}

    synchronized Optional<List<AiInvocationResult.Output>> lookup(Key key) {
        expire(clock.getAsLong());
        Entry entry = batches.get(key.digest());
        if (entry == null || entry.key().generation().equals(key.generation())
                || entry.key().snapshot().equals(key.snapshot())) return Optional.empty();
        return Optional.of(entry.vectors());
    }

    synchronized void remember(Key key, List<AiInvocationResult.Output> vectors) {
        if (key.bytes() > maxBytes) return;
        long now = clock.getAsLong();
        expire(now);
        if (batches.containsKey(key.digest())) return;
        while (batches.size() >= MAX_BATCHES || bytes + key.bytes() > maxBytes) {
            evictOldest();
        }
        batches.put(key.digest(), new Entry(key, List.copyOf(vectors), now));
        bytes += key.bytes();
    }

    private void expire(long now) {
        while (!batches.isEmpty() && now - batches.values().iterator().next().created() >= TTL_NANOS) {
            evictOldest();
        }
    }

    private void evictOldest() {
        var iterator = batches.values().iterator();
        bytes -= iterator.next().key().bytes();
        iterator.remove();
    }
}
