package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.exception.ModelNotFoundException;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.metastore.client.EmbeddingAuthorityClient;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.GeneratedColumns;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.PinnedModelRevision;
import org.pangrova.protocol.meta.v1.EmbeddingModelRevision;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;

/** Resolve each distinct model before the SDK can create native files. Apply rechecks the complete set. */
final class MetaGeneratedColumns {
    private MetaGeneratedColumns() {}

    static Optional<GeneratedColumns> select(Map<String, String> properties,
            CoordinatorMetaCatalogAuthority.Access access, String principal) {
        return bind(properties, name -> access.runtime().embeddingAuthority()
                .read(access.tenant(), principal, Optional.of(name), false, access.deadline(), access.workflow())
                .orElseThrow(() -> new AuthorizationDeniedException("Generated columns require USAGE_MODEL"))
                .stream().findFirst().orElseThrow(() -> new ModelNotFoundException(name)));
    }

    static Optional<GeneratedColumns> bind(Map<String, String> properties,
            Function<String, EmbeddingModelRevision> resolve) {
        var declaration = TableDeclarationCompiler.generatedDeclaration(properties);
        if (declaration.isEmpty()) return Optional.empty();
        var bindings = new TreeMap<String, PinnedModelRevision>((left, right) ->
                Arrays.compareUnsigned(left.getBytes(StandardCharsets.UTF_8), right.getBytes(StandardCharsets.UTF_8)));
        for (var column : declaration.orElseThrow().columns().getDefinitionsList()) {
            if (column.getExecutionMode() != ExecutionMode.EXECUTION_MODE_ASYNC) {
                throw new IllegalArgumentException("Expected an ASYNC embedding declaration");
            }
            var name = column.getLogicalModelName();
            var model = bindings.computeIfAbsent(name, key -> binding(key, resolve.apply(key)));
            if (VectorLogicalType.requireDimension(column.getOutputType()) != model.dimension()) {
                throw new IllegalArgumentException("Generated VECTOR dimension differs from model");
            }
        }
        return Optional.of(new GeneratedColumns(declaration.orElseThrow().sha256(), List.copyOf(bindings.values())));
    }

    private static PinnedModelRevision binding(String name, EmbeddingModelRevision model) {
        if (!name.equals(model.getName())) throw new SecurityException("Model selection changed");
        var digest = EmbeddingAuthorityClient.digest(model);
        var id = model.getIncarnation().asReadOnlyByteBuffer();
        return new PinnedModelRevision(name, new UUID(id.getLong(), id.getLong()), model.getVersion(),
                model.getDimension(), HexFormat.of().formatHex(digest.toByteArray()));
    }
}
