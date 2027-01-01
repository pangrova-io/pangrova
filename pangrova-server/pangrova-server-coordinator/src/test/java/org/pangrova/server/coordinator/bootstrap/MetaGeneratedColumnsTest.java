package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.embedding.EmbeddingModelDescriptor;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaGeneratedColumnsTest {
    private static final String CREATE = "CREATE TABLE lake.sales.orders (content VARCHAR, "
            + "embedding VECTOR(384) GENERATED ALWAYS AS (AI_EMBED('vec', content)) EMBEDDING MODE ASYNC, "
            + "second_vec VECTOR(384) GENERATED ALWAYS AS (AI_EMBED('vec', content)) EMBEDDING MODE ASYNC)";
    private static final SchemaTableName NAME = new SchemaTableName("sales", "orders");

    private static CreateTableStatement parse(String sql) {
        return (CreateTableStatement) new AntlrSqlParser().parse(sql);
    }

    @Test
    void compilesTwoColumnsAgainstOneExactIncarnationAndFailsClosedOnInvalidDeclarations() {
        var properties = TableDeclarationCompiler.compile(NAME, parse(CREATE)).properties();
        var id = UUID.randomUUID();
        var model = new EmbeddingModelDescriptor("vec",
                new EmbeddingModelDescriptor.ProviderRoute("provider", "https://models.invalid", ""),
                new EmbeddingModelDescriptor.EmbeddingContract(384, "query: ", "document: "),
                new EmbeddingModelDescriptor.ServingLimits(32, 4), 3,
                new EmbeddingModelDescriptor.DeploymentFence("one", "ab".repeat(32)));
        var revision = MetaEmbeddingRegistry.encode("tenant", model, id);
        var reads = new AtomicInteger();
        var generated = MetaGeneratedColumns.bind(properties, name -> {
            reads.incrementAndGet();
            assertThat(name).isEqualTo("vec");
            return revision;
        }).orElseThrow();
        assertThat(reads.get()).isOne();
        assertThat(generated.models()).singleElement().satisfies(binding -> {
            assertThat(binding.incarnation()).isEqualTo(id);
            assertThat(binding.version()).isEqualTo(3);
            assertThat(binding.dimension()).isEqualTo(384);
        });
        var corrupt = new HashMap<>(properties);
        corrupt.remove(GeneratedColumnMetadataCodec.PAYLOAD_PROPERTY);
        assertThatThrownBy(() -> MetaGeneratedColumns.bind(corrupt, name -> revision))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MetaGeneratedColumns.bind(properties,
                name -> revision.toBuilder().setDimension(385).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("dimension");
        assertThatThrownBy(() -> MetaGeneratedColumns.bind(properties,
                name -> revision.toBuilder().setName("other").build())).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaGeneratedColumns.bind(properties, name -> {
            throw new SecurityException("revoked");
        })).isInstanceOf(SecurityException.class).hasMessage("revoked");
        assertThatThrownBy(() -> TableDeclarationCompiler.compile(NAME, parse(CREATE.replace("ASYNC", "SYNC"))))
                .hasMessageContaining("SYNC");
    }

    @Test
    void replayCannotSubstituteModelRevisionsInTheGraphOrTheOriginalWriteReceipt() {
        var selected = new ModelSnapshot("vec", "id", 3, "one", "ab".repeat(32));
        var scope = authority(selected);
        var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope);
        String source = receipt.declaration().table().toString();
        MetaGenerationJobs.requireGeneratedModels(source, scope, List.of(selected));
        assertThat(MetaGeneratedBuilds.matchesReceipt(receipt, scope)).isTrue();
        assertThatThrownBy(() -> MetaGenerationJobs.requireGeneratedModels(source, scope, List.of()))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaGenerationJobs.requireGeneratedModels("other.sales.orders", scope, List.of(selected)))
                .isInstanceOf(SecurityException.class);
        for (var other : List.of(new ModelSnapshot("vec", "recreated", 3, "one", selected.signature()),
                new ModelSnapshot("vec", "id", 4, "one", selected.signature()),
                new ModelSnapshot("vec", "id", 3, "two", selected.signature()),
                new ModelSnapshot("vec", "id", 3, "one", "cd".repeat(32)))) {
            assertThatThrownBy(() -> MetaGenerationJobs.requireGeneratedModels(source, scope, List.of(other)))
                    .isInstanceOf(SecurityException.class);
            // An internally consistent replacement graph still cannot redeem the first INSERT.
            assertThat(MetaGeneratedBuilds.matchesReceipt(receipt, authority(other))).isFalse();
        }
    }

    private static DeferredAuthorizationScope authority(ModelSnapshot model) {
        var table = new QualifiedTableName("lake", "sales", "orders");
        var declaration = new WriteDeclarationSnapshot(table, "1".repeat(64), "2".repeat(64), true);
        var write = new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.INSERT,
                AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
        var read = new DeferredAuthorizationScope.TablePermission(table, Set.of("content"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new DeferredAuthorizationScope.PolicySnapshot(
                        Optional.empty(), Map.of("content", Optional.empty())));
        return new DeferredAuthorizationScope(List.of(write, read),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of(model))));
    }
}
