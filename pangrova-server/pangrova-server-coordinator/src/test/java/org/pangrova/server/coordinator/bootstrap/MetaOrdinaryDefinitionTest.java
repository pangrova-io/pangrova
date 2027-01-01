package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.lance.LanceColumn;
import org.pangrova.connector.lance.LanceOutputHandle;
import org.pangrova.connector.lance.LanceTableHandle;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.IntegerType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The fixture declares one table only through the original authenticated Meta SQL CREATE admission. */
class MetaOrdinaryDefinitionTest extends ContainerTestBase {
    @TempDir Path directory;

    @Test
    void originalSqlCreateAdmissionCommitsTheDeclarationAndRefusesForeignOrRepeatedCreates() throws Exception {
        try (var live = MetaOrdinaryFixture.open(Files.createDirectory(directory.resolve("meta")))) {
            var descriptor = live.deploy(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance",
                    CatalogState.ACTIVE, Map.of(
                            "warehouse", "s3://bucket/warehouse",
                            "native.storage.s3.endpoint", "https://127.0.0.1:9",
                            "native.storage.s3.region", "us-east-1",
                            "native.storage.s3.path-style-access", "true",
                            "native.storage.s3.tls-enabled", "true"), "", Set.of("tenant")));
            var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                    descriptor.revision());
            var columns = List.of(new LanceColumn("id", PangrovaType.INTEGER,
                    IntegerType.INSTANCE.getTypeSignature()));
            byte[] fence = new byte[32];
            Arrays.fill(fence, (byte) 7);
            var table = new LanceTableHandle("lake", "tenant", new SchemaTableName("db", "docs"),
                    UUID.randomUUID().toString(), "s3://bucket/warehouse/" + UUID.randomUUID() + ".lance",
                    columns, Map.of(), fence, 0, 1, 0);
            var empty = new LanceOutputHandle(table, new NativeWriteAllocation(table.datasetUri(),
                    NativeWriteOperation.CREATE, 0, fence, UUID.randomUUID().toString(),
                    "_pangrova/write-staging/original", UUID.randomUUID().toString(), List.of("id")),
                    "INSERT", null, null, null,
                    new org.pangrova.connector.api.metadata.NativeDatasetFileLimits(
                            64L * 1024 * 1024, 1024 * 1024, 4L * 1024 * 1024))
                    .nativeDatasetFileSource().orElseThrow();
            var owner = live.acquireQuery(UUID.randomUUID().toString(), Duration.ofMinutes(1));
            var declared = live.define(owner, deployment, empty);
            assertThat(declared.key()).isEqualTo(empty.key());
            assertThat(declared.tableId()).matches("[0-9a-f-]{36}");
            assertThat(declared.datasetUri())
                    .isEqualTo("s3://bucket/warehouse/" + declared.tableId() + ".lance");
            assertThat(declared.schemaSha256()).isEqualTo(fence);
            assertThat(declared.version()).isZero();
            assertThat(declared.rows()).isZero();
            assertThat(declared.revision()).isOne();
            assertThat(declared.generation()).isOne();
            assertThat(declared.payload()).isNotEmpty();

            var foreign = new ExecutionAnchor(UUID.randomUUID().toString(), "another-coordinator", "another-process",
                    1, Instant.now(), Instant.now().plusSeconds(60));
            assertThatThrownBy(() -> live.define(foreign, deployment, empty))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Original Meta catalog owner is not current");

            var second = live.acquireQuery(UUID.randomUUID().toString(), Duration.ofMinutes(1));
            assertThatThrownBy(() -> live.define(second, deployment, empty))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("CONFLICT");
        }
    }
}
