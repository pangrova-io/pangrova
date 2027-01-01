package org.pangrova.testing.integration.catalog;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.ipc.ScanOptions;
import org.apache.arrow.memory.RootAllocator;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Independent exact-version official SDK oracle, fixture evidence only; never the public production reader. */
public final class LanceOssTensorSdkObservation {
    private LanceOssTensorSdkObservation() {}

    public record Reports(Path selected, Path tensor) {}

    /** Independently reopen only the accepted OSS manifest. Absence of unpinned objects is not empty evidence. */
    public static void requireEmpty(AcceptedSourceSnapshot source, ExactReceipt manifest, List<ExactReceipt> winners,
            ObjectLocation location, ObjectStoreAccessor objects, Path directory) throws Exception {
        assertThat(source.version()).isPositive();
        assertThat(manifest.revision().provider()).isEqualTo(StorageType.OSS);
        assertThat(winners).isEmpty();
        var local = ExactLanceSdkOriginals.reopen(source, manifest, winners, location, objects,
                directory.resolve("sdk-empty-original"));
        try (var allocator = new RootAllocator(64L * 1024 * 1024);
             var sdk = Dataset.open(allocator, local.toString(),
                     new ReadOptions.Builder().setVersion(Math.toIntExact(source.version())).build())) {
            assertThat(sdk.version()).isEqualTo(source.version());
            assertThat(sdk.getFragments()).isEmpty();
            assertThat(sdk.countRows()).isZero();
            assertThat(sdk.getSchema().getFields()).extracting(org.apache.arrow.vector.types.pojo.Field::getName)
                    .containsExactly("id", "tensor", "empty_tensor", "tensor_shape");
        }
    }

    public static Reports observe(AcceptedSourceSnapshot source, ExactReceipt manifest,
            List<ExactReceipt> winners, ObjectLocation location, ObjectStoreAccessor objects, Path directory)
            throws Exception {
        assertThat(manifest.revision().provider()).isEqualTo(StorageType.OSS);
        assertThat(winners).isNotEmpty().allSatisfy(receipt ->
                assertThat(receipt.revision().provider()).isEqualTo(StorageType.OSS));
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
        // Only the authorized, complete original-member observation is accepted. Do not list the bucket
        // or recompute a roster from whichever files the current SDK snapshot happens to expose.
        var roster = CatalogObjectMembership.retained(scope,
                winners.stream().map(receipt -> receipt.toMembershipReceipt(scope)).iterator());
        var local = ExactLanceSdkOriginals.reopen(source, manifest, winners, location, objects,
                directory.resolve("sdk-original"));
        var typed = new ArrayList<String>();
        try (var allocator = new RootAllocator(64L * 1024 * 1024);
             var sdk = Dataset.open(allocator, local.toString(),
                     new ReadOptions.Builder().setVersion(Math.toIntExact(source.version())).build());
             var scan = sdk.newScan(new ScanOptions.Builder()
                     .columns(List.of("id", "tensor", "empty_tensor", "tensor_shape")).batchSize(2).build());
             var batches = scan.scanBatches()) {
            assertThat(sdk.countRows()).isEqualTo(3);
            while (batches.loadNextBatch()) {
                var batch = batches.getVectorSchemaRoot();
                for (int row = 0; row < batch.getRowCount(); row++) {
                    long id = ((Number) batch.getVector("id").getObject(row)).longValue();
                    var tensor = (byte[]) batch.getVector("tensor").getObject(row);
                    var empty = (byte[]) batch.getVector("empty_tensor").getObject(row);
                    var shape = (List<?>) batch.getVector("tensor_shape").getObject(row);
                    if (id == 2) {
                        assertThat(tensor).isNull();
                        assertThat(empty).isNull();
                        assertThat(shape).isNull();
                        typed.add("2:null");
                    } else {
                        assertThat(id).isIn(1L, 3L);
                        assertThat(empty).isEmpty();
                        assertThat(shape).isEqualTo(id == 1 ? List.of(1, 4) : List.of(4, 1));
                        String expected = id == 1 ? "000000003f800000c020000040500000"
                                : "41100000000000004100000040e00000";
                        assertThat(HexFormat.of().formatHex(tensor)).isEqualTo(expected);
                        typed.add(id + ":" + Sha256Digests.sha256Hex(tensor) + ":" + shape);
                    }
                }
            }
        }
        assertThat(typed).hasSize(3).anyMatch(value -> value.startsWith("1:"))
                .contains("2:null").anyMatch(value -> value.startsWith("3:"));
        var selected = directory.resolve("selected-original-observation.json");
        var tensor = directory.resolve("typed-original-observation.json");
        JsonMapperFactory.shared().writeValue(selected.toFile(), Map.of("testOnly", true,
                "source", source.membershipId(), "manifest", manifest.sha256(),
                "scope", source.exactRevisionScopeSha256(), "members", roster.objectCount(scope),
                "membership", roster.digest(scope)));
        JsonMapperFactory.shared().writeValue(tensor.toFile(), Map.of("testOnly", true,
                "source", source.membershipId(), "version", source.version(), "sdkRows", typed));
        return new Reports(selected, tensor);
    }
}
