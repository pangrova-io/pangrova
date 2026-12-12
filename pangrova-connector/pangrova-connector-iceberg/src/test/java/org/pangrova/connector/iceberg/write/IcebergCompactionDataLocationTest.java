package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.file.StorageObjectScope;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary SDK placement remains canonical without changing partitioned or explicit data-directory placement. */
class IcebergCompactionDataLocationTest {
    @ParameterizedTest
    @ValueSource(strings = {"s3", "oss"})
    void writesCanonicalUnpartitionedAndPartitionedLocations(String scheme) {
        String root = scheme + "://warehouse/tenant/table";
        String name = "rewritten.parquet";
        var flat = PartitionSpec.unpartitioned();
        var regional = PartitionSpec.builderFor(new Schema(
                Types.NestedField.required(1, "region", Types.StringType.get()))).identity("region").build();
        var partition = new PartitionData(regional.partitionType());
        partition.set(0, "east");

        for (var directory : List.of("data", "compact-data")) {
            Map<String, String> options = directory.equals("data") ? Map.of()
                    : Map.of(TableProperties.WRITE_DATA_LOCATION, root + "/" + directory);
            var provider = LocationProviders.locationsFor(root, options);
            var unpartitioned = IcebergRollingDataFiles.newOrdinaryDataLocation(provider, flat, null, name);
            var partitioned = IcebergRollingDataFiles.newOrdinaryDataLocation(provider, regional, partition, name);
            assertThat(StorageObjectScope.object(scheme, root, unpartitioned))
                    .isEqualTo(root + "/" + directory + "/" + name);
            assertThat(StorageObjectScope.object(scheme, root, partitioned))
                    .isEqualTo(root + "/" + directory + "/region=east/" + name);
        }
    }
}
