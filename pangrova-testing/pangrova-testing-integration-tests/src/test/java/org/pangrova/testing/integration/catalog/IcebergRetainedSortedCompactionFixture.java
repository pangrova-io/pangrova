package org.pangrova.testing.integration.catalog;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

/** Native sort fixture. Replace all inputs before the stage so any current-object read fails. */
public final class IcebergRetainedSortedCompactionFixture {
    private IcebergRetainedSortedCompactionFixture() {}

    @FunctionalInterface
    public interface Seed {
        Table create(Catalog catalog) throws Exception;
    }

    @FunctionalInterface
    public interface Stage {
        void verify(Table table) throws Exception;
    }

    public static void verify(Path root, Seed seed, Stage stage) throws Exception {
        S3SdkWireFixture.exercise(root, "fixture-bucket", wire -> {
            wire.wire().allowOrdinaryCurrentReads("warehouse/native_iceberg_sort/rows/");
            var config = IcebergIndependentCompactionWireTest.storageProperties(ExternalIcebergCatalog.open(),
                    wire.wire().endpoint(), "s3", "us-west-1");
            try (var sdk = IcebergIndependentCompactionWorker.scopedCatalog(config); var owner = wire.provider()) {
                var table = seed.create(sdk.catalog());
                var metadata = ((HasTableOperations) table).operations().current();
                var location = ObjectLocation.forRoot("iceberg-warehouse", StorageType.S3, table.location(),
                        wire.wire().endpoint(), "us-west-1", Map.of(), Map.of("path-style-access", "true"));
                var files = owner.accessor(location.profile());
                var originals = new HashMap<String, ExactObjectRevision>();
                for (var item : wire.wire().currentObjects()) {
                    var uri = "s3://fixture-bucket/" + item.key();
                    if (!uri.startsWith(table.location() + "/")) continue;
                    String relative = uri.substring(table.location().length() + 1);
                    var revision = location.exactRevision(relative, item.version(), item.bytes());
                    originals.put(uri, revision);
                    byte[] replacement = new byte[Math.toIntExact(item.bytes())];
                    var changed = files.put(location, relative, new ByteArrayInputStream(replacement),
                            item.bytes(), "application/octet-stream");
                    assertThat(changed.immutableVersionId()).isNotEqualTo(item.version());
                }
                assertThat(originals).containsKey(metadata.metadataFileLocation());
                var pins = new Inputs(table.io(), location, files, Map.copyOf(originals));
                var original = new BaseTable(new StaticTableOperations(metadata, pins), table.name());
                stage.verify(original);
                assertThat(pins.reads).contains(table.location() + "/data/input-0.parquet");
                assertThat(pins.outputs).isNotEmpty();
            }
        });
    }

    private static final class Inputs implements FileIO {
        private static final long serialVersionUID = 1L;
        private final FileIO sdk;
        private final ObjectLocation location;
        private final transient ObjectStoreAccessor files;
        private final Map<String, ExactObjectRevision> originals;
        private final Set<String> outputs = ConcurrentHashMap.newKeySet();
        private final Set<String> reads = ConcurrentHashMap.newKeySet();

        Inputs(FileIO sdk, ObjectLocation location, ObjectStoreAccessor files,
                Map<String, ExactObjectRevision> originals) {
            this.sdk = sdk;
            this.location = location;
            this.files = files;
            this.originals = originals;
        }

        @Override
        public InputFile newInputFile(String path) {
            if (outputs.contains(path)) return sdk.newInputFile(path);
            var revision = originals.get(path);
            if (revision == null || revision.sizeBytes() > 4 * 1024 * 1024) {
                throw new IllegalArgumentException("Outside original SDK fixture");
            }
            try (var input = files.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
                var bytes = input.readAllBytes();
                assertThat(bytes.length).isEqualTo(Math.toIntExact(revision.sizeBytes()));
                reads.add(path);
                return new InMemoryInputFile(path, bytes);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        @Override
        public OutputFile newOutputFile(String path) {
            if (originals.containsKey(path) || !outputs.add(path)) throw new IllegalStateException("Reused sort output");
            return sdk.newOutputFile(path);
        }

        @Override public void deleteFile(String path) {
            throw new UnsupportedOperationException("A sort stage cannot delete original files");
        }
    }
}
