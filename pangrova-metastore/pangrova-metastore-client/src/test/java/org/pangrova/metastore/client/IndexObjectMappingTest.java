package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexObjectMappingTest {
    private static final String HASH = "a".repeat(64);
    private static final String PATH = "oss://bucket/table/indexes/v3/index.idx";

    @Test
    void publishedRemoteMappingRetainsTheOriginalVersionAndBytes() {
        var object =
                new ExactObjectRevision(
                        StorageType.OSS, "1".repeat(64), "table/indexes/v3/index.idx", "v-17", 31);
        var mapping =
                new IndexPublication.Mapping(
                        "source", PATH, 8, 31, HASH, "11", 0, Optional.of(object));
        var original =
                new IndexPublication.Content(
                        UUID.fromString("00000000-0000-4000-a000-000000000017"),
                        2,
                        HASH,
                        HASH,
                        new IcebergInputReader.Snapshot(10, 11, HASH),
                        3,
                        HASH,
                        List.of(mapping));
        var bytes =
                SourceCatalogIntentCodec.encode(
                        out -> {
                            original.identity(out);
                            original.append(out);
                        });
        assertThat(IndexPublication.decode(ByteString.copyFrom(bytes))).isEqualTo(original);
        assertThatThrownBy(() -> new IndexPublication.Mapping("source", PATH, 8, 31, HASH, "11", 0))
                .isInstanceOf(io.grpc.StatusRuntimeException.class);
        assertThatThrownBy(
                        () ->
                                new IndexPublication.Mapping(
                                        "source",
                                        PATH + "x",
                                        8,
                                        31,
                                        HASH,
                                        "11",
                                        0,
                                        Optional.of(object)))
                .isInstanceOf(io.grpc.StatusRuntimeException.class);
    }
}
