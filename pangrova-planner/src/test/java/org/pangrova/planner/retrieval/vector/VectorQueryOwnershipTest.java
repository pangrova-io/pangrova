package org.pangrova.planner.retrieval.vector;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.indexing.api.enums.DistanceMetric;

import java.util.ArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VectorQueryOwnershipTest {
    @Test
    void searchAndMetadataCopiesRetainExactVectorAndFilters() {
        float[] input = {1, 2};
        var filters = new ArrayList<String>();
        filters.add("id > 0");
        var capability = CapabilityRef.newBuilder().setCapabilityId("vector.search")
                .setSemanticVersion("2.0.0")
                .setSignatureSha256(ByteString.copyFrom(new byte[32]))
                .setImplementationBuildId("native-build")
                .setUnknownFields(UnknownFieldSet.newBuilder()
                        .addField(1000, UnknownFieldSet.Field.newBuilder().addVarint(7).build()).build())
                .build();
        var node = new VectorSearchNode("catalog.schema.table", "embedding", input,
                10, DistanceMetric.COSINE, "index", capability, 100, filters,
                null, 1, "source", "index-snapshot", 1);
        input[0] = 9;
        filters.clear();
        node.queryVector()[1] = 8;
        var bound = node.withSearchMetadata("source-2", "index-2", 2);
        bound.queryVector()[0] = 7;
        assertThat(node.queryVector()).containsExactly(1, 2);
        assertThat(bound.queryVector()).containsExactly(1, 2);
        assertThat(bound.serializedPreFilters()).containsExactly("id > 0");
        assertThatThrownBy(() -> bound.serializedPreFilters().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(node.retrievalCapability()).isEqualTo(capability).isNotSameAs(capability);
        assertThat(bound.retrievalCapability()).isEqualTo(capability).isNotSameAs(capability);
        assertThat(bound.retrievalCapability().toByteArray()).containsExactly(capability.toByteArray());
        assertThat(bound.retrievalCapability()).isNotSameAs(bound.retrievalCapability());
        assertThat(bound.sourceSnapshot()).isEqualTo("source-2");
        assertThat(node.sourceSnapshot()).isEqualTo("source");
    }
}
